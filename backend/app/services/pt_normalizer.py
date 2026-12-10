from __future__ import annotations

import json
import re
import shutil
import unicodedata
from collections import Counter
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

import pandas as pd

from app.config import get_settings
from app.documents.common import document_extraction_issue, persisted_acquisition_state
from app.output import csv_writer
from app.services.canonical_selection import CanonicalCandidate, select_canonical
from app.services.contract_adapters import (
    V2_SCHEMA_VERSION,
    adapt_legacy_record,
    v2_sidecar_path,
    write_v2_sidecar,
)
from app.services.field_states import FieldResult, FieldState
from app.services.gold_contracts import EvidenceLocation, FieldEvidence, SourceKind
from app.services.normalization_contract import (
    CONFIDENCE_HIGH,
    CONFIDENCE_MEDIUM,
    SOURCE_DERIVED,
    SOURCE_DOCUMENT_TEXT,
    SOURCE_MISSING,
    SOURCE_PREVIEW,
    SOURCE_TABLE,
    DocumentIdentity,
    build_document_contract,
    make_field,
    make_missing_field,
)
from app.services.semantic_states import CanonicalState, ClassificationState, PublicationState, SemanticState
from app.services.temporal_date import (
    DATE_TOKEN, adjudicate_signature, complete_document_date, parse_document_date,
    signature_dates as observed_signature_dates, signature_field_result, signature_observations,
)
from app.services.temporal_duration import add_inclusive_duration

ATTRIBUICOES_COLUMN = "atribuições_raw"
REQUESTED_TYPE_PT = "pt"
RESOLVED_TYPE_PT = "plano_trabalho"
VALIDATION_STATUS_VALID = "valid_for_requested_type"
VALIDATION_STATUS_NON_CANONICAL = "related_but_not_canonical"
VALIDATION_STATUS_REJECTED = "rejected_snapshot"
PUBLICATION_STATUS_GOLD = "published_gold"
PUBLICATION_STATUS_SILVER = "retained_silver"
PERIOD_SOURCE_DIRECT = "direct_label"
PERIOD_SOURCE_SIGNATURE = "derived_from_signature"
PERIOD_SOURCE_RELATIVE = "unresolved_relative"
PERIOD_SOURCE_NOISE = "unresolved_noise"
PERIOD_SOURCE_MISSING = "missing_period"
PERIOD_CLASS_EXPLICIT_DATE = "data_explicita"
PERIOD_CLASS_RELATIVE_SIGNATURE = "prazo_relativo_assinatura"
PERIOD_CLASS_RELATIVE_PUBLICATION = "prazo_relativo_publicacao"
PERIOD_CLASS_RELATIVE_APPROVAL = "prazo_relativo_aprovacao"
PERIOD_CLASS_NARRATIVE_NO_BASE = "prazo_narrativo_sem_data_base"
PERIOD_CLASS_CONTAMINATED_TEXT = "texto_contaminado"
PERIOD_CLASS_MISSING = "ausente"
CLASSIFICATION_REASON_PT = "plano_trabalho_validado_por_conteudo"
CLASSIFICATION_REASON_MINUTA_DOCUMENTACAO = "pt_minuta_documentacao"
PT_CANONICAL_MINIMUM_SCORE = 0.0
PT_CANONICAL_MINIMUM_MARGIN = 1.0

NUMBER_WORDS = {
    "um": 1,
    "uma": 1,
    "dois": 2,
    "duas": 2,
    "tres": 3,
    "quatro": 4,
    "cinco": 5,
    "seis": 6,
    "sete": 7,
    "oito": 8,
    "nove": 9,
    "dez": 10,
    "sessenta": 60,
}

INVALID_MARKERS = (
    "inserir previsao",
    "na data de assinatura",
    "a autenticidade do documento pode ser conferida",
    "codigo verificador",
    "codigo crc",
    "documento assinado eletronicamente",
    "criado por ",
    "testemunhas",
)

WEAK_PERIOD_MARKERS = (
    "o presente plano de trabalho tem por",
    "o presente plano de trabalho vigorara",
)

TOP_STOP = (
    r"(?:\bprevisao\s+de\s+inicio\b|\bunidade\s+responsavel\b|\bobservacoes\b"
    r"|\bcronograma\s+de\s+desembolso\b|(?:^|\n)\s*\d+\.\s*[A-Z])"
)


@dataclass(frozen=True)
class NormalizedPeriod:
    prazo_inicio_raw: str = ""
    prazo_inicio: str = ""
    prazo_fim_raw: str = ""
    prazo_fim: str = ""
    period_source: str = PERIOD_SOURCE_MISSING
    period_warning: str = ""
    period_class: str = PERIOD_CLASS_MISSING
    rule_amount: str = ""
    rule_unit: str = ""
    rule_anchor: str = ""
    missing_base_date: str = ""

    def to_record(self) -> Dict[str, str]:
        return asdict(self)


def _log(logger: Any, level: str, msg: str, *args: Any) -> None:
    if logger is None:
        return
    try:
        fn = getattr(logger, level, None)
        if callable(fn):
            fn(msg, *args)
    except Exception:
        return


def _clean_spaces(value: str) -> str:
    return " ".join((value or "").replace("\r", "\n").split()).strip()


def _maybe_fix_mojibake(value: str) -> str:
    text = value or ""
    if not text or not any(marker in text for marker in ("Ã", "Â", "\ufffd")):
        return text
    repaired = text
    for _ in range(2):
        candidate = repaired
        for source_encoding in ("latin1", "cp1252"):
            try:
                candidate = repaired.encode(source_encoding).decode("utf-8")
                break
            except UnicodeError:
                candidate = repaired
        if candidate == repaired:
            break
        repaired = candidate
        if not any(marker in repaired for marker in ("Ã", "Â", "â", "\ufffd")):
            break
    return repaired


def _prepare_text(value: str) -> str:
    text = _maybe_fix_mojibake(value or "")
    if not text:
        return ""
    replacements = {
        "\u00a0": " ",
        "\ufb01": "fi",
        "\ufb02": "fl",
        "\ufb00": "ff",
        "\ufb03": "ffi",
        "\ufb04": "ffl",
        "â€“": "-",
        "â€”": "-",
        "Ã¢â‚¬â€œ": "-",
        "Ã¢â‚¬â€": "-",
    }
    for src, dst in replacements.items():
        text = text.replace(src, dst)
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    text = re.sub(r"(?<=\bMeta)(?=\d)", " ", text)
    text = re.sub(r"(?<=\bFase)(?=[A-Z])", " ", text)
    text = re.sub(r"(?<=\bAtividade)(?=[A-Z0-9])", " ", text)
    text = re.sub(r"(?<=\bAcao)(?=\d)", " ", text)
    text = re.sub(r"(?<=\bAção)(?=\d)", " ", text)
    text = re.sub(r"(?<=\bAte)(?=(?:jan|fev|mar|abr|mai|jun|jul|ago|set|out|nov|dez))", " ", text, flags=re.IGNORECASE)
    text = re.sub(r"(?<=[a-zà-ÿ])(?=[A-ZÀ-Ý])", " ", text)
    text = re.sub(r"(?<=[A-Za-zÀ-ÿ])(?=\d{4}\b)", " ", text)
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def _normalize_text(value: str) -> str:
    text = _clean_spaces(_prepare_text(value))
    if not text:
        return ""
    text = unicodedata.normalize("NFKD", text)
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    return re.sub(r"\s+", " ", text.lower().replace("º", "").replace("°", "")).strip()


def _find_latest_preview_csv(output_dir: Path) -> Optional[Path]:
    path = output_dir / "parcerias_vigentes_latest.csv"
    return path if path.exists() else None


def _load_preview_map(output_dir: Path, logger: Any = None) -> Dict[str, Dict[str, str]]:
    csv_path = _find_latest_preview_csv(output_dir)
    if csv_path is None:
        _log(logger, "info", "Normalizador PT: nenhum CSV de previa encontrado em %s.", output_dir)
        return {}
    try:
        df = pd.read_csv(csv_path, dtype=str).fillna("")
    except Exception as exc:
        _log(logger, "warning", "Normalizador PT: falha ao ler previa %s (%s).", csv_path, exc)
        return {}
    preview: Dict[str, Dict[str, str]] = {}
    for row in df.to_dict(orient="records"):
        processo = _clean_spaces(str(row.get("processo", "") or ""))
        if processo and processo not in preview:
            preview[processo] = {key: _clean_spaces(str(value or "")) for key, value in row.items()}
    return preview


def _read_json(path: Path) -> Dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _is_placeholder(value: str) -> bool:
    normalized = _normalize_text(value)
    return not normalized or any(marker in normalized for marker in INVALID_MARKERS)


def _trim_noise(value: str) -> str:
    prepared = _prepare_text(value)
    if not prepared:
        return ""
    for pattern in (
        r"documento assinado eletronicamente",
        r"a autenticidade do documento",
        r"codigo verificador",
        r"codigo crc",
        r"criado por ",
        r"acao=documento_conferir",
        r"controlador_externo\.php",
    ):
        match = re.search(pattern, prepared, flags=re.IGNORECASE)
        if match:
            prepared = prepared[: match.start()]
    return _clean_spaces(prepared)


def _has_content(value: str, min_alpha: int = 8) -> bool:
    cleaned = _trim_noise(value)
    return not _is_placeholder(cleaned) and len(re.findall(r"[A-Za-zÀ-ÿ]", cleaned)) >= min_alpha


def _signature_dates_value(dates: List[str]) -> str:
    return " | ".join(_clean_spaces(date_value) for date_value in dates if _clean_spaces(date_value))


def _looks_like_relative_signature_reference(value: str) -> bool:
    normalized = _normalize_text(value)
    return bool(
        normalized
        and re.search(
            r"(a partir da assinatura|apos a assinatura|imediatamente apos a assinatura|na data de sua assinatura|na data da assinatura)",
            normalized,
            flags=re.IGNORECASE,
        )
    )


def _anchor_from_text(value: str) -> str:
    normalized = _normalize_text(value)
    if re.search(r"\b(?:assinatura|publicacao)\s+d[eo]\s+(?:termo\s+)?(?:aditivo|instrumento anterior|acordo anterior)\b", normalized):
        return ""
    if re.search(r"\b(publicacao|publicado|diario oficial|dou)\b", normalized):
        return "publicacao"
    if re.search(r"\b(aprovacao|aprovado|aprovada)\b", normalized):
        return "aprovacao"
    if re.search(r"\b(assinatura|assinado|assinada)\b", normalized):
        return "assinatura"
    return ""


def _period_class_for_anchor(anchor: str) -> str:
    return {
        "assinatura": PERIOD_CLASS_RELATIVE_SIGNATURE,
        "publicacao": PERIOD_CLASS_RELATIVE_PUBLICATION,
        "aprovacao": PERIOD_CLASS_RELATIVE_APPROVAL,
    }.get(anchor, PERIOD_CLASS_NARRATIVE_NO_BASE)


def _period_source_for_anchor(anchor: str, has_base_date: bool) -> str:
    if anchor == "assinatura" and has_base_date:
        return PERIOD_SOURCE_SIGNATURE
    if anchor:
        return PERIOD_SOURCE_RELATIVE
    return PERIOD_SOURCE_NOISE


def _base_date_from_context(anchor: str, context: Dict[str, Any]) -> str:
    keys_by_anchor = {
        "assinatura": ("signature_date", "assinatura_data", "data_assinatura", "base_signature_date"),
        "publicacao": ("publication_date", "publicacao_data", "data_publicacao", "base_publication_date"),
        "aprovacao": ("approval_date", "aprovacao_data", "data_aprovacao", "base_approval_date"),
    }
    for key in keys_by_anchor.get(anchor, ()):
        value = _clean_spaces(str(context.get(key, "") or ""))
        if value:
            return complete_document_date(value)
    return ""


def _parse_amount(raw_amount: str) -> int:
    normalized = _normalize_text(raw_amount).replace(" ", "_")
    return int(raw_amount) if str(raw_amount).isdigit() else NUMBER_WORDS.get(normalized, 0)


def _normalize_rule_unit(unit: str) -> str:
    normalized = _normalize_text(unit)
    if "ano" in normalized:
        return "anos"
    if "mes" in normalized:
        return "meses"
    return "dias" if normalized in {"dia", "dias"} else normalized


def _duration_match(value: str) -> Optional[re.Match[str]]:
    normalized = _normalize_text(value)
    return re.search(
        r"\b(\d+|um|uma|dois|duas|tres|quatro|cinco|seis|sete|oito|nove|dez|sessenta)"
        r"(?:\s*\([^)]+\))?\s+(mes(?:es)?|anos?|dias?)\b",
        normalized,
        flags=re.IGNORECASE,
    )


def _add_rule_duration(base_iso: str, amount: int, unit: str) -> str:
    return add_inclusive_duration(base_iso, amount, unit)


def _period_value_is_noise(value: str) -> bool:
    normalized = _normalize_text(value)
    if not normalized:
        return False
    if any(marker in normalized for marker in INVALID_MARKERS + WEAK_PERIOD_MARKERS):
        return True
    if len(normalized.split()) >= 12 and not re.search(DATE_TOKEN, normalized, flags=re.IGNORECASE):
        return True
    return False


def _empty_period(*, source: str = PERIOD_SOURCE_MISSING, warning: str = "") -> NormalizedPeriod:
    period_class = PERIOD_CLASS_CONTAMINATED_TEXT if source == PERIOD_SOURCE_NOISE else PERIOD_CLASS_MISSING
    return NormalizedPeriod(period_source=source, period_warning=warning, period_class=period_class)


def normalize_pt_period(raw_inicio: str, raw_fim: str, context: Dict[str, Any]) -> NormalizedPeriod:
    start_raw = _clean_spaces(str(raw_inicio or ""))
    end_raw = _clean_spaces(str(raw_fim or ""))
    context = context or {}
    start_iso = complete_document_date(start_raw or str(context.get("inicio_data", "") or ""))
    end_iso = complete_document_date(end_raw or str(context.get("termino_data", "") or ""))
    precisions = [parse_document_date(token)[1] for token in (start_raw, end_raw) if token]
    raw_blob = _clean_spaces(" ".join(part for part in (start_raw, end_raw) if part))
    raw_blob_normalized = _normalize_text(raw_blob)
    if raw_blob_normalized and any(marker in raw_blob_normalized for marker in INVALID_MARKERS):
        return NormalizedPeriod(
            prazo_inicio_raw=start_raw,
            prazo_fim_raw=end_raw,
            period_source=PERIOD_SOURCE_NOISE,
            period_warning="periodo_bruto_contaminado_ou_narrativo",
            period_class=PERIOD_CLASS_CONTAMINATED_TEXT,
        )
    if start_iso and end_iso and end_iso < start_iso:
        return NormalizedPeriod(
            prazo_inicio_raw=start_raw or start_iso,
            prazo_fim_raw=end_raw or end_iso,
            period_source=PERIOD_SOURCE_NOISE,
            period_warning="vigencia_fim_anterior_ao_inicio",
            period_class=PERIOD_CLASS_EXPLICIT_DATE,
        )
    if any(precision in {"mes", "ano"} for precision in precisions) or (
        (start_iso or end_iso) and not (start_iso and end_iso)
    ):
        return NormalizedPeriod(
            prazo_inicio_raw=start_raw,
            prazo_inicio=start_iso,
            prazo_fim_raw=end_raw,
            prazo_fim=end_iso,
            period_source=PERIOD_SOURCE_DIRECT,
            period_warning="periodo_explicito_parcial",
            period_class=PERIOD_CLASS_EXPLICIT_DATE,
        )
    anchor = _anchor_from_text(raw_blob)
    duration = _duration_match(raw_blob)

    if not (anchor or duration) and (start_raw and _period_value_is_noise(start_raw) or end_raw and _period_value_is_noise(end_raw)):
        return NormalizedPeriod(
            prazo_inicio_raw=start_raw,
            prazo_fim_raw=end_raw,
            period_source=PERIOD_SOURCE_NOISE,
            period_warning="periodo_bruto_contaminado_ou_narrativo",
            period_class=PERIOD_CLASS_CONTAMINATED_TEXT,
        )

    if start_iso and end_iso and end_iso >= start_iso:
        return NormalizedPeriod(
            prazo_inicio_raw=start_raw or start_iso,
            prazo_inicio=start_iso,
            prazo_fim_raw=end_raw or end_iso,
            prazo_fim=end_iso,
            period_source=PERIOD_SOURCE_DIRECT,
            period_class=PERIOD_CLASS_EXPLICIT_DATE,
        )

    if not raw_blob:
        return _empty_period()

    has_immediate_start = bool(re.search(r"\b(imediatamente|a partir|na data)\b", _normalize_text(start_raw or raw_blob)))
    amount = 0
    unit = ""
    if duration:
        amount = _parse_amount(duration.group(1))
        unit = _normalize_rule_unit(duration.group(2))

    if anchor:
        base_date = _base_date_from_context(anchor, context)
        period_class = _period_class_for_anchor(anchor)
        if not base_date:
            return NormalizedPeriod(
                prazo_inicio_raw=start_raw,
                prazo_fim_raw=end_raw,
                period_source=PERIOD_SOURCE_RELATIVE,
                period_warning=f"periodo_relativo_{anchor}_sem_data_base",
                period_class=period_class,
                rule_amount=str(amount) if amount else "",
                rule_unit=unit,
                rule_anchor=anchor,
                missing_base_date="true",
            )
        start_value = base_date if (has_immediate_start or anchor in _normalize_text(start_raw)) else ""
        end_value = _add_rule_duration(base_date, amount, unit) if amount and unit else ""
        warning = "" if start_value and end_value else "periodo_relativo_sem_regra_completa"
        return NormalizedPeriod(
            prazo_inicio_raw=start_raw or f"a partir da {anchor}",
            prazo_inicio=start_value,
            prazo_fim_raw=end_raw,
            prazo_fim=end_value,
            period_source=_period_source_for_anchor(anchor, bool(base_date)),
            period_warning=warning,
            period_class=period_class,
            rule_amount=str(amount) if amount else "",
            rule_unit=unit,
            rule_anchor=anchor,
            missing_base_date="",
        )

    if duration or re.search(
        r"\b(prazo|vigorar|vigencia|meses|anos|imediatamente|apos|a partir|ate a conclusao|conclusao das atividades)\b",
        _normalize_text(raw_blob),
    ):
        return NormalizedPeriod(
            prazo_inicio_raw=start_raw,
            prazo_fim_raw=end_raw,
            period_source=PERIOD_SOURCE_RELATIVE,
            period_warning="periodo_narrativo_sem_data_base",
            period_class=PERIOD_CLASS_NARRATIVE_NO_BASE,
            rule_amount=str(amount) if amount else "",
            rule_unit=unit,
            missing_base_date="true",
        )

    return NormalizedPeriod(
        prazo_inicio_raw=start_raw,
        prazo_fim_raw=end_raw,
        period_source=PERIOD_SOURCE_NOISE,
        period_warning="periodo_bruto_contaminado_ou_narrativo",
        period_class=PERIOD_CLASS_CONTAMINATED_TEXT,
    )


def _extract_period_from_snapshot(
    snapshot: Dict[str, Any],
    prazos: Dict[str, Any],
    adjudicated_signature: str = "",
) -> Dict[str, Any]:
    text = _prepare_text(str(snapshot.get("text", "") or ""))
    normalized = _normalize_text(text)
    empty = _empty_period().to_record()
    inline_label_pattern = (
        r"\binicio(?:\s*\(\s*mes\s*/\s*ano\s*\))?\s*(?::|-)?\s*"
        rf"({DATE_TOKEN})\s+"
        r"(?:termino|fim)(?:\s*\(\s*mes\s*/\s*ano\s*\))?\s*(?::|-)?\s*"
        rf"({DATE_TOKEN})"
    )
    for role, pattern in (
        ("vigencia", rf"vigencia\s+de\s+({DATE_TOKEN})\s+(?:a|ate|-)\s+({DATE_TOKEN})"),
        ("execucao", rf"periodo\s+de\s+execucao[^a-z0-9]+({DATE_TOKEN})\s+(?:a|ate|-)\s+({DATE_TOKEN})"),
        ("vigencia", rf"previsao\s+de\s+inicio\s+e\s+termino[^a-z0-9]+({DATE_TOKEN})\s+(?:a|ate|-)\s+({DATE_TOKEN})"),
        ("vigencia", inline_label_pattern),
    ):
        match = re.search(pattern, normalized, flags=re.IGNORECASE)
        if match:
            return {**normalize_pt_period(*match.groups(), {}).to_record(), "role": role}

    for table_index, table in enumerate(snapshot.get("tables") or [], 1):
        rows = table.get("rows", []) if isinstance(table, dict) else table
        endpoints = {}
        for row_index, row in enumerate(rows, 1):
            if len(row) != 2:
                continue
            label = _normalize_text(row[0]).rstrip(":")
            raw_value = _clean_spaces(row[1])
            match = re.fullmatch(r"(inicio|termino|fim)(?: da vigencia| \(mes/ano\))?", label)
            if match and re.fullmatch(DATE_TOKEN, raw_value, re.I):
                key = "inicio" if match[1] == "inicio" else "fim"
                endpoints.setdefault(key, []).append((raw_value, row_index))
        if all(len(endpoints.get(key, ())) == 1 for key in ("inicio", "fim")):
            (start, start_row), (end, end_row) = endpoints["inicio"][0], endpoints["fim"][0]
            return {
                **normalize_pt_period(start, end, {}).to_record(),
                "table_index": table_index, "start_row": start_row, "end_row": end_row,
            }

    signature_iso = _clean_spaces(adjudicated_signature)
    duration = re.search(
        r"(?:(?:prazo de )?vigencia(?: deste plano)?(?: sera)?|vigorara pelo prazo)\s+de\s+"
        r"(\d+|um|uma|dois|duas|tres|quatro|cinco|seis|sete|oito|nove|dez|sessenta)"
        r"(?:\s*\([^)]+\))?\s+(mes(?:es)?|anos?)"
        r".{0,120}?(?:a\s+partir\s+da\s+data\s+de\s+sua\s+assinatura|a\s+partir\s+da\s+assinatura|apos\s+a\s+assinatura)",
        normalized,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if duration:
        candidate_start = _clean_spaces(str(prazos.get("inicio_raw", "") or ""))
        candidate_end = _clean_spaces(str(prazos.get("termino_raw", "") or ""))
        if _looks_like_relative_signature_reference(f"{candidate_start} {candidate_end}"):
            observed_start = candidate_start
            observed_end = candidate_end
        else:
            observed_start = "a partir da assinatura"
            observed_end = duration.group(0)
        period = normalize_pt_period(
            observed_start,
            observed_end,
            {"signature_date": signature_iso},
        )
        return period.to_record()

    if signature_iso or _looks_like_relative_signature_reference(normalized):
        start_iso = ""
        end_iso = ""
        if re.search(r"imediatamente\s+apos\s+a\s+assinatura|a\s+partir\s+da\s+assinatura", normalized):
            start_iso = signature_iso
        relative = re.search(
            r"(\d+|um|uma|dois|duas|tres|quatro|cinco|seis|sete|oito|nove|dez|sessenta)\s+(mes(?:es)?|anos?|dias?)\s+apos\s+a\s+assinatura",
            normalized,
            flags=re.IGNORECASE,
        )
        if relative:
            raw_amount, unit = relative.groups()
            amount = int(raw_amount) if raw_amount.isdigit() else NUMBER_WORDS.get(raw_amount.replace(" ", "_"), 0)
            if amount > 0 and signature_iso:
                end_iso = _add_rule_duration(signature_iso, amount, unit)
        if (start_iso and end_iso and end_iso >= start_iso) or (
            relative and re.search(r"\binicio\b.{0,40}(?:apos|a partir).*?assinatura", normalized)
        ):
            candidate_start = _clean_spaces(str(prazos.get("inicio_raw", "") or ""))
            candidate_end = _clean_spaces(str(prazos.get("termino_raw", "") or ""))
            if _looks_like_relative_signature_reference(f"{candidate_start} {candidate_end}"):
                observed_start = candidate_start
                observed_end = candidate_end
            else:
                observed_start = "a partir da assinatura"
                observed_end = relative.group(0) if relative else ""
            period = normalize_pt_period(
                observed_start,
                observed_end,
                {"signature_date": signature_iso},
            )
            return period.to_record()

    start_raw = _clean_spaces(str(prazos.get("inicio_raw", "") or ""))
    end_raw = _clean_spaces(str(prazos.get("termino_raw", "") or ""))
    start_iso = _clean_spaces(str(prazos.get("inicio_data", "") or ""))
    end_iso = _clean_spaces(str(prazos.get("termino_data", "") or ""))
    context = {
        "inicio_data": start_iso,
        "termino_data": end_iso,
        "signature_date": signature_iso,
    }
    period = normalize_pt_period(start_raw, end_raw, context)
    if period.period_class != PERIOD_CLASS_MISSING and (
        period.prazo_inicio
        or period.prazo_fim
        or period.period_source in {PERIOD_SOURCE_NOISE, PERIOD_SOURCE_RELATIVE}
    ):
        return period.to_record()

    raw_blob = " ".join(part for part in (start_raw, end_raw) if _clean_spaces(part))
    if raw_blob:
        if _looks_like_relative_signature_reference(raw_blob):
            return normalize_pt_period(start_raw, end_raw, context).to_record()

    if re.search(r"\binicio\b.{0,40}(a partir da assinatura|apos a assinatura)", normalized):
        return normalize_pt_period("a partir da assinatura", "", context).to_record()

    return empty


def _extract_section(text: str, headings: Iterable[str]) -> str:
    prepared = _prepare_text(text)
    for heading in headings:
        match = re.search(heading, prepared, flags=re.IGNORECASE)
        if not match:
            continue
        tail = prepared[match.start():]
        stop = re.search(TOP_STOP, tail[1:], flags=re.IGNORECASE | re.MULTILINE)
        return tail[: stop.start() + 1].strip() if stop else tail.strip()
    return ""


def _extract_pattern_fragments(text: str, patterns: Iterable[str], max_len: int = 900) -> List[str]:
    prepared = _prepare_text(text)
    out: List[str] = []
    for pattern in patterns:
        for match in re.finditer(pattern, prepared, flags=re.IGNORECASE | re.DOTALL):
            snippet = _trim_noise(match.group(0))
            if snippet and snippet not in out:
                out.append(snippet[:max_len].rstrip(" ,;") + ("..." if len(snippet) > max_len else ""))
    return out


def _execution_from_primary_table_headers(snapshot: Dict[str, Any]) -> Tuple[str, str]:
    metas: List[str] = []
    acoes: List[str] = []
    for table in snapshot.get("tables", []) or []:
        rows = table.get("rows", []) if isinstance(table, dict) else table
        rows = rows or []
        if not rows:
            continue
        header = " | ".join(_normalize_text(cell) for cell in rows[0] if _clean_spaces(str(cell or "")))
        relevant = (
            "meta" in header and ("acao" in header or "descricao" in header) and ("periodo" in header or "cronograma" in header or "responsavel" in header)
        ) or ("etapa" in header and "descricao" in header and "cronograma" in header)
        if not relevant:
            continue
        for row in rows[1:]:
            cells = [_clean_spaces(str(cell or "")) for cell in row if _clean_spaces(str(cell or ""))]
            if not cells:
                continue
            row_text = " | ".join(cells)
            first = _normalize_text(cells[0])
            if re.fullmatch(r"\d+", first) and len(cells) >= 2:
                metas.append(f"{cells[0]} | {cells[1]}")
                if len(cells) >= 3:
                    acoes.append(" | ".join(cells[1:]))
            elif first.startswith(("meta", "fase", "etapa")):
                metas.append(row_text)
                if len(cells) > 1:
                    acoes.append(" | ".join(cells[1:]))
            else:
                acoes.append(row_text)
    return (" || ".join(dict.fromkeys(metas)), " || ".join(dict.fromkeys(acoes)))


def _table_cells(row: Any) -> List[str]:
    values = row if isinstance(row, (list, tuple)) else [row]
    return [_clean_spaces(str(cell or "")) for cell in values if _clean_spaces(str(cell or ""))]


def _normalized_row_text(row: Any) -> str:
    return " | ".join(_normalize_text(cell) for cell in _table_cells(row))


def _has_normalized_word(text: str, word: str) -> bool:
    return bool(re.search(rf"(?<![a-z0-9]){re.escape(word)}(?![a-z0-9])", text))


def _is_execution_table_header(header: str) -> bool:
    has_meta = _has_normalized_word(header, "meta") or _has_normalized_word(header, "metas")
    has_action = any(
        _has_normalized_word(header, word)
        for word in ("acao", "acoes", "etapa", "descricao", "especificacao", "atividade")
    )
    has_context = any(
        _has_normalized_word(header, word)
        for word in ("responsavel", "periodo", "cronograma", "situacao")
    ) or bool(re.search(r"(?<!\d)20\d{2}(?!\d)", header))
    return (has_meta and has_action and has_context) or (
        _has_normalized_word(header, "etapa")
        and _has_normalized_word(header, "descricao")
        and (_has_normalized_word(header, "cronograma") or _has_normalized_word(header, "periodo"))
    )


def _is_execution_header_prefix(header: str) -> bool:
    if not header:
        return False
    has_action = _has_normalized_word(header, "acao") or _has_normalized_word(header, "acoes")
    has_schedule = _has_normalized_word(header, "cronograma")
    return (
        (_has_normalized_word(header, "plano") and has_action and has_schedule)
        or (has_action and has_schedule)
        or (has_schedule and _has_normalized_word(header, "execucao"))
    )


def _previous_nonempty_row_text(rows: List[Any], index: int) -> str:
    for current in range(index - 1, -1, -1):
        text = _normalized_row_text(rows[current])
        if text:
            return text
    return ""


def _execution_header_index(rows: List[Any]) -> Optional[int]:
    scan_limit = min(4, len(rows))
    for index in range(scan_limit):
        header = _normalized_row_text(rows[index])
        if _is_execution_table_header(header) and (index == 0 or _is_execution_header_prefix(_previous_nonempty_row_text(rows, index))):
            return index
    for index in range(max(scan_limit - 1, 0)):
        prefix = _normalized_row_text(rows[index])
        combined = " | ".join(part for part in (prefix, _normalized_row_text(rows[index + 1])) if part)
        if _is_execution_header_prefix(prefix) and _is_execution_table_header(combined):
            return index + 1
    return None


def _is_execution_footer_row(cells: List[str]) -> bool:
    normalized = _normalize_text(" ".join(cells))
    return (
        normalized.startswith("documento assinado")
        or normalized.startswith("a autenticidade")
        or "codigo verificador" in normalized
        or "controlador externo" in normalized
    )


def _execution_column_indexes(header_row: Any) -> Dict[str, int]:
    indexes: Dict[str, int] = {}
    ambiguous = set()
    for index, raw_cell in enumerate(header_row if isinstance(header_row, (list, tuple)) else [header_row]):
        cell = _normalize_text(str(raw_cell or ""))
        if not cell:
            continue
        if any(_has_normalized_word(cell, word) for word in ("meta", "metas")):
            field = "meta"
        elif any(
            _has_normalized_word(cell, word) for word in ("acao", "acoes", "atividade", "etapa")
        ):
            field = "acao"
        elif any(
            _has_normalized_word(cell, word) for word in ("responsavel", "responsaveis")
        ):
            field = "responsavel"
        elif any(
            _has_normalized_word(cell, word) for word in ("periodo", "cronograma")
        ):
            field = "periodo"
        elif any(
            _has_normalized_word(cell, word) for word in ("produto", "entrega", "resultado")
        ):
            field = "produto"
        else:
            continue
        if field in indexes:
            ambiguous.add(field)
        else:
            indexes[field] = index
    return {field: index for field, index in indexes.items() if field not in ambiguous}


def _is_execution_subheader(header: Any, cells: List[str]) -> bool:
    if len(cells) >= 2 and all(re.fullmatch(r"[12]s", cell, re.I) for cell in cells):
        return bool(re.search(r"\b20\d{2}\b", _normalized_row_text(header)))
    return len(cells) == 4 and all(
        _normalize_text(cell).startswith(label)
        for cell, label in zip(cells, ("unidade", "quantidade", "inicio", "termino"))
    )


def _execution_entries_from_tables(snapshot: Dict[str, Any], *, legacy_summary: bool = False) -> List[Dict[str, Any]]:
    """Preserve execution relationships only where table coordinates are observable."""

    entries: List[Dict[str, Any]] = []
    for table_index, table in enumerate(snapshot.get("tables", []) or []):
        rows = table.get("rows", []) if isinstance(table, dict) else table
        rows = rows or []
        header_index = _execution_header_index(rows)
        if header_index is None:
            continue
        header = rows[header_index]
        indexes = _execution_column_indexes(header)
        if "meta" not in indexes or "acao" not in indexes:
            continue
        data_rows = []
        for row_index in range(header_index + 1, len(rows)):
            raw_row = rows[row_index] if isinstance(rows[row_index], (list, tuple)) else [rows[row_index]]
            cells = [_clean_spaces(str(cell or "")) for cell in raw_row]
            if not any(cells):
                continue
            if _is_execution_footer_row([cell for cell in cells if cell]):
                break
            if _is_execution_table_header(" | ".join(_normalize_text(cell) for cell in cells if cell)):
                continue
            if row_index == header_index + 1 and _is_execution_subheader(header, cells):
                continue
            data_rows.append((row_index, cells))

        column_offset = 0
        if not legacy_summary and any(len(cells) != len(header) for _, cells in data_rows):
            # Some captured schedules represent the meta as an ordinal and a description.
            # Require that layout throughout the table. Shorter continuation rows may
            # omit merged cells, whose original positions are unavailable in the snapshot.
            if len(data_rows) < 2 or not all(
                indexes.get(name) == index for index, name in enumerate(("meta", "acao", "responsavel", "periodo"))
            ) or not all(
                len(cells) == len(header) + 1 and cells[0] in {str(ordinal), f"{ordinal}.", f"{ordinal})"}
                for ordinal, (_, cells) in enumerate(data_rows, 1)
            ):
                continue
            column_offset = 1

        for row_index, cells in data_rows:
            fields: Dict[str, Any] = {}
            for field_name, header_column in indexes.items():
                column_index = header_column + column_offset
                value = cells[column_index] if column_index < len(cells) else ""
                fields[field_name] = (
                    {
                        "value": value,
                        "table_index": table_index,
                        "row_index": row_index,
                        "column_index": column_index,
                        "relation": "same_table_row",
                        "rule_id": "pt.execucao.table_row.ordinal_meta" if column_offset else "pt.execucao.table_row",
                    }
                    if value
                    else None
                )
            if not fields.get("meta") and not fields.get("acao"):
                continue
            entries.append(
                {
                    "table_index": table_index,
                    "row_index": row_index,
                    "position": len(entries),
                    **fields,
                    "_raw_cells": cells,
                }
            )
    return entries


def _legacy_execution_from_entries(entries: List[Dict[str, Any]]) -> Tuple[str, str]:
    metas: List[str] = []
    acoes: List[str] = []
    for entry in entries:
        cells = [cell for cell in entry.get("_raw_cells", []) if cell]
        if not cells:
            continue
        row_text = " | ".join(cells)
        first = _normalize_text(cells[0])
        if re.fullmatch(r"\d+[.)]?", first) and len(cells) >= 2:
            metas.append(f"{cells[0]} | {cells[1]}")
            if len(cells) >= 3:
                acoes.append(" | ".join(cells[1:]))
        elif re.match(r"\d+\s+\S", first):
            metas.append(cells[0])
            if len(cells) > 1:
                acoes.append(" | ".join(cells[1:]))
        elif first.startswith(("meta", "fase", "etapa")):
            metas.append(row_text)
            if len(cells) > 1:
                acoes.append(" | ".join(cells[1:]))
        else:
            acoes.append(row_text)
    return " || ".join(dict.fromkeys(metas)), " || ".join(dict.fromkeys(acoes))


def _execution_from_shifted_table_headers(snapshot: Dict[str, Any]) -> Tuple[str, str]:
    metas: List[str] = []
    acoes: List[str] = []
    for table in snapshot.get("tables", []) or []:
        rows = table.get("rows", []) if isinstance(table, dict) else table
        rows = rows or []
        if not rows:
            continue
        header_index = _execution_header_index(rows)
        if header_index is None:
            continue
        saw_data_row = False
        for row in rows[header_index + 1 :]:
            cells = _table_cells(row)
            if not cells:
                continue
            if _is_execution_footer_row(cells):
                break
            row_header = _normalized_row_text(cells)
            if _is_execution_table_header(row_header):
                continue
            row_text = " | ".join(cells)
            first = _normalize_text(cells[0])
            first_is_number = bool(re.fullmatch(r"\d+[.)]?", first))
            first_starts_numbered_text = bool(re.match(r"\d+\s+\S", first))
            first_is_labeled = first.startswith(("meta", "fase", "etapa"))
            if first_is_number and len(cells) >= 2:
                metas.append(f"{cells[0]} | {cells[1]}")
                if len(cells) >= 3:
                    acoes.append(" | ".join(cells[1:]))
                saw_data_row = True
            elif first_starts_numbered_text:
                metas.append(cells[0])
                if len(cells) > 1:
                    acoes.append(" | ".join(cells[1:]))
                saw_data_row = True
            elif first_is_labeled:
                metas.append(row_text)
                if len(cells) > 1:
                    acoes.append(" | ".join(cells[1:]))
                saw_data_row = True
            elif saw_data_row and len(cells) >= 2:
                acoes.append(row_text)
    return (" || ".join(dict.fromkeys(metas)), " || ".join(dict.fromkeys(acoes)))


def _execution_from_tables(snapshot: Dict[str, Any]) -> Tuple[str, str]:
    entries = _execution_entries_from_tables(snapshot, legacy_summary=True)
    if entries:
        return _legacy_execution_from_entries(entries)
    metas, acoes = _execution_from_primary_table_headers(snapshot)
    if _has_content(metas) or _has_content(acoes):
        return metas, acoes
    return _execution_from_shifted_table_headers(snapshot)


def _extract_execution_section(text: str) -> str:
    section = _extract_section(
        text,
        [
            r"5\.\s*metodologia\s+e\s+interven[cç][aã]o",
            r"metas?\s+de\s+execu[cç][aã]o",
            r"acao\s+e\s+cronograma",
            r"4\.\s*etapas?\s*,?\s*execu[cç][aã]o\s+e\s+cronograma",
            r"4\.\s*etapas?\s+e\s+execu[cç][aã]o\s+e\s+cronograma",
        ],
    )
    if section:
        return section
    prepared = _prepare_text(text)
    starts = [
        match.start()
        for match in (
            re.search(r"\bmeta\s*\d+\b", prepared, re.I),
            re.search(r"\bfase\s*[a-z]\b", prepared, re.I),
        )
        if match
    ]
    if not starts:
        return ""
    tail = prepared[min(starts):]
    stop = re.search(TOP_STOP, tail[1:], flags=re.IGNORECASE | re.MULTILINE)
    return tail[: stop.start() + 1].strip() if stop else tail.strip()


def _extract_document_objeto(snapshot: Dict[str, Any]) -> str:
    text = _prepare_text(str(snapshot.get("text", "") or ""))
    match = re.search(
        r"identificacao\s+do\s+objeto\s+(.*?)(?=\b(?:diagnostico|objetivo|metodologia|meta\s*\d+|previsao\s+de\s+inicio|unidade\s+responsavel)\b|$)",
        _normalize_text(text),
        flags=re.IGNORECASE | re.DOTALL,
    )
    if match and _has_content(match.group(1)):
        return _clean_spaces(match.group(1))
    for line in text.replace("\r", "\n").splitlines():
        cleaned = _clean_spaces(line)
        if "objeto" in _normalize_text(cleaned) and ":" in cleaned:
            value = _clean_spaces(cleaned.split(":", 1)[1])
            if _has_content(value):
                return value
    return ""


def _extract_objeto(snapshot: Dict[str, Any], preview: Dict[str, str]) -> str:
    document_objeto = _extract_document_objeto(snapshot)
    if document_objeto:
        return document_objeto
    preview_objeto = _clean_spaces(str(preview.get("objeto", "") or ""))
    return preview_objeto if _has_content(preview_objeto) else ""


def _extract_document_partner(snapshot: Dict[str, Any]) -> str:
    text = _prepare_text(str(snapshot.get("text", "") or ""))
    for pattern in (
        r"part[ií]cipe\s*2\s*:\s*(.+?)(?=\s+CNPJ\b|\s+DDD/Telefone\b|\s+Respons[aá]vel\b|$)",
        r"outros\s+part[ií]cipes?\s*-\s*executor\s+[^\n]*?[óo]rg[aã]o\s*/\s*entidade\s+(.+?)(?=\s+CNPJ\b|\s+Endere[cç]o\b|$)",
        r"executor\s+[^\n]*?[óo]rg[aã]o\s*/\s*entidade\s+(.+?)(?=\s+CNPJ\b|\s+Endere[cç]o\b|$)",
    ):
        match = re.search(pattern, text, flags=re.IGNORECASE | re.DOTALL)
        if match:
            candidate = _clean_spaces(match.group(1))
            if _has_content(candidate, min_alpha=4) and "censipam" not in _normalize_text(candidate):
                return candidate
    match = re.search(r"estado-maior\s+da\s+armada\s*-\s*ema", text, flags=re.IGNORECASE)
    return _clean_spaces(match.group(0)) if match else ""


_PT_PARTICIPANT_HEADING = re.compile(
    r"(?:1\.(?P<section>\d+)\.\s*)?part[ií]cipe(?:\s+(?P<party>\d+))?"
    r"(?:\s*[-–—]\s*(?P<label>[^:]+)|\s*:)?",
    re.IGNORECASE,
)
_PT_PARTICIPANT_ROLES = frozenset({"EXECUTOR", "EXECUTORA", "CONCEDENTE", "INTERVENIENTE", "BENEFICIARIO", "PROPONENTE", "CONVENENTE"})
_PT_LEGACY_PARTICIPANT_HEADING = re.compile(r"[12]\.\s*(?:part[ií]cipe|concedente|conveni?ente)(?:\s*-\s*concedente)?", re.IGNORECASE)
_PT_INSTITUTION_LINE = re.compile(
    r"(?:associa[cç][aã]o|centro|companhia|comando|departamento|empresa|estado-maior|"
    r"funda[cç][aã]o|instituto|minist[eé]rio|pol[ií]cia|secretaria|universidade)\s+.+",
    re.IGNORECASE,
)


def _pt_text_registration_candidates(snapshot: Dict[str, Any]) -> Dict[str, str]:
    lines = [_clean_spaces(line) for line in str(snapshot.get("text", "") or "")[:8000].splitlines() if _clean_spaces(line)]
    names = {}
    for index, line in enumerate(lines[:-1]):
        if re.match(r"^(?:\d+[. ]+)?objeto\b", _normalize_text(line)):
            break
        heading = _PT_PARTICIPANT_HEADING.fullmatch(line)
        if not (heading and (heading["party"] or heading["section"])) and not _PT_LEGACY_PARTICIPANT_HEADING.fullmatch(line):
            continue
        following = lines[index + 1]
        unit = re.fullmatch(r"unidade\s*:\s*(.*)", following, re.IGNORECASE)
        if unit:
            following = unit[1] or (lines[index + 2] if index + 2 < len(lines) else "")
        following = re.split(r"\s*\b(?:CNPJ|CPF|endere[cç]o|representante|respons[aá]vel)\s*:", following,
                             maxsplit=1, flags=re.IGNORECASE)[0].rstrip(" ;-")
        if _PT_INSTITUTION_LINE.fullmatch(following):
            names.setdefault(_normalize_text(following), following)
    if not any("censipam" in key for key in names):
        return {}
    return {key: value for key, value in names.items() if "censipam" not in key}


def _partner_field(snapshot: Dict[str, Any], preview: Dict[str, str]) -> Dict[str, Any]:
    value = _extract_document_partner(snapshot)
    if value:
        return _field_or_missing(
            value=value, raw_value=value, source_type=SOURCE_DOCUMENT_TEXT,
            confidence=CONFIDENCE_HIGH, rule_id="pt.parceiro.preview_or_document_text",
        )
    candidates = {}
    for table_index, table in enumerate(snapshot.get("tables", []) or [], start=1):
        rows = table.get("rows", []) if isinstance(table, dict) else []
        partner_heading = None
        for row_index, row in enumerate(rows, start=1):
            cells = _table_cells(row)
            heading = _PT_PARTICIPANT_HEADING.fullmatch(_clean_spaces(" ".join(cells)))
            if heading:
                party = heading["party"] or heading["section"]
                partner_heading = (heading["label"] or "", row_index) if party == "2" else None
            elif partner_heading and len(cells) >= 2 and _normalize_text(cells[0]).rstrip(":") == "unidade":
                name = cells[1]
                label, heading_row = partner_heading
                # A named participant can designate a different operational unit in the next row.
                if re.fullmatch(r"[A-Z]{3,12}", label) and label not in _PT_PARTICIPANT_ROLES:
                    name, value_row, column = label, heading_row, 1
                else:
                    value_row, column = row_index, 2
                if _has_content(name, min_alpha=3) and "censipam" not in _normalize_text(name):
                    candidates.setdefault(_normalize_text(name), (name, table_index, value_row, column))
    if candidates:
        evidence = [
            {"raw_value": name, "table_index": table_index, "row_index": row_index, "column_index": column,
             "rule_id": "pt.parceiro.participe_2_heading" if column == 1 else "pt.parceiro.participe_2_unidade"}
            for name, table_index, row_index, column in candidates.values()
        ]
        source_type = SOURCE_TABLE
    else:
        evidence = [{"raw_value": value, "rule_id": "pt.parceiro.qualificacao_textual"}
                    for value in _pt_text_registration_candidates(snapshot).values()]
        source_type = SOURCE_DOCUMENT_TEXT
    if evidence:
        resolved = len(evidence) == 1
        name = evidence[0]["raw_value"]
        field = _field_or_missing(
            value=name if resolved else "", raw_value=name if resolved else "", source_type=source_type,
            confidence=CONFIDENCE_HIGH, rule_id=evidence[0]["rule_id"] if resolved else "pt.parceiro.qualificacao",
            warning="" if resolved else "pt.parceiro.units_conflict",
        )
        field["partner_evidence"] = evidence
        return field
    preview_partner = _clean_spaces(str(preview.get("parceiro", "") or ""))
    return _field_or_missing(
        value=preview_partner if _has_content(preview_partner, min_alpha=4) else "", raw_value=preview_partner,
        source_type=SOURCE_PREVIEW, confidence=CONFIDENCE_MEDIUM,
        rule_id="pt.parceiro.preview_or_document_text", warning="preview_fallback",
    )


def _extract_atribuicoes(snapshot: Dict[str, Any]) -> str:
    return _clean_spaces(
        _extract_section(
            str(snapshot.get("text", "") or ""),
            [
                r"responsabilidades\s+dos\s+participes",
                r"objetivo\s+geral\s+e\s+objetivos\s+especificos",
                r"compromissos\s+e\s+responsabilidades",
            ],
        )
    )


def _atribuicoes_state(value: str) -> FieldState:
    normalized = _normalize_text(value)
    if not normalized:
        return FieldState.NOT_EVALUATED
    if re.search(r"\b(?:nao\s+se\s+aplica|nao\s+aplicavel)\b", normalized):
        return FieldState.NOT_APPLICABLE
    return FieldState.PRESENT


def _extract_metas(snapshot: Dict[str, Any]) -> str:
    metas_from_tables, _ = _execution_from_tables(snapshot)
    if _has_content(metas_from_tables):
        return metas_from_tables
    base = _extract_execution_section(str(snapshot.get("text", "") or "")) or str(snapshot.get("text", "") or "")
    fragments = _extract_pattern_fragments(
        base,
        [
            r"\bmeta\s*\d+\b.{0,700}?(?=\bmeta\s*\d+\b|\bfase\s*[a-z]\b|\bacao\b|\batividade\s*[a-z]?\.\d+(?:\.\d+)?\b|" + TOP_STOP + r"|$)",
            r"\bfase\s*[a-z]\b.{0,700}?(?=\bfase\s*[a-z]\b|\bmeta\s*\d+\b|" + TOP_STOP + r"|$)",
            r"\betapa(?:s)?\b.{0,700}?(?=" + TOP_STOP + r"|$)",
        ],
    )
    return " || ".join(fragments) if fragments else _clean_spaces(_extract_execution_section(base))


def _extract_acoes(snapshot: Dict[str, Any]) -> str:
    _, acoes_from_tables = _execution_from_tables(snapshot)
    if _has_content(acoes_from_tables):
        return acoes_from_tables
    base = _extract_execution_section(str(snapshot.get("text", "") or "")) or str(snapshot.get("text", "") or "")
    fragments = _extract_pattern_fragments(
        base,
        [
            r"\bacao(?:\s*\d+)?\b.{0,600}?(?=\bacao(?:\s*\d+)?\b|\bproduto\b|\bmeta\s*\d+\b|\batividade\s*[a-z]?\.\d+(?:\.\d+)?\b|" + TOP_STOP + r"|$)",
            r"\batividade\s*[a-z]?\.\d+(?:\.\d+)?\b.{0,600}?(?=\batividade\s*[a-z]?\.\d+(?:\.\d+)?\b|\bfase\s*[a-z]\b|\bmeta\s*\d+\b|" + TOP_STOP + r"|$)",
            r"\bproduto\b.{0,300}?(?=\bproduto\b|\bmeta\s*\d+\b|\bacao\b|" + TOP_STOP + r"|$)",
        ],
    )
    return " || ".join(fragments) if fragments else _clean_spaces(_extract_execution_section(base))


def _classify_record(
    record: Dict[str, str],
    contract_fields: Dict[str, Dict[str, Any]],
) -> Tuple[str, int]:
    partner_field = contract_fields.get("parceiro", {})
    objeto_field = contract_fields.get("objeto", {})
    has_partner = (
        partner_field.get("source_type") == SOURCE_DOCUMENT_TEXT
        and _has_content(record.get("parceiro", ""), min_alpha=4)
    )
    has_objeto = (
        objeto_field.get("source_type") == SOURCE_DOCUMENT_TEXT
        and _has_content(record.get("objeto", ""))
    )
    has_metas = _has_content(record.get("metas_raw", ""))
    has_acoes = _has_content(record.get("acoes_raw", ""))
    has_period = bool(record.get("prazo_inicio") and record.get("prazo_fim") and record["prazo_fim"] >= record["prazo_inicio"])
    captured = sum(
        [
            1 if has_partner else 0,
            1 if has_objeto else 0,
            1 if record.get("prazo_inicio") else 0,
            1 if record.get("prazo_fim") else 0,
            1 if has_metas else 0,
            1 if has_acoes else 0,
        ]
    )
    if has_partner and has_objeto and has_period and (has_metas or has_acoes):
        return ("completo_padronizado", captured)
    if has_objeto and sum([1 if has_partner else 0, 1 if has_period else 0, 1 if (has_metas or has_acoes) else 0]) >= 2:
        return ("parcial_padronizado", captured)
    return ("extraido_sem_padrao", captured)


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(str(value or "").strip())
    except (TypeError, ValueError):
        return default


def _pt_canonical_score(payload: Dict[str, Any], record: Dict[str, str]) -> int:
    snapshot = payload.get("snapshot", {}) or {}
    analysis = payload.get("analysis", {}) or {}
    tables = snapshot.get("tables", [])
    tables_count = len(tables) if isinstance(tables, list) else 0
    text_chars = len(str(snapshot.get("text", "") or ""))

    score = 0
    if record.get("publication_status") == PUBLICATION_STATUS_GOLD:
        score += 300
    elif record.get("normalization_status") == "parcial_padronizado":
        score += 100
    else:
        score -= 200

    score += _safe_int(record.get("captured_focus_fields", "")) * 40
    if _has_content(record.get("parceiro", ""), min_alpha=4):
        score += 25
    if _has_content(record.get("objeto", "")):
        score += 35
    if _has_content(record.get("metas_raw", "")):
        score += 45
    if _has_content(record.get("acoes_raw", "")):
        score += 45
    if record.get("prazo_inicio") and record.get("prazo_fim"):
        score += 50
    elif record.get("prazo_inicio") or record.get("prazo_fim"):
        score += 10
    if record.get("data_assinatura"):
        score += 10

    period_source = record.get("period_source", "")
    if period_source in {PERIOD_SOURCE_DIRECT, PERIOD_SOURCE_SIGNATURE}:
        score += 50
    elif period_source in {PERIOD_SOURCE_NOISE, PERIOD_SOURCE_MISSING}:
        score -= 60
    if record.get("period_warning"):
        score -= 35
    if record.get("missing_base_date") == "true":
        score -= 60

    score += _safe_int(analysis.get("internal_content_score", "")) * 20
    if str(analysis.get("internal_content_penalties", "") or "").strip():
        score -= 250
    if record.get("validation_status") != VALIDATION_STATUS_VALID:
        score -= 500

    score += min(text_chars // 2500, 20)
    score += min(tables_count * 5, 20)
    return score


def apply_pt_canonical_selection(
    records: List[Dict[str, Any]],
    payloads_by_record: Dict[int, Dict[str, Any]],
    *,
    threshold: float = PT_CANONICAL_MINIMUM_SCORE,
    min_margin: float = PT_CANONICAL_MINIMUM_MARGIN,
) -> List[Dict[str, Any]]:
    """Synchronize PT audit/publication state with the common canonical decision."""

    grouped: Dict[str, List[Dict[str, str]]] = {}
    for record in records:
        grouped.setdefault(record.get("processo", ""), []).append(record)

    for processo_records in grouped.values():
        identities = {
            id(record): _pt_document_identity(record, payloads_by_record[id(record)])
            for record in processo_records
        }
        identity_counts = Counter(
            identity.canonical_identity for identity in identities.values()
            if identity.canonical_identity is not None
        )
        # Repeated evidence must not compete against itself or be selected by
        # discovery order. Keep all copies in Silver with an explicit diagnostic.
        duplicated = {key for key, count in identity_counts.items() if count > 1}
        eligible_records = [
            record
            for record in processo_records
            if record.get("publication_status") == PUBLICATION_STATUS_GOLD
            and record.get("validation_status") == VALIDATION_STATUS_VALID
            and identities[id(record)].canonical_identity is not None
            and identities[id(record)].canonical_identity not in duplicated
        ]
        decision = select_canonical(
            (
                CanonicalCandidate(
                    identity=identities[id(record)],
                    score=_safe_int(record.get("canonical_score", "")),
                )
                for record in eligible_records
            ),
            threshold=threshold,
            min_margin=min_margin,
        )
        winner_key = decision.winner_identity.canonical_identity if decision.winner_identity else None
        eligible_ids = {id(record) for record in eligible_records}
        for record in processo_records:
            identity = identities[id(record)]
            eligible = id(record) in eligible_ids
            selected = (
                eligible
                and decision.canonical_state is CanonicalState.SELECTED
                and identity.canonical_identity == winner_key
            )
            record["canonical_candidate_id"] = identity.candidate_id or ""
            record["canonical_key"] = identity.canonical_key or ""
            record["canonical_state"] = (
                CanonicalState.SELECTED.value
                if selected
                else CanonicalState.UNRESOLVED.value
                if eligible and decision.canonical_state is CanonicalState.SELECTED
                else decision.canonical_state.value
                if eligible
                else CanonicalState.INELIGIBLE.value
            )
            record["canonical_reason"] = (
                decision.reason.value
                if eligible
                else "canonical.ineligible.missing_identity"
                if identity.canonical_identity is None
                else "canonical.ineligible.duplicate_identity"
                if identity.canonical_identity in duplicated
                else "canonical.ineligible.documentary_requirements_not_met"
                if record.get("validation_status") == VALIDATION_STATUS_VALID
                else str(record.get("classification_reason", "") or CanonicalState.INELIGIBLE.value)
            )
            record["canonical_selection_reason"] = decision.reason.value
            record["canonical_threshold"] = str(decision.threshold)
            record["canonical_min_margin"] = str(decision.min_margin)
            record["canonical_runner_up_score"] = "" if decision.runner_up_score is None else str(decision.runner_up_score)
            record["canonical_observed_margin"] = "" if decision.observed_margin is None else str(decision.observed_margin)
            record["publication_status"] = PUBLICATION_STATUS_GOLD if selected else PUBLICATION_STATUS_SILVER
    return records


def _select_published_pt_rows(records: List[Dict[str, str]]) -> List[Dict[str, str]]:
    return [
        record
        for record in records
        if record.get("canonical_state") == CanonicalState.SELECTED.value
        and record.get("publication_status") == PUBLICATION_STATUS_GOLD
    ]


def _field_or_missing(
    *,
    value: str,
    raw_value: str = "",
    source_type: str,
    confidence: str,
    rule_id: str,
    warning: str = "",
) -> Dict[str, Any]:
    if not _clean_spaces(str(value or "")):
        return make_missing_field(rule_id=rule_id, warning=warning or "missing")
    return make_field(
        value=value,
        raw_value=raw_value or value,
        source_type=source_type,
        confidence=confidence,
        rule_id=rule_id,
        warning=warning,
    )


def _period_source_type(period_source: str) -> str:
    if period_source == PERIOD_SOURCE_DIRECT:
        return SOURCE_DOCUMENT_TEXT
    if period_source == PERIOD_SOURCE_SIGNATURE:
        return SOURCE_DERIVED
    return SOURCE_MISSING


def _build_contract_fields(
    *,
    record: Dict[str, str],
    preview: Dict[str, str],
    snapshot: Dict[str, Any],
    partner_field: Dict[str, Any],
) -> Dict[str, Dict[str, Any]]:
    preview_objeto = _clean_spaces(str(preview.get("objeto", "") or ""))
    document_objeto = _extract_document_objeto(snapshot)
    vigencia_raw_source = _clean_spaces(record.get("vigencia_raw_source", ""))
    tables = snapshot.get("tables", []) or []
    metas_source = SOURCE_TABLE if tables and _clean_spaces(record.get("metas_raw", "")) else SOURCE_DOCUMENT_TEXT
    acoes_source = SOURCE_TABLE if tables and _clean_spaces(record.get("acoes_raw", "")) else SOURCE_DOCUMENT_TEXT
    period_source = _clean_spaces(record.get("period_source", ""))
    period_source_type = _period_source_type(period_source)
    period_confidence = CONFIDENCE_HIGH if period_source == PERIOD_SOURCE_DIRECT else CONFIDENCE_MEDIUM
    data_assinatura = _clean_spaces(record.get("data_assinatura", ""))

    return {
        "parceiro": partner_field,
        "vigencia_inicio": _field_or_missing(
            value=record.get("vigencia_inicio", ""),
            raw_value=record.get("prazo_inicio_raw", ""),
            source_type=period_source_type,
            confidence=period_confidence,
            rule_id=f"pt.vigencia.{period_source or PERIOD_SOURCE_MISSING}",
            warning=record.get("period_warning", ""),
        ),
        "vigencia_fim": _field_or_missing(
            value=record.get("vigencia_fim", ""),
            raw_value=record.get("prazo_fim_raw", ""),
            source_type=period_source_type,
            confidence=period_confidence,
            rule_id=f"pt.vigencia.{period_source or PERIOD_SOURCE_MISSING}",
            warning=record.get("period_warning", ""),
        ),
        "vigencia_raw": _field_or_missing(
            value=record.get("vigencia_raw", ""),
            source_type=vigencia_raw_source or SOURCE_MISSING,
            confidence=CONFIDENCE_MEDIUM,
            rule_id="pt.vigencia_raw.preview_or_document_text",
            warning="preview_fallback" if vigencia_raw_source == SOURCE_PREVIEW else "",
        ),
        "vigencia_rule_amount": _field_or_missing(
            value=record.get("rule_amount", ""),
            raw_value=record.get("vigencia_raw", ""),
            source_type=SOURCE_DERIVED,
            confidence=CONFIDENCE_MEDIUM,
            rule_id="pt.vigencia.rule.duration",
            warning=record.get("period_warning", ""),
        ),
        "vigencia_rule_unit": _field_or_missing(
            value=record.get("rule_unit", ""),
            raw_value=record.get("vigencia_raw", ""),
            source_type=SOURCE_DERIVED,
            confidence=CONFIDENCE_MEDIUM,
            rule_id="pt.vigencia.rule.duration",
            warning=record.get("period_warning", ""),
        ),
        "vigencia_rule_anchor": _field_or_missing(
            value=record.get("rule_anchor", ""),
            raw_value=record.get("vigencia_raw", ""),
            source_type=SOURCE_DERIVED,
            confidence=CONFIDENCE_MEDIUM,
            rule_id="pt.vigencia.rule.anchor",
            warning=record.get("period_warning", ""),
        ),
        "data_assinatura": _field_or_missing(
            value=data_assinatura,
            raw_value=record.get("datas_assinatura", "") or data_assinatura,
            source_type=SOURCE_DOCUMENT_TEXT,
            confidence=CONFIDENCE_MEDIUM,
            rule_id="pt.data_assinatura.assinaturas_eletronicas_ou_fecho",
        ),
        "objeto": _field_or_missing(
            value=record.get("objeto", ""),
            raw_value=document_objeto or preview_objeto,
            source_type=SOURCE_DOCUMENT_TEXT if document_objeto else SOURCE_PREVIEW,
            confidence=CONFIDENCE_HIGH if document_objeto else CONFIDENCE_MEDIUM,
            rule_id="pt.objeto.preview_or_document_text",
            warning="" if document_objeto else "preview_fallback",
        ),
        "metas_raw": _field_or_missing(
            value=record.get("metas_raw", ""),
            source_type=metas_source,
            confidence=CONFIDENCE_MEDIUM,
            rule_id="pt.execucao.metas",
        ),
        "acoes_raw": _field_or_missing(
            value=record.get("acoes_raw", ""),
            source_type=acoes_source,
            confidence=CONFIDENCE_MEDIUM,
            rule_id="pt.execucao.acoes",
        ),
        ATTRIBUICOES_COLUMN: _field_or_missing(
            value=record.get(ATTRIBUICOES_COLUMN, ""),
            source_type=SOURCE_DOCUMENT_TEXT,
            confidence=CONFIDENCE_MEDIUM,
            rule_id="pt.atribuicoes.document_text",
        ),
    }


def _pt_source_kind(source_type: str) -> SourceKind | None:
    if source_type == SOURCE_PREVIEW:
        return SourceKind.PREVIEW
    if source_type == SOURCE_DERIVED:
        return SourceKind.DERIVED
    if source_type in {SOURCE_DOCUMENT_TEXT, SOURCE_TABLE}:
        return SourceKind.DOCUMENT
    return None


def _pt_document_identity(record: Dict[str, Any], payload: Dict[str, Any]) -> DocumentIdentity:
    collection = payload.get("collection", {}) or {}
    snapshot = payload.get("snapshot", {}) or {}
    source_url = _clean_spaces(str(collection.get("source_url") or snapshot.get("url") or "")) or None
    query = parse_qs(urlparse(source_url).query) if source_url else {}
    document_values = query.get("id_documento", ())
    candidate_values = query.get("id_anexo", ())
    document_id = _clean_spaces(str(collection.get("document_id", "") or "")) or None
    candidate_id = _clean_spaces(str(collection.get("candidate_id", "") or "")) or None
    if document_id is None and len(document_values) == 1 and document_values[0].strip().isdigit():
        document_id = document_values[0].strip()
    if candidate_id is None and len(candidate_values) == 1 and candidate_values[0].strip().isdigit():
        candidate_id = candidate_values[0].strip()
    if document_id == _clean_spaces(str(record.get("processo", "") or "")):
        document_id = None
    return DocumentIdentity(
        process_id=record.get("processo", ""),
        document_id=document_id,
        candidate_id=candidate_id,
        source_url=source_url,
    )


def _execution_entries_v2(
    snapshot: Dict[str, Any],
    identity: DocumentIdentity,
    source_path: str | Path | None,
) -> List[Dict[str, Any]]:
    serialized: List[Dict[str, Any]] = []
    for entry in _execution_entries_from_tables(snapshot):
        item: Dict[str, Any] = {
            "table_index": entry["table_index"],
            "row_index": entry["row_index"],
            "position": entry["position"],
        }
        for field_name in ("meta", "acao", "responsavel", "periodo", "produto"):
            field = entry.get(field_name)
            if not field:
                item[field_name] = None
                continue
            evidence = FieldEvidence(
                field_name=f"execution.{field_name}",
                source_kind=SourceKind.DOCUMENT,
                source_document=identity,
                relation=field["relation"],
                rule_id=field["rule_id"],
                location=EvidenceLocation(
                    source_path=str(source_path) if source_path else None,
                    table_index=field["table_index"],
                    row_index=field["row_index"],
                    column_index=field["column_index"],
                ),
                raw_evidence=field["value"],
            )
            item[field_name] = {
                "value": field["value"],
                "relation": field["relation"],
                "evidence": evidence.to_dict(),
            }
        serialized.append(item)
    return serialized


def build_pt_v2_record(
    record: Dict[str, Any],
    payload: Dict[str, Any],
    preview: Dict[str, str],
    *,
    source_path: str | Path | None = None,
    identity: DocumentIdentity | None = None,
) -> Dict[str, Any]:
    """Build additive PT V2 provenance without changing legacy resolution."""

    identity = identity if identity is not None else _pt_document_identity(record, payload)
    contract = record.get("normalization_contract", {})
    legacy_fields = contract.get("fields", {}) if isinstance(contract, dict) else {}
    location = EvidenceLocation(source_path=str(source_path)) if source_path else None
    field_results: List[FieldResult] = []
    snapshot = payload.get("snapshot", {}) or {}
    observations = signature_observations(str(snapshot.get("text", "") or ""))
    temporal_period = record.get("_temporal_period", {})
    for field_name, field in legacy_fields.items():
        if not isinstance(field, dict):
            continue
        if field_name == "data_assinatura":
            field_results.extend(
                signature_field_result(name, record.get(name, ""), observations, identity,
                                       str(source_path) if source_path else None, "pt")
                for name in ("data_assinatura", "datas_assinatura")
            )
            continue
        value = field.get("value")
        present = value is not None and (not isinstance(value, str) or bool(value.strip()))
        if field.get("partner_evidence"):
            field_results.append(FieldResult(
                field_name=field_name,
                state=FieldState.PRESENT if present else FieldState.CONFLICT,
                value=value if present else None,
                evidences=tuple(FieldEvidence(
                    field_name=field_name, source_kind=SourceKind.DOCUMENT, source_document=identity,
                    rule_id=item["rule_id"], raw_evidence=item["raw_value"],
                    location=EvidenceLocation(
                        source_path=str(source_path) if source_path else None,
                        table_index=item.get("table_index"), row_index=item.get("row_index"), column_index=item.get("column_index"),
                    ),
                ) for item in field["partner_evidence"]),
            ))
            continue
        unresolved_period = (
            field_name in {"vigencia_inicio", "vigencia_fim"}
            and not present
            and (
                bool(record.get("missing_base_date"))
                or record.get("period_warning") in {"periodo_explicito_parcial", "vigencia_fim_anterior_ao_inicio"}
            )
        )
        field_location = location
        endpoint_row = {"vigencia_inicio": "start_row", "vigencia_fim": "end_row"}.get(field_name)
        endpoint_raw = record.get({"start_row": "prazo_inicio_raw", "end_row": "prazo_fim_raw"}.get(endpoint_row, ""), "")
        if endpoint_row and temporal_period.get(endpoint_row):
            field_location = EvidenceLocation(
                source_path=str(source_path) if source_path else None,
                table_index=temporal_period["table_index"], row_index=temporal_period[endpoint_row], column_index=2,
            )
        evidences: Tuple[FieldEvidence, ...] = ()
        if present or unresolved_period:
            source_kind = _pt_source_kind(str(field.get("source_type", "") or ""))
            if unresolved_period:
                source_kind = _pt_source_kind(str(record.get("vigencia_raw_source", "") or ""))
            if source_kind is not None:
                evidence_items = [
                    FieldEvidence(
                        field_name=field_name,
                        source_kind=source_kind,
                        source_document=identity if source_kind is not SourceKind.PREVIEW else None,
                        rule_id=_clean_spaces(str(field.get("rule_id", "") or "")) or None,
                        location=field_location if source_kind is not SourceKind.PREVIEW else None,
                        raw_evidence=_clean_spaces(
                            str(
                                field.get("evidence", "")
                                or field.get("raw_value", "")
                                or endpoint_raw
                                or (record.get("vigencia_raw", "") if unresolved_period else "")
                            )
                        ) or None,
                    ),
                ]
                temporal_derivation = field_name in {
                    "vigencia_inicio",
                    "vigencia_fim",
                    "vigencia_rule_amount",
                    "vigencia_rule_unit",
                    "vigencia_rule_anchor",
                }
                raw_source_kind = _pt_source_kind(
                    str(record.get("vigencia_raw_source", "") or "")
                )
                if (
                    source_kind is SourceKind.DERIVED
                    and temporal_derivation
                    and raw_source_kind in {SourceKind.DOCUMENT, SourceKind.PREVIEW}
                ):
                    evidence_items.append(
                        FieldEvidence(
                            field_name=field_name,
                            source_kind=raw_source_kind,
                            source_document=identity if raw_source_kind is SourceKind.DOCUMENT else None,
                            rule_id="pt.vigencia.observed_rule_input",
                            location=location if raw_source_kind is SourceKind.DOCUMENT else None,
                            raw_evidence=_clean_spaces(str(record.get("vigencia_raw", "") or "")) or None,
                        )
                    )
                preview_key = "vigencia" if field_name == "vigencia_raw" else field_name
                preview_value = _clean_spaces(str(preview.get(preview_key, "") or ""))
                preview_has_content = _has_content(
                    preview_value,
                    min_alpha=4 if field_name == "parceiro" else 8,
                )
                if source_kind is SourceKind.DOCUMENT and field_name in {"parceiro", "objeto", "vigencia_raw"} and preview_has_content:
                    evidence_items.append(
                        FieldEvidence(
                            field_name=field_name,
                            source_kind=SourceKind.PREVIEW,
                            rule_id=f"pt.{field_name}.preview_enrichment",
                            raw_evidence=preview_value,
                        )
                    )
                if source_kind is SourceKind.DERIVED and field_name in {"vigencia_inicio", "vigencia_fim"}:
                    evidence_items.extend(signature_field_result(
                        field_name, str(value or ""), observations, identity,
                        str(source_path) if source_path else None, "pt",
                    ).evidences)
                evidences = tuple(evidence_items)
        field_results.append(
            FieldResult(
                field_name=field_name,
                state=(
                    FieldState.PRESENT
                    if present and not (
                        field_name == ATTRIBUICOES_COLUMN
                        and record.get("atribuicoes_state") == FieldState.NOT_APPLICABLE.value
                    )
                    else FieldState(record["atribuicoes_state"])
                    if field_name == ATTRIBUICOES_COLUMN
                    else FieldState.CONFLICT
                    if unresolved_period and record.get("period_warning") == "vigencia_fim_anterior_ao_inicio"
                    else FieldState.UNRESOLVED
                    if unresolved_period
                    else FieldState.NOT_EVALUATED
                ),
                value=(
                    value
                    if present and not (
                        field_name == ATTRIBUICOES_COLUMN
                        and record.get("atribuicoes_state") == FieldState.NOT_APPLICABLE.value
                    )
                    else None
                ),
                evidences=evidences,
            )
        )

    if temporal_period.get("role") == "execucao":
        for endpoint in ("inicio", "fim"):
            field_name = f"prazo_{endpoint}"
            value, raw = record.get(field_name), record.get(f"{field_name}_raw")
            field_results.append(FieldResult(
                field_name, FieldState.PRESENT if value else FieldState.UNRESOLVED, value or None,
                (FieldEvidence(
                    field_name=field_name, source_kind=SourceKind.DOCUMENT, source_document=identity,
                    rule_id="pt.prazo.periodo_de_execucao", raw_evidence=raw, location=location,
                ),) if raw else (),
            ))

    adapted = adapt_legacy_record(
        {
            **record,
            "process_id": identity.process_id,
            "document_id": identity.document_id,
            "candidate_id": identity.candidate_id,
            "source_url": identity.source_url,
            "acquisition_state": record.get("acquisition_state") or persisted_acquisition_state(payload),
        }
    )
    adapted["fields"] = [field.to_dict() for field in field_results]
    if (
        record.get("canonical_state") == CanonicalState.SELECTED.value
        and record.get("publication_status") == PUBLICATION_STATUS_GOLD
    ):
        adapted["semantic_state"] = replace(
            SemanticState.from_dict(adapted["semantic_state"]),
            classification=ClassificationState.CONFIRMED,
            resolved_class=record.get("resolved_document_type") or RESOLVED_TYPE_PT,
            canonical=CanonicalState.SELECTED,
            publication=PublicationState.PUBLISHED,
        ).to_dict()
    adapted["execution_entries"] = _execution_entries_v2(
        payload.get("snapshot", {}) or {},
        identity,
        source_path,
    )
    return adapted


def build_normalized_record(payload: Dict[str, Any], preview: Dict[str, str], json_path: Path) -> Dict[str, Any]:
    snapshot = payload.get("snapshot", {}) or {}
    collection = payload.get("collection", {}) or {}
    analysis = payload.get("analysis", {}) or {}
    text = str(snapshot.get("text", "") or "")
    signature_dates = observed_signature_dates(signature_observations(text))
    last_explicit = bool(re.search(
        r"\b(?:vigencia|vigorara|termino)\b[^.]{0,160}\b(?:da|apos a) ultima assinatura\b",
        _normalize_text(text),
    ))
    adjudicated_signature = adjudicate_signature(signature_dates, last_explicit=last_explicit)
    period = _extract_period_from_snapshot(
        snapshot,
        payload.get("prazos", {}) or {},
        adjudicated_signature,
    )
    document_vigencia_raw = " a ".join(
        part for part in (period["prazo_inicio_raw"], period["prazo_fim_raw"]) if _clean_spaces(part)
    )
    preview_vigencia_raw = _clean_spaces(str(preview.get("vigencia", "") or ""))
    is_execution_period = period.get("role") == "execucao"
    if is_execution_period:
        vigencia_raw, vigencia_raw_source = "", SOURCE_MISSING
    elif document_vigencia_raw:
        vigencia_raw = document_vigencia_raw
        vigencia_raw_source = SOURCE_DOCUMENT_TEXT
    else:
        vigencia_raw = preview_vigencia_raw
        vigencia_raw_source = SOURCE_PREVIEW if _has_content(preview_vigencia_raw, min_alpha=2) else SOURCE_MISSING
        if vigencia_raw_source == SOURCE_PREVIEW:
            period = normalize_pt_period(
                preview_vigencia_raw,
                "",
                {"signature_date": adjudicated_signature},
            ).to_record()
    validation_status = _clean_spaces(str(analysis.get("validation_status", "") or "")) or VALIDATION_STATUS_VALID
    is_canonical_candidate = bool(analysis.get("is_canonical_candidate", validation_status == VALIDATION_STATUS_VALID))
    classification_reason = (
        _clean_spaces(str(analysis.get("classification_reason", "") or ""))
        or period["period_warning"]
        or CLASSIFICATION_REASON_PT
    )
    if validation_status == VALIDATION_STATUS_VALID and (issue := document_extraction_issue(payload)):
        validation_status = VALIDATION_STATUS_REJECTED
        is_canonical_candidate = False
        classification_reason = issue
    partner_field = _partner_field(snapshot, preview)
    parceiro = partner_field["value"] or ""
    objeto = _extract_objeto(snapshot, preview)
    atribuicoes = _extract_atribuicoes(snapshot)
    atribuicoes_state = _atribuicoes_state(atribuicoes)
    metas = _extract_metas(snapshot)
    acoes = _extract_acoes(snapshot)
    record = {
        "captured_at": _clean_spaces(str(payload.get("captured_at", "") or "")),
        "requested_type": _clean_spaces(str(payload.get("requested_type", "") or "")) or REQUESTED_TYPE_PT,
        "resolved_document_type": _clean_spaces(str(analysis.get("resolved_document_type", "") or "")) or _clean_spaces(str(payload.get("resolved_document_type", "") or "")) or RESOLVED_TYPE_PT,
        "processo": _clean_spaces(str(payload.get("processo", "") or "")),
        "documento": _clean_spaces(str(payload.get("documento", "") or "")),
        "parceiro": parceiro,
        "data_assinatura": adjudicated_signature,
        "datas_assinatura": _signature_dates_value(signature_dates),
        "vigencia_raw": vigencia_raw,
        "vigencia_raw_source": vigencia_raw_source,
        "vigencia_preview_raw": preview_vigencia_raw,
        "vigencia_inicio": "" if is_execution_period else period["prazo_inicio"],
        "vigencia_fim": "" if is_execution_period else period["prazo_fim"],
        "_temporal_period": period,
        "objeto": objeto,
        ATTRIBUICOES_COLUMN: atribuicoes,
        "atribuicoes_state": atribuicoes_state.value,
        "metas_raw": metas,
        "acoes_raw": acoes,
        "prazo_inicio_raw": period["prazo_inicio_raw"],
        "prazo_inicio": period["prazo_inicio"],
        "prazo_fim_raw": period["prazo_fim_raw"],
        "prazo_fim": period["prazo_fim"],
        "period_source": period["period_source"],
        "period_warning": period["period_warning"],
        "period_class": period.get("period_class", ""),
        "rule_amount": period.get("rule_amount", ""),
        "rule_unit": period.get("rule_unit", ""),
        "rule_anchor": period.get("rule_anchor", ""),
        "missing_base_date": period.get("missing_base_date", ""),
        "selection_reason": _clean_spaces(str(collection.get("selection_reason", "") or "")),
        "classification_reason": classification_reason,
        "validation_status": validation_status,
        "snapshot_mode": _clean_spaces(str(snapshot.get("extraction_mode", "") or "")),
        "preview_numero_act": _clean_spaces(str(preview.get("numero_act", "") or "")),
        "json_path": str(json_path),
    }
    contract_fields = _build_contract_fields(record=record, preview=preview, snapshot=snapshot, partner_field=partner_field)
    for field_name, audit_name in (
        ("parceiro", "parceiro"),
        ("objeto", "objeto"),
        ("vigencia_raw", "vigencia"),
    ):
        field = contract_fields[field_name]
        record[f"field_source_{audit_name}"] = _clean_spaces(str(field.get("source_type", "") or ""))
        record[f"field_evidence_{audit_name}"] = _clean_spaces(
            str(field.get("evidence", "") or field.get("raw_value", "") or "")
        )
    record["vigencia_textual_state"] = "PRESENT" if _clean_spaces(record["vigencia_raw"]) else "ABSENT"
    if record["vigencia_inicio"] and record["vigencia_fim"]:
        record["vigencia_period_state"] = "RESOLVED"
    elif record["vigencia_inicio"] or record["vigencia_fim"]:
        record["vigencia_period_state"] = "PARTIAL"
    elif record["vigencia_raw"]:
        record["vigencia_period_state"] = "UNRESOLVED"
    else:
        record["vigencia_period_state"] = "ABSENT"
    status, captured = _classify_record(record, contract_fields)
    record["normalization_status"] = status
    record["captured_focus_fields"] = str(captured)
    record["publication_status"] = (
        PUBLICATION_STATUS_GOLD
        if is_canonical_candidate and status == "completo_padronizado"
        else PUBLICATION_STATUS_SILVER
    )
    record["canonical_score"] = str(_pt_canonical_score(payload, record))
    record["normalization_contract"] = build_document_contract(
        processo=record["processo"],
        requested_type=record["requested_type"],
        resolved_document_type=record["resolved_document_type"],
        documento=record["documento"] or None,
        found=True,
        is_canonical_candidate=is_canonical_candidate,
        validation_status=record["validation_status"],
        publication_status=record["publication_status"],
        normalization_status=record["normalization_status"],
        fields=contract_fields,
        extra_issues=[record.get("period_warning", "")],
    )
    return record


def export_normalized_csv(output_dir: Path, logger: Any = None) -> Dict[str, Any]:
    csv_writer.ensure_output_dir(output_dir)
    settings = get_settings()
    preview_map = _load_preview_map(output_dir, logger=logger)
    json_paths = sorted(output_dir.glob("plano_trabalho_*.json"))
    if not json_paths:
        _log(logger, "info", "Normalizador PT: nenhum JSON de plano de trabalho encontrado em %s.", output_dir)
        return {"records": 0, "csv_path": None, "latest_path": None}

    records: List[Dict[str, str]] = []
    payloads_by_record: Dict[int, Dict[str, Any]] = {}
    previews_by_record: Dict[int, Dict[str, str]] = {}
    for json_path in json_paths:
        try:
            payload = _read_json(json_path)
            processo = _clean_spaces(str(payload.get("processo", "") or ""))
            preview = preview_map.get(processo, {})
            record = build_normalized_record(payload, preview, json_path)
            records.append(record)
            payloads_by_record[id(record)] = payload
            previews_by_record[id(record)] = preview
        except Exception as exc:
            _log(logger, "warning", "Normalizador PT: falha ao processar %s (%s).", json_path, exc)

    columns = [
        "captured_at",
        "requested_type",
        "resolved_document_type",
        "processo",
        "documento",
        "parceiro",
        "data_assinatura",
        "datas_assinatura",
        "vigencia_raw",
        "vigencia_inicio",
        "vigencia_fim",
        "objeto",
        ATTRIBUICOES_COLUMN,
        "metas_raw",
        "acoes_raw",
        "prazo_inicio_raw",
        "prazo_inicio",
        "prazo_fim_raw",
        "prazo_fim",
        "period_source",
        "period_warning",
        "period_class",
        "rule_amount",
        "rule_unit",
        "rule_anchor",
        "missing_base_date",
        "selection_reason",
        "classification_reason",
        "validation_status",
        "publication_status",
        "snapshot_mode",
        "preview_numero_act",
        "normalization_status",
        "captured_focus_fields",
        "canonical_score",
        "canonical_candidate_id",
        "canonical_key",
        "canonical_state",
        "canonical_reason",
        "canonical_selection_reason",
        "canonical_threshold",
        "canonical_min_margin",
        "canonical_runner_up_score",
        "canonical_observed_margin",
        "json_path",
    ]

    apply_pt_canonical_selection(
        records,
        payloads_by_record,
        threshold=getattr(settings, "pt_canonical_minimum_score", PT_CANONICAL_MINIMUM_SCORE),
        min_margin=getattr(settings, "pt_canonical_minimum_margin", PT_CANONICAL_MINIMUM_MARGIN),
    )
    audit_columns = [
        *columns[:-1],
        "field_source_parceiro",
        "field_evidence_parceiro",
        "field_source_objeto",
        "field_evidence_objeto",
        "field_source_vigencia",
        "field_evidence_vigencia",
        "vigencia_textual_state",
        "vigencia_period_state",
        "json_path",
    ]
    audit_path = output_dir / "pt_auditoria_latest.csv"
    csv_writer.write_csv(records, audit_path, columns=audit_columns)

    diagnostic_columns = [
        "processo",
        "documento",
        "prazo_inicio_raw",
        "prazo_inicio",
        "prazo_fim_raw",
        "prazo_fim",
        "period_class",
        "period_source",
        "rule_amount",
        "rule_unit",
        "rule_anchor",
        "missing_base_date",
        "period_warning",
        "normalization_status",
        "publication_status",
        "canonical_score",
        "json_path",
    ]
    diagnostics_path = output_dir / "pt_period_diagnostics_latest.csv"
    csv_writer.write_csv(records, diagnostics_path, columns=diagnostic_columns)

    published_rows = _select_published_pt_rows(records)
    csv_path = output_dir / "pt_normalizado_latest.csv"
    complete_path = output_dir / "pt_normalizado_completo_latest.csv"
    # O primeiro nome e canonico. O segundo permanece como alias legado byte a byte.
    csv_writer.write_csv(published_rows, csv_path, columns=columns)
    shutil.copyfile(csv_path, complete_path)
    v2_path = None
    if settings.v2_dual_write:
        envelope = {
            "schema_version": V2_SCHEMA_VERSION,
            "legacy_artifact": csv_path.name,
            "records": [
                build_pt_v2_record(
                    record,
                    payloads_by_record[id(record)],
                    previews_by_record[id(record)],
                    source_path=Path(str(record.get("json_path", ""))).relative_to(output_dir).as_posix(),
                )
                for record in published_rows
            ],
        }
        v2_path = write_v2_sidecar(v2_sidecar_path(csv_path), envelope, family="PT")

    _log(
        logger,
        "info",
        "Normalizador PT: auditoria=%d publicados_gold=%d arquivo=%s.",
        len(records),
        len(published_rows),
        csv_path,
    )
    return {
        "records": len(published_rows),
        "audit_records": len(records),
        "csv_path": csv_path,
        "latest_path": csv_path,
        "audit_path": audit_path,
        "diagnostics_path": diagnostics_path,
        "complete_path": complete_path,
        "complete_latest_path": complete_path,
        "v2_path": v2_path,
    }
