from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional


from app.services.artifact_references import resolve_artifact
from app.config import get_settings
from app.documents.common import document_extraction_issue, identity_from_source_url, persisted_acquisition_state
from app.output import csv_writer
from app.services.act_normalizer import (
    DOC_CLASS_MEMORANDO,
    PUBLICATION_STATUS_GOLD,
    classify_cooperation_snapshot,
)
from app.services.administrativo_field_policy import (
    ADMINISTRATIVE_FIELD_PROFILES,
    field_policy_for_class,
    field_state_for_policy,
    quality_status,
)
from app.services.contract_adapters import V2_SCHEMA_VERSION, adapt_legacy_record, v2_sidecar_path, write_v2_sidecar
from app.services.field_states import FieldResult, FieldState
from app.services.gold_contracts import EvidenceLocation, FieldEvidence, SourceKind
from app.services.normalization_contract import DocumentIdentity
from app.services.pipeline_states import AcquisitionState
from app.services.publication_policy import evaluate_document_gold
from app.services.semantic_states import (
    ClassificationState,
    DocumentFunctionState,
    SemanticState,
)

from app.services.temporal_date import (
    DATE_TOKEN, adjudicate_signature, parse_document_date, signature_dates,
    signature_field_result, signature_observations,
)

DATE_PATTERN = r"\d{1,2}(?:[./-]\d{1,2}[./-]\d{4}|\s+de\s+[A-Za-z\u00c0-\u00ff]+\s+de\s+\d{4})"
PROCESS_PATTERN = r"[0-9]{5}\.[0-9]{6}/[0-9]{4}-[0-9]{2}"

NORMALIZED_COLUMNS = [
    "captured_at",
    "requested_type",
    "processo",
    "documento",
    "resolved_document_type",
    "funcao_administrativa",
    "origem",
    "destino",
    "data",
    "data_assinatura",
    "datas_assinatura",
    "assunto",
    "resumo",
    "acao_solicitada",
    "prazo",
    "documentos_mencionados",
    "selection_reason",
    "classification_reason",
    "validation_status",
    "publication_status",
    "snapshot_mode",
    "json_path",
]

_ADMIN_V2_FIELDS = (
    "resolved_document_type", "funcao_administrativa", "origem", "destino", "data",
    "data_assinatura", "datas_assinatura", "assunto", "resumo", "acao_solicitada",
    "prazo", "documentos_mencionados",
)

_ADMIN_DERIVED_RULES = {
    "resolved_document_type": "administrativo.classificacao.legacy",
    "funcao_administrativa": "administrativo.funcao.markers",
}

_ADMIN_DOCUMENT_RULES = {
    "origem": "administrativo.line_value.origem",
    "destino": "administrativo.line_value.destino",
    "assunto": "administrativo.assunto.line_or_title",
    "resumo": "administrativo.resumo.informative_sentences",
    "acao_solicitada": "administrativo.acao.marker",
    "prazo": "administrativo.prazo.pattern",
    "documentos_mencionados": "administrativo.documentos.regex",
}

_CURRENT_ACTION_PATTERN = re.compile(
    r"(?i)\b(?:solicita-se|solicito|solicitamos|solicitar|encaminha-se|encaminho|encaminhamos|encaminhar|"
    r"submeto|submetemos|submeter|recomenda-se|recomendo|recomendamos|recomendar)\b"
)
_HISTORICAL_CONTEXT_PATTERN = re.compile(
    r"(?i)\b(?:em\s+(?:19|20)\d{2}|anterior(?:mente)?|hist[oó]ric[oa]|procedimento anterior|"
    r"documento citado|foi|foram|havia|era)\b"
)
_DEADLINE_PATTERN = re.compile(
    r"(?i)\b(?:no\s+)?prazo\s+(?:de|para)?\s*[^\n.!?]{1,80}|"
    r"\bat[eé]\s+" + DATE_PATTERN + r"|\bem\s+at[eé]\s+\d+\s+dias?"
)


def _clean_spaces(value: Any) -> str:
    return " ".join(str(value or "").replace("\r", "\n").split()).strip()


def _read_json(path: Path) -> Dict[str, Any]:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _snapshot_text(snapshot: Dict[str, Any]) -> str:
    return str(snapshot.get("text", "") or "").replace("\r\n", "\n").replace("\r", "\n").strip()


def _line_value(text: str, labels: tuple[str, ...]) -> str:
    for label in labels:
        pattern = rf"(?im)^\s*{label}\s*[:\-]\s*(.+?)\s*$"
        match = re.search(pattern, text)
        if match:
            return _clean_spaces(match.group(1))
    return ""


_INSTITUTIONAL_ADDRESSEE = (
    r"(?:centro|comando|coordena[cç][aã]o|departamento|diretoria|gabinete|instituto|"
    r"estado-maior|minist[eé]rio|secretaria|superintend[eê]ncia|universidade)\s+.+"
)
_INSTITUTIONAL_OFFICE = re.compile(
    rf"(?:diretor(?:a)?\s*-?\s*geral|chefe)\s+d[ao]\s+({_INSTITUTIONAL_ADDRESSEE}|[A-Z][A-Za-z]{{2,}})",
    re.IGNORECASE,
)


_DESTINATION_LABELS = ("Para", "Ao", "A", "À", "Destino", "Destinatario", "Destinatário")


def _institutional_addressees(text: str) -> list[tuple[str, str, int]]:
    document = re.search(r"(?im)^\s*(?:of[ií]cio|memorando|despacho)\s+n(?:[º°o.]|[úu]mero)", text)
    if not document:
        return []
    subject = re.search(r"(?im)^\s*assunto\s*:", text[document.end():])
    if not subject:
        return []
    heading, *address = text[document.end():][:subject.start()].split("\n")
    lines = [line.strip() for line in address if line.strip()]
    recipients = []
    for index, line in enumerate(lines):
        match = re.fullmatch(rf"(?:ao|aos|à|às)\s+({_INSTITUTIONAL_ADDRESSEE})", line, re.IGNORECASE)
        if match:
            recipients.append((_clean_spaces(match[1].rstrip(",;")), line))
            continue
        salutation = re.fullmatch(r"(?:ao senhor|à senhora)(?:\s+(.+))?", line, re.IGNORECASE)
        if not salutation:
            continue
        block = lines[index + 1:index + 5] if not salutation[1] else []
        named = [item for item in block if re.fullmatch(_INSTITUTIONAL_ADDRESSEE, item, re.IGNORECASE)]
        if len(named) == 1:
            recipients.append((_clean_spaces(named[0]), named[0]))
        elif not named:
            for office, raw in [(salutation[1] or "", line), *((item, item) for item in block)]:
                match = _INSTITUTIONAL_OFFICE.fullmatch(office.rstrip(",;"))
                if match and (" " in match[1] or re.search(rf"/{re.escape(match[1])}(?=/|\s|$)", heading, re.IGNORECASE)):
                    recipients.append((_clean_spaces(match[1]), raw))
    return [(name, raw, text.index(raw, document.end())) for name, raw in dict.fromkeys(recipients)]


def _date_context(prefix: str, suffix: str) -> str:
    """Recognize only explicit document datelines observed in the baseline.

    Whole-line matching prevents an inline citation from becoming a dateline.
    Unknown places and free-standing dates require further evidence.
    """
    if re.fullmatch(r"\s*[.;]?\s*", suffix):
        if re.fullmatch(r"\s*Data(?:\s+(?:do documento|de emiss[ãa]o|de elabora[cç][ãa]o))?\s*:\s*", prefix, re.I):
            return "document_label"
        if re.fullmatch(
            r"\s*(?:Bras[ií]lia(?:,\s*DF)?|Porto Velho|S[ãa]o Jos[eé] dos Campos)"
            r"\s*,\s*(?:em\s+)?", prefix, re.I,
        ):
            return "city_date"
    if re.search(r"\b(?:lei|portaria|decreto|norma|resolu[çc][ãa]o|instru[çc][ãa]o)\b", prefix[-160:], re.I):
        return "normative_reference"
    if re.search(r"assinad[oa].*\bem\s*$", prefix, re.I):
        return "signature"
    if re.search(r"\b(?:prazo|per[íi]odo|vig[êe]ncia|at[ée])\b", prefix, re.I):
        return "period_or_deadline"
    if re.search(r"\b(?:processo|documento|of[íi]cio|memorando|despacho|nota|hist[óo]rico)\b", prefix, re.I):
        return "mentioned_document_or_history"
    return "uncontextualized"


def _resolve_document_date(
    text: str, *, identity: DocumentIdentity, source_path: str | Path | None,
    absent_state: FieldState, tables: list | None = None,
) -> FieldResult:
    """Resolve document data without positional, signature or process-year fallbacks."""
    candidates = []
    for match in re.finditer(DATE_TOKEN, text, re.I):
        start = text.rfind("\n", 0, match.start()) + 1
        end = text.find("\n", match.end())
        prefix = text[start:match.start()]
        suffix = text[match.end():end if end >= 0 else len(text)]
        context = _date_context(prefix, suffix)
        value, precision = parse_document_date(match.group())
        if precision != "dia" and context not in {"document_label", "city_date"}:
            continue
        evidence = FieldEvidence(
            field_name="data", source_kind=SourceKind.DOCUMENT,
            source_document=identity, raw_evidence=match.group(),
            rule_id=f"administrativo.data.{context}" if precision == "dia" else f"administrativo.data.precisao_{precision}",
            location=EvidenceLocation(
                source_path=str(source_path) if source_path else None,
                section=context, position=match.start(),
            ),
        )
        candidates.append((value if precision == "dia" else "", context, evidence))
    for table_index, table in enumerate(tables or [], 1):
        rows = table.get("rows", []) if isinstance(table, dict) else table
        for row_index, row in enumerate(rows, 1):
            if len(row) != 2 or _date_context(f"{_clean_spaces(row[0]).rstrip(':')}:", "") != "document_label":
                continue
            raw = _clean_spaces(row[1])
            if not raw:
                continue
            value, precision = parse_document_date(raw)
            candidates.append((value if precision == "dia" else "", "document_label", FieldEvidence(
                field_name="data", source_kind=SourceKind.DOCUMENT, source_document=identity,
                raw_evidence=raw, rule_id=f"administrativo.data.tabela.{precision}",
                location=EvidenceLocation(source_path=str(source_path) if source_path else None,
                                          table_index=table_index, row_index=row_index, column_index=2),
            )))
    plausible = [c for c in candidates if c[0] and c[1] in {"document_label", "city_date"}]
    values = {c[0] for c in plausible}
    if len(values) == 1:
        return FieldResult(
            field_name="data", state=FieldState.PRESENT, value=next(iter(values)),
            evidences=tuple(c[2] for c in plausible),
        )
    return FieldResult(
        field_name="data",
        state=FieldState.CONFLICT if len(values) > 1 else FieldState.UNRESOLVED if candidates else absent_state,
        evidences=tuple(c[2] for c in candidates),
    )


def _extract_assunto(snapshot: Dict[str, Any], text: str) -> str:
    assunto = _line_value(text, ("Assunto", "Interessado", "Referencia", "Referência"))
    if assunto:
        return assunto
    return _clean_spaces(snapshot.get("title", ""))


def _extract_resumo_legacy(text: str) -> str:
    if not text:
        return ""
    sentences = re.split(r"(?<=[.!?])\s+", text)
    useful = [sentence for sentence in sentences if len(sentence) >= 30]
    return _clean_spaces(" ".join(useful[:2]))[:600]


_SUMMARY_STRUCTURAL_PREFIX = re.compile(
    r"(?i)^(?:of[ií]cio|memorando|nota\s+t[eé]cnica|despacho)\b[^.!?]{0,100}?\s[-–—]\s+"
)
_SUMMARY_HEADER_PATTERN = re.compile(
    r"(?i)^(?:minist[eé]rio\b|secretaria\b|gabinete\b|of[ií]cio\b|memorando\b|"
    r"nota\s+t[eé]cnica\b|despacho\b|ao\s+senhor\b)"
)
_SUMMARY_PROTOCOL_PATTERN = re.compile(
    r"(?i)^(?:refer[eê]ncia\s+ao\s+processo\b|processo\s+administrativo\s+de\s+refer[eê]ncia\b)"
)
_SUMMARY_PRIORITY_PATTERN = re.compile(
    r"(?i)\b(?:conclui-se|recomenda-se|recomendamos|solicita-se|solicitamos|aprovo|autorizo|"
    r"determino|concorda|confirmamos|encaminho|encaminha-se)\b"
)


def _extract_resumo_candidate(text: str) -> str:
    """Select literal, informative sentences for the ADM-P2-001 shadow benchmark."""

    if not text:
        return ""
    candidates: List[tuple[int, int, str]] = []
    for position, raw_sentence in enumerate(re.split(r"(?<=[.!?])\s+", text)):
        sentence = _clean_spaces(raw_sentence)
        if not sentence:
            continue
        sentence = _SUMMARY_STRUCTURAL_PREFIX.sub("", sentence).strip()
        if not sentence:
            continue
        score = 0
        if _SUMMARY_PRIORITY_PATTERN.search(sentence):
            score += 4
        if _SUMMARY_HEADER_PATTERN.search(sentence):
            score -= 4
        if _SUMMARY_PROTOCOL_PATTERN.search(sentence):
            score -= 4
        candidates.append((score, position, sentence))
    if not candidates:
        return ""
    selected = sorted(
        (candidate for candidate in candidates if candidate[0] > 0),
        key=lambda candidate: (-candidate[0], candidate[1]),
    )[:2]
    if not selected:
        non_structural = [candidate for candidate in candidates if candidate[0] >= 0]
        selected = non_structural[:2] or candidates[:1]
    selected.sort(key=lambda candidate: candidate[1])
    return _clean_spaces(" ".join(candidate[2] for candidate in selected))[:600]


def _extract_resumo(text: str) -> str:
    return _extract_resumo_candidate(text)


def _extract_acao_solicitada(text: str) -> str:
    for pattern in (
        r"(?i)\bsolicit(?:o|a|amos|ar)\b(.{0,280})",
        r"(?i)\bencaminh(?:o|a|amos|ar)\b(.{0,280})",
        r"(?i)\bsubmet(?:o|e|emos|er)\b(.{0,280})",
        r"(?i)\brecomend(?:o|a|amos|ar)\b(.{0,280})",
    ):
        match = re.search(pattern, text)
        if match:
            return _clean_spaces(match.group(0))[:350]
    return ""


def _context_segments(text: str):
    """Yield small observed text spans; context never crosses a sentence/line boundary."""
    for match in re.finditer(r"[^\n.!?]+[.!?]?", text):
        value = _clean_spaces(match.group())
        if value:
            yield value, match.start(), match.end()


def _field_evidence(
    field_name: str, raw: str, rule_id: str, section: str, position: int,
    identity: DocumentIdentity, source_path: str | Path | None,
) -> FieldEvidence:
    return FieldEvidence(
        field_name=field_name,
        source_kind=SourceKind.DOCUMENT,
        source_document=identity,
        rule_id=rule_id,
        raw_evidence=raw,
        location=EvidenceLocation(
            source_path=str(source_path) if source_path else None,
            section=section,
            position=position,
        ),
    )


def _resolve_assunto(
    snapshot: Dict[str, Any], text: str, *, identity: DocumentIdentity,
    source_path: str | Path | None, absent_state: FieldState,
) -> FieldResult:
    match = re.search(r"(?im)^\s*(?:Assunto|Interessado|Refer[eê]ncia)\s*[:\-]\s*(.+?)\s*$", text)
    if match:
        value = _clean_spaces(match.group(1))
        return FieldResult("assunto", FieldState.PRESENT, value, (
            _field_evidence(
                "assunto", match.group(0), "administrativo.assunto.explicit_line",
                "body", match.start(), identity, source_path,
            ),
        ))
    title = _clean_spaces(snapshot.get("title"))
    if title:
        return FieldResult("assunto", FieldState.PRESENT, title, (
            _field_evidence(
                "assunto", title, "administrativo.assunto.title_fallback",
                "title", 0, identity, source_path,
            ),
        ))
    return FieldResult("assunto", absent_state)


def _resolve_action_and_deadline(
    text: str, *, identity: DocumentIdentity, source_path: str | Path | None,
    action_absent_state: FieldState, deadline_absent_state: FieldState,
) -> tuple[FieldResult, FieldResult]:
    action_candidates = []
    deadline_candidates = []
    for segment, start, end in _context_segments(text):
        historical = bool(_HISTORICAL_CONTEXT_PATTERN.search(segment))
        action_match = _CURRENT_ACTION_PATTERN.search(segment)
        if action_match:
            raw = segment[action_match.start():]
            rule = "administrativo.acao.historical_context" if historical else "administrativo.acao.current_context"
            evidence = _field_evidence(
                "acao_solicitada", raw, rule,
                "historical_context" if historical else "current_request",
                start + action_match.start(), identity, source_path,
            )
            action_candidates.append((raw, historical, start, end, evidence))
        for deadline_match in _DEADLINE_PATTERN.finditer(segment):
            raw = _clean_spaces(deadline_match.group())
            evidence = _field_evidence(
                "prazo", raw,
                "administrativo.prazo.historical_context" if historical else "administrativo.prazo.candidate",
                "historical_context" if historical else "deadline_candidate",
                start + deadline_match.start(), identity, source_path,
            )
            deadline_candidates.append((raw, historical, start, end, evidence))

    current_actions = [candidate for candidate in action_candidates if not candidate[1]]
    if len(current_actions) == 1:
        action = FieldResult("acao_solicitada", FieldState.PRESENT, current_actions[0][0], (current_actions[0][4],))
    elif action_candidates:
        action = FieldResult(
            "acao_solicitada", FieldState.UNRESOLVED,
            evidences=tuple(candidate[4] for candidate in action_candidates),
        )
    else:
        action = FieldResult("acao_solicitada", action_absent_state)

    linked_deadlines = []
    if len(current_actions) == 1:
        action_span = current_actions[0][2:4]
        linked_deadlines = [
            candidate for candidate in deadline_candidates
            if not candidate[1] and candidate[2:4] == action_span
        ]
    if len(linked_deadlines) == 1:
        candidate = linked_deadlines[0]
        linked_evidence = _field_evidence(
            "prazo", candidate[0], "administrativo.prazo.linked_to_current_action",
            "current_action_context", candidate[4].location.position, identity, source_path,
        )
        deadline = FieldResult("prazo", FieldState.PRESENT, candidate[0], (linked_evidence,))
    elif deadline_candidates:
        deadline = FieldResult(
            "prazo", FieldState.UNRESOLVED,
            evidences=tuple(candidate[4] for candidate in deadline_candidates),
        )
    else:
        deadline = FieldResult("prazo", deadline_absent_state)
    return action, deadline


_MENTIONED_DOCUMENT_PATTERN = re.compile(
    r"(?i)\b(?P<label>documento\s+SEI|documento|doc\.?\s+SEI|SEI)"
    r"(?:\s*(?:n(?:[.\u00ba\u00b0o])?|n[u\u00fa]mero))?\s*[:#-]?\s*"
    r"\(?(?P<identifier>\d{6,})\)?"
)
_MENTIONED_URL_PATTERN = re.compile(r"https?://[^\s<>\"']+")


def _mentioned_reference_candidates(text: str) -> List[Dict[str, Any]]:
    """Return only references supported by SEI syntax or explicit context."""
    candidates: List[Dict[str, Any]] = []
    for match in re.finditer(PROCESS_PATTERN, text):
        candidates.append({
            "kind": "process", "identifier": match.group(), "raw": match.group(),
            "rule_id": "administrativo.referencia.process_pattern", "position": match.start(),
            "source_url": None,
        })
    for match in _MENTIONED_URL_PATTERN.finditer(text):
        raw_url = match.group().rstrip(".,;:)")
        parsed = identity_from_source_url(raw_url)
        if parsed["document_id"]:
            candidates.append({
                "kind": "document", "identifier": parsed["document_id"], "raw": raw_url,
                "rule_id": "administrativo.referencia.url.id_documento", "position": match.start(),
                "source_url": raw_url,
            })
        if parsed["candidate_id"]:
            candidates.append({
                "kind": "unresolved", "identifier": parsed["candidate_id"], "raw": raw_url,
                "rule_id": "administrativo.referencia.url.id_anexo", "position": match.start(),
                "source_url": raw_url,
            })
    for match in _MENTIONED_DOCUMENT_PATTERN.finditer(text):
        candidates.append({
            "kind": "document", "identifier": match.group("identifier"), "raw": match.group(),
            "rule_id": "administrativo.referencia.explicit_document_context", "position": match.start(),
            "source_url": None,
        })
    return candidates


def _typed_documentos_mencionados(
    text: str,
    processo: str,
    documento: str,
    *,
    source_identity: DocumentIdentity | None = None,
    source_path: str | Path | None = None,
) -> List[Dict[str, Any]]:
    references: List[Dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    # Preserve the legacy process-before-document ordering while deduplicating by semantic type.
    for candidate in _mentioned_reference_candidates(text):
        kind = candidate["kind"]
        identifier = candidate["identifier"]
        if (kind == "process" and identifier == processo) or (kind == "document" and identifier == documento):
            continue
        semantic_key = (kind, identifier)
        if semantic_key in seen:
            continue
        seen.add(semantic_key)
        reference_identity = DocumentIdentity(
            process_id=identifier if kind == "process" else None,
            document_id=identifier if kind == "document" else None,
            candidate_id=identifier if kind == "unresolved" else None,
            source_url=candidate["source_url"],
        )
        evidence = FieldEvidence(
            field_name="documentos_mencionados",
            source_kind=SourceKind.DOCUMENT,
            source_document=source_identity,
            raw_evidence=candidate["raw"],
            rule_id=candidate["rule_id"],
            location=EvidenceLocation(
                source_path=str(source_path) if source_path else None,
                section="body",
                position=candidate["position"],
            ),
        )
        references.append({
            "kind": kind,
            "identity": reference_identity.to_dict(),
            "raw": candidate["raw"],
            "rule_id": candidate["rule_id"],
            "evidence": evidence.to_dict(),
        })
    return references[:20]


def _extract_documentos_mencionados(text: str, processo: str, documento: str) -> str:
    values = []
    for reference in _typed_documentos_mencionados(text, processo, documento):
        identity = reference["identity"]
        value = identity["process_id"] or identity["document_id"]
        if value:
            values.append(value)
    return " | ".join(values)


def _classify_funcao(text: str) -> str:
    lowered = text.lower()
    checks = (
        ("encaminhamento", ("encaminh", "remeto", "submeto")),
        ("solicitação", ("solicit", "requisit", "requeiro")),
        ("resposta", ("em resposta", "respon", "manifestacao sobre")),
        ("aprovação", ("aprovo", "aprovacao", "de acordo", "autorizo")),
        ("ciência", ("ciencia", "para conhecimento", "tomo conhecimento")),
        ("correção", ("corrig", "retific", "ajust")),
        ("juntada", ("juntada", "juntar", "anexo", "anexamos")),
    )
    for label, markers in checks:
        if any(marker in lowered for marker in markers):
            return label
    return "outro"


def build_normalized_record(payload: Dict[str, Any], json_path: Path, fallback_record: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    fallback_record = fallback_record or {}
    snapshot = payload.get("snapshot", {}) if isinstance(payload.get("snapshot"), dict) else {}
    collection = payload.get("collection", {}) if isinstance(payload.get("collection"), dict) else {}
    processo = _clean_spaces(payload.get("processo") or fallback_record.get("processo"))
    documento = _clean_spaces(payload.get("documento") or fallback_record.get("documento"))
    analysis = classify_cooperation_snapshot(snapshot, "administrativo", collection_context=collection, processo=processo)
    text = _snapshot_text(snapshot)
    origem = _line_value(text, ("De", "Origem", "Remetente"))
    destino = _line_value(text, _DESTINATION_LABELS)
    if not destino:
        destino = " | ".join(dict.fromkeys(name for name, _, _ in _institutional_addressees(text)))

    dates = signature_dates(signature_observations(text))
    identity = DocumentIdentity(process_id=processo)
    data = _resolve_document_date(
        text, identity=identity, source_path=json_path, absent_state=FieldState.NOT_EVALUATED,
        tables=snapshot.get("tables"),
    )
    _, deadline = _resolve_action_and_deadline(
        text, identity=identity, source_path=json_path,
        action_absent_state=FieldState.NOT_EVALUATED, deadline_absent_state=FieldState.NOT_EVALUATED,
    )

    return {
        "captured_at": _clean_spaces(collection.get("captured_at") or fallback_record.get("captured_at")),
        "requested_type": _clean_spaces(analysis.get("resolved_document_type")) or "administrativo",
        "processo": processo,
        "documento": documento,
        "resolved_document_type": _clean_spaces(analysis.get("resolved_document_type")),
        "funcao_administrativa": _classify_funcao(text),
        "origem": origem,
        "destino": destino,
        "data": data.evidences[0].raw_evidence if data.value else "",
        "data_assinatura": adjudicate_signature(dates),
        "datas_assinatura": " | ".join(dates),
        "assunto": _extract_assunto(snapshot, text),
        "resumo": _extract_resumo(text),
        "acao_solicitada": _extract_acao_solicitada(text),
        "prazo": deadline.value or "",
        "documentos_mencionados": _extract_documentos_mencionados(text, processo, documento),
        "selection_reason": _clean_spaces(collection.get("selection_reason") or fallback_record.get("selection_reason")),
        "classification_reason": _clean_spaces(analysis.get("classification_reason")),
        "validation_status": _clean_spaces(analysis.get("validation_status")),
        "publication_status": _clean_spaces(analysis.get("publication_status")),
        "snapshot_mode": _clean_spaces(snapshot.get("extraction_mode") or fallback_record.get("snapshot_mode")),
        "json_path": str(json_path),
        "doc_class": _clean_spaces(analysis.get("doc_class")),
        "found": collection.get("found", fallback_record.get("found")),
        "acquisition_state": (
            collection.get("acquisition_state")
            or payload.get("acquisition_state")
            or fallback_record.get("acquisition_state")
        ),
        "acquisition_diagnostic_code": _clean_spaces(
            collection.get("acquisition_diagnostic_code")
            or payload.get("acquisition_diagnostic_code")
            or fallback_record.get("acquisition_diagnostic_code")
        ),
        "acquisition_diagnostic_stage": _clean_spaces(
            collection.get("acquisition_diagnostic_stage")
            or payload.get("acquisition_diagnostic_stage")
            or fallback_record.get("acquisition_diagnostic_stage")
        ),
    }


def _admin_identity(record: Dict[str, Any], payload: Dict[str, Any]) -> DocumentIdentity:
    collection = payload.get("collection", {}) if isinstance(payload.get("collection"), dict) else {}
    snapshot = payload.get("snapshot", {}) if isinstance(payload.get("snapshot"), dict) else {}
    observed = identity_from_source_url(collection.get("source_url") or snapshot.get("url"))
    document_id = _clean_spaces(collection.get("document_id")) or observed["document_id"]
    if document_id == _clean_spaces(record.get("processo")):
        document_id = None
    return DocumentIdentity(
        process_id=_clean_spaces(record.get("processo")),
        document_id=document_id,
        candidate_id=_clean_spaces(collection.get("candidate_id")) or observed["candidate_id"],
        source_url=observed["source_url"],
    )


def _admin_raw_evidence(field_name: str, record: Dict[str, Any], payload: Dict[str, Any]) -> str | None:
    snapshot = payload.get("snapshot", {}) if isinstance(payload.get("snapshot"), dict) else {}
    text = _snapshot_text(snapshot)
    if field_name in _ADMIN_DERIVED_RULES:
        source = _clean_spaces(text or snapshot.get("title"))
        return source[:600] or None
    if field_name == "assunto" and record.get("assunto") == _clean_spaces(snapshot.get("title")):
        return _clean_spaces(snapshot.get("title")) or None
    value = _clean_spaces(record.get(field_name))
    return value or None


def build_administrativo_v2_record(
    record: Dict[str, Any],
    payload: Dict[str, Any],
    *,
    source_path: str | Path | None = None,
    identity: DocumentIdentity | None = None,
) -> Dict[str, Any]:
    """Preserve legacy output and resolve the administrative date contextually in V2."""

    identity = identity if identity is not None else _admin_identity(record, payload)
    collection = payload.get("collection", {}) if isinstance(payload.get("collection"), dict) else {}
    snapshot = payload.get("snapshot", {}) if isinstance(payload.get("snapshot"), dict) else {}
    text = _snapshot_text(snapshot)
    mentioned_references = _typed_documentos_mencionados(
        text,
        _clean_spaces(record.get("processo")),
        _clean_spaces(record.get("documento")),
        source_identity=identity,
        source_path=source_path,
    )
    acquisition = AcquisitionState.from_dict(adapt_legacy_record({
        "found": record.get("found", collection.get("found")),
        "acquisition_state": record.get("acquisition_state") or persisted_acquisition_state(payload),
    })["acquisition_state"])
    resolved_class = _clean_spaces(record.get("doc_class") or record.get("resolved_document_type")) or None
    location = EvidenceLocation(source_path=str(source_path)) if source_path else None
    fields: List[FieldResult] = []
    field_states: Dict[str, FieldState] = {}
    absent_states = {
        field_name: field_state_for_policy(
            field_policy_for_class(resolved_class, field_name),
            value_present=False,
            acquisition=acquisition,
        )
        for field_name in ("assunto", "acao_solicitada", "prazo")
    }
    contextual_action, contextual_deadline = _resolve_action_and_deadline(
        text,
        identity=identity,
        source_path=source_path,
        action_absent_state=absent_states["acao_solicitada"],
        deadline_absent_state=absent_states["prazo"],
    )
    contextual_fields = {
        "assunto": _resolve_assunto(
            snapshot, text, identity=identity, source_path=source_path,
            absent_state=absent_states["assunto"],
        ),
        "acao_solicitada": contextual_action,
        "prazo": contextual_deadline,
    }
    addressees = _institutional_addressees(text)
    if addressees and not _line_value(text, _DESTINATION_LABELS):
        contextual_fields["destino"] = FieldResult(
            field_name="destino", state=FieldState.PRESENT,
            value=" | ".join(dict.fromkeys(name for name, _, _ in addressees)),
            evidences=tuple(_field_evidence(
                "destino", raw, identity=identity, source_path=source_path,
                rule_id="administrativo.destino.enderecamento_institucional",
                section="enderecamento", position=position,
            ) for _, raw, position in addressees),
        )
    observations = signature_observations(text)
    for field_name in _ADMIN_V2_FIELDS:
        if field_name in {"data_assinatura", "datas_assinatura"}:
            field = signature_field_result(
                field_name, record.get(field_name, ""), observations, identity,
                str(source_path) if source_path else None, "administrativo",
                field_state_for_policy(field_policy_for_class(resolved_class, field_name),
                                       value_present=False, acquisition=acquisition),
            )
            field_states[field_name] = field.state
            fields.append(field)
            continue
        if field_name == "data":
            field = _resolve_document_date(
                text, identity=identity, source_path=source_path, tables=snapshot.get("tables"),
                absent_state=field_state_for_policy(
                    field_policy_for_class(resolved_class, field_name),
                    value_present=False, acquisition=acquisition,
                ),
            )
            field_states[field_name] = field.state
            fields.append(field)
            continue
        if field_name in contextual_fields:
            field = contextual_fields[field_name]
            field_states[field_name] = field.state
            fields.append(field)
            continue
        value = record.get(field_name)
        present = value is not None and (not isinstance(value, str) or bool(value.strip()))
        evidences = ()
        if present:
            derived = field_name in _ADMIN_DERIVED_RULES
            evidences = (
                FieldEvidence(
                    field_name=field_name,
                    source_kind=SourceKind.DERIVED if derived else SourceKind.DOCUMENT,
                    source_document=None if derived else identity,
                    rule_id=(_ADMIN_DERIVED_RULES | _ADMIN_DOCUMENT_RULES)[field_name],
                    location=None if derived else location,
                    raw_evidence=_admin_raw_evidence(field_name, record, payload),
                ),
            )
        state = field_state_for_policy(
            field_policy_for_class(resolved_class, field_name),
            value_present=present,
            acquisition=acquisition,
        )
        field_states[field_name] = state
        fields.append(FieldResult(
            field_name=field_name,
            state=state,
            value=value if present else None,
            evidences=evidences,
        ))
    adapted = adapt_legacy_record({
        **record,
        "processo": identity.process_id,
        "process_id": identity.process_id,
        "document_id": identity.document_id,
        "candidate_id": identity.candidate_id,
        "source_url": identity.source_url,
        "found": record.get("found", collection.get("found")),
        "acquisition_state": acquisition.to_dict(),
        "acquisition_diagnostic_code": (
            record.get("acquisition_diagnostic_code")
            or collection.get("acquisition_diagnostic_code")
            or payload.get("acquisition_diagnostic_code")
        ),
        "acquisition_diagnostic_stage": (
            record.get("acquisition_diagnostic_stage")
            or collection.get("acquisition_diagnostic_stage")
            or payload.get("acquisition_diagnostic_stage")
        ),
    })
    adapted["fields"] = [field.to_dict() for field in fields]
    adapted["mentioned_references"] = mentioned_references
    profile = ADMINISTRATIVE_FIELD_PROFILES.get(resolved_class or "", {})
    adapted["administrative_field_profile"] = {
        field_name: policy.value for field_name, policy in profile.items()
    }
    adapted["quality_status_v2"] = quality_status(field_states, profile)
    adapted["document_family"] = "administrativo"
    adapted["requested_type"] = record.get("requested_type")
    adapted["resolved_document_type"] = record.get("resolved_document_type")
    adapted["legacy_publication_status"] = record.get("publication_status")
    adapted["legacy_json_name"] = str(source_path or record.get("json_path") or "") or None
    previous_semantic = SemanticState.from_dict(adapted["semantic_state"])
    has_verifiable_content = not document_extraction_issue(payload)
    resolved_function = (
        _clean_spaces(record.get("funcao_administrativa")) or None
        if has_verifiable_content
        else None
    )
    adapted["semantic_state"] = SemanticState(
        classification=(
            ClassificationState.CONFIRMED
            if resolved_class and has_verifiable_content
            else ClassificationState.CANDIDATE
            if resolved_class
            else ClassificationState.NOT_CLASSIFIED
        ),
        function=(DocumentFunctionState.RELATED if resolved_function else DocumentFunctionState.NOT_EVALUATED),
        affinity=previous_semantic.affinity,
        canonical=previous_semantic.canonical,
        publication=previous_semantic.publication,
        resolved_class=resolved_class,
        resolved_function=resolved_function,
    ).to_dict()
    decision = evaluate_document_gold(
        identity=identity,
        acquisition=acquisition,
        semantic=SemanticState.from_dict(adapted["semantic_state"]),
        has_verifiable_content=has_verifiable_content,
    )
    adapted["document_gold_decision"] = decision.to_dict()
    return adapted


def export_normalized_csv(output_dir: Path, records: List[Dict[str, Any]], logger: Any = None) -> Dict[str, Any]:
    csv_writer.ensure_output_dir(output_dir)
    normalized_rows: List[Dict[str, Any]] = []
    v2_inputs: List[tuple[Dict[str, Any], Dict[str, Any], Path]] = []
    for record in records:
        if record.get("publication_status") != PUBLICATION_STATUS_GOLD or not record.get("json_path"):
            continue
        json_path = resolve_artifact(str(record.get("json_path", "")), output_dir)
        payload = _read_json(json_path)
        if not payload:
            continue
        if issue := document_extraction_issue(payload):
            if logger is not None:
                logger.warning("Snapshot administrativo excluido da publicacao (%s): %s", issue, json_path.name)
            continue
        normalized = build_normalized_record(payload, json_path, fallback_record=record)
        normalized_rows.append(normalized)
        v2_inputs.append((normalized, payload, json_path))

    public_rows = [{column: row.get(column, "") for column in NORMALIZED_COLUMNS} for row in normalized_rows]
    admin_path = output_dir / "documento_administrativo_normalizado_latest.csv"
    csv_writer.write_csv(public_rows, admin_path, columns=NORMALIZED_COLUMNS)
    v2_path = None
    if get_settings().v2_dual_write:
        envelope = {
            "schema_version": V2_SCHEMA_VERSION,
            "legacy_artifact": admin_path.name,
            "records": [
                build_administrativo_v2_record(row, payload, source_path=json_path.relative_to(output_dir.resolve()).as_posix())
                for row, payload, json_path in v2_inputs
            ],
        }
        v2_path = write_v2_sidecar(
            v2_sidecar_path(admin_path), envelope, family="Administrativos"
        )

    memorando_rows = [
        {column: row.get(column, "") for column in NORMALIZED_COLUMNS}
        for row in normalized_rows
        if row.get("doc_class") == DOC_CLASS_MEMORANDO
    ]
    memorando_path = output_dir / "memorando_normalizado_latest.csv"
    csv_writer.write_csv(memorando_rows, memorando_path, columns=NORMALIZED_COLUMNS)

    if logger is not None:
        logger.info(
            "Relatorio Documento Administrativo normalizado gerado: registros=%d memorandos=%d latest=%s",
            len(public_rows),
            len(memorando_rows),
            admin_path,
        )
    return {
        "records": len(public_rows),
        "memorando_records": len(memorando_rows),
        "latest_path": admin_path,
        "memorando_path": memorando_path,
        "v2_path": v2_path,
    }
