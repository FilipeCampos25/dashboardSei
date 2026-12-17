from __future__ import annotations

import json
import re
from dataclasses import replace
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd

from app.services.artifact_references import artifact_reference, optional_artifact
from app.output import csv_writer
from app.services.act_normalizer import (
    PUBLICATION_STATUS_GOLD as ACT_PUBLICATION_STATUS_GOLD,
    VALIDATION_STATUS_VALID,
)
from app.services.pt_normalizer import PUBLICATION_STATUS_GOLD as PT_PUBLICATION_STATUS_GOLD, _load_preview_map
from app.services.dashboard_field_resolver import (
    COMPLEMENT,
    PREVIEW,
    PRIMARY,
    FieldCandidate,
    ResolutionPolicy,
    resolve_field,
)
from app.services.dashboard_provenance import DashboardProvenance, field_candidate
from app.services.temporal_date import adjudicate_signature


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


PROCESSO_RE = re.compile(r"^\d{5}\.\d{6}/\d{4}-\d{2}$")


def _normalize_processo(value: str) -> str:
    cleaned = _clean_spaces(value)
    if not cleaned:
        return ""
    compact = re.sub(r"\s+", "", cleaned)
    compact = compact.translate(
        str.maketrans(
            {
                "\u2010": "-",
                "\u2011": "-",
                "\u2012": "-",
                "\u2013": "-",
                "\u2014": "-",
                "\u2212": "-",
                "\ufe58": "-",
                "\ufe63": "-",
                "\uff0d": "-",
                "\u2044": "/",
                "\u2215": "/",
                "\uff0f": "/",
            }
        )
    )
    if PROCESSO_RE.fullmatch(compact):
        return compact
    digits = re.sub(r"\D", "", compact)
    if len(digits) == 17:
        return f"{digits[:5]}.{digits[5:11]}/{digits[11:15]}-{digits[15:]}"
    return compact


def _is_valid_processo(value: str) -> bool:
    return bool(PROCESSO_RE.fullmatch(_normalize_processo(value)))


def _read_csv_rows(path: Path, logger: Any = None) -> List[Dict[str, str]]:
    if not path.exists():
        return []
    try:
        df = pd.read_csv(path, dtype=str).fillna("")
    except Exception as exc:
        _log(logger, "warning", "Dashboard exporter: falha ao ler %s (%s).", path, exc)
        return []
    return [{key: _clean_spaces(str(value or "")) for key, value in row.items()} for row in df.to_dict(orient="records")]


def _preview_rows(output_dir: Path, logger: Any = None) -> List[Dict[str, str]]:
    rows = _read_csv_rows(output_dir / "parcerias_vigentes_latest.csv", logger=logger)
    unique: List[Dict[str, str]] = []
    seen = set()
    for row in rows:
        processo = _normalize_processo(row.get("processo", ""))
        if not processo or processo in seen:
            continue
        row = {**row, "processo": processo}
        seen.add(processo)
        unique.append(row)
    return unique


def _is_ted_gold(row: Dict[str, str]) -> bool:
    return (
        bool(_clean_spaces(row.get("json_path", "")))
        and row.get("publication_status", "") == ACT_PUBLICATION_STATUS_GOLD
        and row.get("validation_status", "") == VALIDATION_STATUS_VALID
    )


def _dashboard_base_rows(output_dir: Path, ted_rows: List[Dict[str, str]], logger: Any = None) -> List[Dict[str, str]]:
    rows = _preview_rows(output_dir, logger=logger)
    seen = {_normalize_processo(row.get("processo", "")) for row in rows if _normalize_processo(row.get("processo", ""))}
    for ted_row in ted_rows:
        if not _is_ted_gold(ted_row):
            continue
        processo = _normalize_processo(ted_row.get("processo", ""))
        if not processo or processo in seen:
            continue
        seen.add(processo)
        rows.append(
            {
                "interno_descricao": "TED",
                "seq": "",
                "processo": processo,
                "parceiro": "",
                "vigencia": "",
                "numero_act": "",
                "objeto": "",
            }
        )
    return rows


def _safe_int(value: str) -> int:
    try:
        return int(str(value or "").strip())
    except Exception:
        return 0


def _is_valid_numero_acordo(value: str) -> bool:
    cleaned = _clean_spaces(value)
    if not cleaned:
        return False
    normalized = re.sub(r"\s+", "", cleaned.lower())
    normalized = normalized.replace("º", "o").replace("°", "o")
    if re.fullmatch(r"x+[/.-]?(?:x+|\d*x+\d*)", normalized):
        return False
    if re.fullmatch(r"s[/.-]?n(?:o|umero)?", normalized):
        return False
    return not any(marker in normalized for marker in ("semnumero", "semnúmero", "xxxxx", "xx/20xx"))


def _confidence(source: str) -> str:
    return {
        "act_gold": "high",
        "pt_gold": "high",
        "pt_silver_structured": "medium",
        "preview_fallback": "low",
        "missing": "missing",
    }.get(source, "low")


def _value_source(value: str, source: str) -> Dict[str, str]:
    return {"value": _clean_spaces(value), "source": source, "confidence": _confidence(source)}


def _resolved_value(field_name: str, candidates: List[FieldCandidate], precedence: tuple[tuple[str, str], ...]) -> Dict[str, Any]:
    resolution = resolve_field(ResolutionPolicy(field_name, precedence), candidates)
    if resolution.winner is None:
        return {**_value_source("", "missing"), "conflicts": (), "rule_id": resolution.rule_id, "resolution": resolution}
    result: Dict[str, Any] = {
        **_value_source(str(resolution.value), resolution.winner.source),
        "conflicts": tuple(str(candidate.value) for candidate in resolution.conflicts),
        "rule_id": resolution.rule_id,
        "resolution": resolution,
    }
    return result


def _numero_comparison_key(value: str) -> str:
    normalized = re.sub(r"\s+", "", _clean_spaces(value).lower())
    match = re.fullmatch(r"0*(\d+)/(0*\d+)", normalized)
    if match:
        return f"{int(match.group(1))}/{int(match.group(2))}"
    return normalized


def _group_rows(rows: List[Dict[str, str]]) -> Dict[str, List[Dict[str, str]]]:
    grouped: Dict[str, List[Dict[str, str]]] = {}
    for row in rows:
        processo = _normalize_processo(row.get("processo", ""))
        if processo:
            grouped.setdefault(processo, []).append({**row, "processo": processo})
    return grouped


def _read_json_payload(path: Path, logger: Any = None) -> Dict[str, Any]:
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        return payload if isinstance(payload, dict) else {}
    except Exception as exc:
        _log(logger, "warning", "Dashboard exporter: falha ao ler JSON %s (%s).", path, exc)
        return {}


def _resolve_json_path(raw_path: str, output_dir: Path) -> Path | None:
    return optional_artifact(raw_path, output_dir)


def _ted_payload(row: Dict[str, str], output_dir: Path, logger: Any = None) -> tuple[Dict[str, Any], str]:
    normalized_payload = {
        "objeto": _clean_spaces(row.get("objeto", "")),
        "valor_global": _clean_spaces(row.get("valor_global", "")),
        "situacao": _clean_spaces(row.get("situacao", "")),
        "uf": _clean_spaces(row.get("uf", "")),
    }
    if any(normalized_payload.values()):
        return normalized_payload, "ted_gold"
    json_path = _resolve_json_path(row.get("json_path", ""), output_dir)
    if json_path is None:
        return {}, "missing"
    payload = _read_json_payload(json_path, logger=logger)
    snapshot = payload.get("snapshot", {})
    if not isinstance(snapshot, dict):
        return {}, "missing"
    api_payload = snapshot.get("api_payload", {})
    return (api_payload, "ted_api_payload") if isinstance(api_payload, dict) else ({}, "missing")


def _document_gold_index(path: Path, logger: Any = None) -> Dict[tuple[str, str], bool]:
    payload = _read_json_payload(path, logger=logger)
    records = payload.get("records", [])
    if not isinstance(records, list):
        return {}
    decisions: Dict[tuple[str, str], bool] = {}
    duplicates: set[tuple[str, str]] = set()
    for record in records:
        if not isinstance(record, dict):
            continue
        identity = record.get("identity", {})
        decision = record.get("document_gold_decision", {})
        semantic = decision.get("semantic_state", {}) if isinstance(decision, dict) else {}
        if not isinstance(identity, dict) or not isinstance(semantic, dict):
            continue
        process_id = _normalize_processo(str(identity.get("process_id", "") or ""))
        raw_legacy_json_name = _clean_spaces(str(record.get("legacy_json_name", "") or ""))
        if not process_id or not raw_legacy_json_name:
            continue
        legacy_json_name = artifact_reference(raw_legacy_json_name, path.parent.parent).relative_path
        key = (process_id, legacy_json_name.casefold())
        if key in decisions:
            duplicates.add(key)
            continue
        decisions[key] = semantic.get("publication") == "PUBLISHED"
    for key in duplicates:
        decisions[key] = False
    return decisions


def _has_document_gold(row: Dict[str, str], decisions: Dict[tuple[str, str], bool], output_dir: Path) -> bool:
    process_id = _normalize_processo(row.get("processo", ""))
    raw_json_path = _clean_spaces(row.get("json_path", ""))
    if not process_id or not raw_json_path:
        return False
    legacy_json_name = artifact_reference(raw_json_path, output_dir).relative_path
    return decisions.get((process_id, legacy_json_name.casefold()), False)


def _best_pt_row(rows: List[Dict[str, str]]) -> Dict[str, str]:
    return max(
        rows,
        key=lambda row: (
            row.get("publication_status", "") == PT_PUBLICATION_STATUS_GOLD,
            _safe_int(row.get("canonical_score", "")),
            _safe_int(row.get("captured_focus_fields", "")),
            len(row.get("objeto", "")),
        ),
    )


def _best_act_row(rows: List[Dict[str, str]]) -> Dict[str, str]:
    return max(
        rows,
        key=lambda row: (
            _is_act_gold(row),
            _safe_int(row.get("canonical_score", "")),
            len(row.get("objeto", "")),
        ),
    )


def _first_row(rows: List[Dict[str, str]]) -> Dict[str, str]:
    return rows[0] if rows else {}


def _best_ted_row(rows: List[Dict[str, str]]) -> Dict[str, str]:
    if not rows:
        return {}
    return max(
        rows,
        key=lambda row: (
            _is_ted_gold(row),
            row.get("validation_status", "") == VALIDATION_STATUS_VALID,
            bool(_clean_spaces(row.get("json_path", ""))),
        ),
    )


def _pt_quality(row: Dict[str, str]) -> str:
    if not row:
        return "not_found"
    if row.get("publication_status", "") == PT_PUBLICATION_STATUS_GOLD:
        return "gold"
    return "silver_only"


def _act_quality(row: Dict[str, str]) -> str:
    if not row:
        return "not_found"
    if not _is_act_gold(row):
        return "silver_only"
    missing = [
        field
        for field in (
            "numero_acordo",
            "data_inicio_vigencia",
            "data_fim_vigencia",
            "orgao_convenente",
            "objeto",
        )
        if not _clean_spaces(row.get(field, ""))
    ]
    return "gold_partial" if missing else "gold_complete"


def _act_missing_fields(row: Dict[str, str]) -> List[str]:
    if not row or not _is_act_gold(row):
        return []
    return [
        field
        for field in ("numero_acordo", "data_inicio_vigencia", "data_fim_vigencia", "orgao_convenente", "objeto")
        if not _clean_spaces(row.get(field, ""))
    ]


def _ted_quality(ted_row: Dict[str, str], status_rows: List[Dict[str, str]]) -> str:
    if ted_row and not _is_ted_gold(ted_row):
        return (
            _clean_spaces(ted_row.get("validation_status", ""))
            or _clean_spaces(ted_row.get("quality_status", ""))
            or "silver_only"
        )
    if ted_row.get("quality_status"):
        return _clean_spaces(ted_row.get("quality_status", ""))
    if ted_row.get("json_path", ""):
        return "gold"
    if status_rows:
        reason = _clean_spaces(status_rows[0].get("selection_reason", ""))
        return reason or "not_found"
    return "not_found"


def _summarize_act_rejections(rows: List[Dict[str, str]]) -> str:
    counts: Dict[str, int] = {}
    for row in rows:
        if row.get("publication_status", "") == ACT_PUBLICATION_STATUS_GOLD:
            continue
        label = (
            _clean_spaces(row.get("doc_class", ""))
            or _clean_spaces(row.get("selection_reason", ""))
            or "unknown"
        )
        reason = _clean_spaces(row.get("classification_reason", "")) or _clean_spaces(row.get("discard_reason", ""))
        key = f"{label}:{reason}" if reason else label
        counts[key] = counts.get(key, 0) + 1
    return " | ".join(f"{key}({count})" for key, count in sorted(counts.items()))


def _period_label_columns(row: Dict[str, str]) -> tuple[str, str]:
    return (
        "vigencia_inicio" if row.get("vigencia_inicio") else "data_inicio_vigencia",
        "vigencia_fim" if row.get("vigencia_fim") else "data_fim_vigencia",
    )


def _period_label(row: Dict[str, str]) -> str:
    start_column, end_column = _period_label_columns(row)
    start = _clean_spaces(row.get(start_column, ""))
    end = _clean_spaces(row.get(end_column, ""))
    if start or end:
        return f"{start}..{end}"
    return ""


def _is_act_gold(row: Dict[str, str]) -> bool:
    if row.get("publication_status", "") != ACT_PUBLICATION_STATUS_GOLD:
        return False
    validation_status = _clean_spaces(row.get("validation_status", ""))
    if validation_status and validation_status != VALIDATION_STATUS_VALID:
        return False
    affinity_eligible = _clean_spaces(row.get("affinity_canonical_eligible", "")).casefold()
    if affinity_eligible and affinity_eligible not in {"true", "1", "yes"}:
        return False
    affinity_markers = {
        _clean_spaces(row.get("affinity_state", "")).casefold(),
        _clean_spaces(row.get("affinity_status", "")).casefold(),
        _clean_spaces(row.get("process_alignment_status", "")).casefold(),
    }
    rejected_markers = {
        "ambiguous",
        "mismatched",
        "probable_external_document",
        "external_reference",
        "material_mismatch",
    }
    return not bool(affinity_markers & rejected_markers)


def _pt_field_source(row: Dict[str, str], field_name: str, pt_gold: bool) -> str:
    material_source = _clean_spaces(row.get(f"field_source_{field_name}", "")).casefold()
    if material_source == "preview":
        return "preview_fallback"
    return "pt_gold" if pt_gold else "pt_silver_structured"


def _best_numero(preview: Dict[str, str], act_row: Dict[str, str], act_gold: bool) -> Dict[str, Any]:
    act_numero = _clean_spaces(act_row.get("numero_acordo", "")) if act_gold else ""
    preview_numero = _clean_spaces(preview.get("numero_act", ""))
    candidates = []
    if _is_valid_numero_acordo(act_numero):
        candidates.append(field_candidate("numero_acordo", act_numero, "act_gold", "act.instrument", PRIMARY, act_row, "numero_acordo"))
    if _is_valid_numero_acordo(preview_numero):
        candidates.append(field_candidate("numero_acordo", preview_numero, "preview_fallback", "preview", PREVIEW, preview, "numero_act"))
    resolution = resolve_field(
        ResolutionPolicy("numero_acordo", (("act.instrument", PRIMARY), ("preview", PREVIEW)), _numero_comparison_key),
        candidates,
    )
    if resolution.winner is None:
        return {**_value_source("", "missing"), "resolution": resolution}
    result: Dict[str, Any] = {**_value_source(str(resolution.value), resolution.winner.source), "resolution": resolution}
    if resolution.conflicts:
        result["warning"] = f"numero_acordo_conflict: {resolution.winner.source}={resolution.value}; " + "; ".join(
            f"{candidate.source}={candidate.value}" for candidate in resolution.conflicts
        )
    return result


def _ted_document_number(ted_row: Dict[str, str]) -> str:
    numero = _clean_spaces(ted_row.get("numero_ted", ""))
    ano = _clean_spaces(ted_row.get("ano_ted", ""))
    if numero and ano:
        return f"{numero}/{ano}"
    return numero or ano


def _best_partner(
    preview: Dict[str, str],
    pt_row: Dict[str, str],
    act_row: Dict[str, str],
    *,
    act_gold: bool,
    pt_gold: bool,
) -> Dict[str, Any]:
    act_partner = _clean_spaces(act_row.get("orgao_convenente", "")) if act_gold else ""
    pt_partner = _clean_spaces(pt_row.get("parceiro", ""))
    preview_partner = _clean_spaces(preview.get("parceiro", ""))
    return _resolved_value("parceiro", [
        field_candidate("parceiro", act_partner, "act_gold", "act.instrument", PRIMARY, act_row, "orgao_convenente"),
        field_candidate("parceiro", pt_partner, _pt_field_source(pt_row, "parceiro", pt_gold), "pt.work_plan", COMPLEMENT, pt_row, "parceiro"),
        field_candidate("parceiro", preview_partner, "preview_fallback", "preview", PREVIEW, preview, "parceiro"),
    ], (("act.instrument", PRIMARY), ("pt.work_plan", COMPLEMENT), ("preview", PREVIEW)))


def _best_object(
    preview: Dict[str, str],
    pt_row: Dict[str, str],
    act_row: Dict[str, str],
    *,
    act_gold: bool,
    pt_gold: bool,
) -> Dict[str, Any]:
    act_objeto = _clean_spaces(act_row.get("objeto", "")) if act_gold else ""
    pt_objeto = _clean_spaces(pt_row.get("objeto", ""))
    preview_objeto = _clean_spaces(preview.get("objeto", ""))
    return _resolved_value("objeto", [
        field_candidate("objeto", act_objeto, "act_gold", "act.instrument", PRIMARY, act_row, "objeto"),
        field_candidate("objeto", pt_objeto, _pt_field_source(pt_row, "objeto", pt_gold), "pt.work_plan", COMPLEMENT, pt_row, "objeto"),
        field_candidate("objeto", preview_objeto, "preview_fallback", "preview", PREVIEW, preview, "objeto"),
    ], (("act.instrument", PRIMARY), ("pt.work_plan", COMPLEMENT), ("preview", PREVIEW)))


def _best_vigencia(preview: Dict[str, str], pt_row: Dict[str, str], act_row: Dict[str, str], *, act_gold: bool, pt_gold: bool,
                   provenance: DashboardProvenance | None = None) -> Dict[str, Any]:
    act_start = _clean_spaces(act_row.get("data_inicio_vigencia", "")) if act_gold else ""
    act_end = _clean_spaces(act_row.get("data_fim_vigencia", "")) if act_gold else ""
    pt_start = _clean_spaces(pt_row.get("vigencia_inicio", ""))
    pt_end = _clean_spaces(pt_row.get("vigencia_fim", ""))
    preview_raw = _clean_spaces(preview.get("vigencia", ""))
    act_source = "act_gold" if act_gold else (
        "act_silver" if act_row.get("publication_status") == "retained_silver" else "act_normalized"
    )
    act_components = {"raw": _period_label_columns(act_row)}
    if act_gold:
        act_components.update(inicio=("data_inicio_vigencia",), fim=("data_fim_vigencia",))
    act_period = field_candidate(
        "vigencia", (act_start, act_end, _period_label(act_row)), act_source, "act.instrument", PRIMARY,
        act_row, components=act_components, transformations={"raw": "dashboard.period_label"},
    )
    if act_gold and not any(act_period.value) and provenance is not None:
        act_period = provenance.act_publication_period(act_row) or act_period
    candidates = [
        act_period,
        field_candidate(
            "vigencia", (pt_start, pt_end, _period_label(pt_row)), _pt_field_source(pt_row, "vigencia", pt_gold),
            "pt.work_plan", COMPLEMENT, pt_row,
            components={"raw": _period_label_columns(pt_row), "inicio": ("vigencia_inicio",), "fim": ("vigencia_fim",)},
            transformations={"raw": "dashboard.period_label"},
        ),
        field_candidate("vigencia", ("", "", preview_raw), "preview_fallback", "preview", PREVIEW, preview,
                        components={"raw": ("vigencia",)}),
    ]
    candidates = [candidate for candidate in candidates if any(candidate.value)]
    resolution = resolve_field(
        ResolutionPolicy("vigencia", (("act.instrument", PRIMARY), ("pt.work_plan", COMPLEMENT), ("preview", PREVIEW))),
        candidates,
    )
    if resolution.winner is None:
        return {"inicio": "", "fim": "", "raw": "", "source": "missing", "confidence": "missing", "conflicts": (), "resolution": resolution}
    inicio, fim, raw = resolution.value
    return {
        "inicio": inicio,
        "fim": fim,
        "raw": raw,
        "source": resolution.winner.source,
        "confidence": _confidence(resolution.winner.source),
        "conflicts": tuple(candidate.value for candidate in resolution.conflicts),
        "rule_id": resolution.rule_id,
        "resolution": resolution,
    }


def _signature_candidate(data: str, datas: str, source: str, function: str, relation: str,
                         row: Dict[str, str]) -> FieldCandidate:
    transformations = {}
    components = {}
    signature = data
    if data:
        components["data"] = ("data_assinatura",)
    elif datas:
        dates = list(dict.fromkeys(value.strip() for value in datas.split("|") if value.strip()))
        signature = adjudicate_signature(dates)
        if signature:
            components["data"] = ("datas_assinatura",)
            transformations["data"] = "dashboard.signature.single_from_list"
    if not datas and data:
        transformations["datas"] = "dashboard.signature.list_from_single"
    components["datas"] = ("datas_assinatura" if datas else "data_assinatura",)
    return field_candidate(
        "data_assinatura", (signature, datas or data), source, function, relation, row,
        components=components, transformations=transformations,
    )


def _best_data_assinatura(
    pt_row: Dict[str, str],
    act_row: Dict[str, str],
    memorando_row: Dict[str, str],
    *,
    act_gold: bool,
    pt_gold: bool,
    memorando_gold: bool,
) -> Dict[str, Any]:
    act_data = _clean_spaces(act_row.get("data_assinatura", "")) if act_gold else ""
    act_datas = _clean_spaces(act_row.get("datas_assinatura", "")) if act_gold else ""
    pt_data = _clean_spaces(pt_row.get("data_assinatura", ""))
    pt_datas = _clean_spaces(pt_row.get("datas_assinatura", ""))
    memorando_data = _clean_spaces(memorando_row.get("data_assinatura", "")) if memorando_gold else ""
    memorando_datas = _clean_spaces(memorando_row.get("datas_assinatura", "")) if memorando_gold else ""
    candidates = [
        _signature_candidate(act_data, act_datas, "act_gold", "act.instrument", PRIMARY, act_row),
        _signature_candidate(pt_data, pt_datas, "pt_gold" if pt_gold else "pt_silver_structured", "pt.work_plan", COMPLEMENT, pt_row),
        _signature_candidate(memorando_data, memorando_datas, "memorando_gold", "admin.memorandum", COMPLEMENT, memorando_row),
    ]
    candidates = [candidate for candidate in candidates if any(candidate.value)]
    resolution = resolve_field(
        ResolutionPolicy(
            "data_assinatura",
            (("act.instrument", PRIMARY), ("pt.work_plan", COMPLEMENT), ("admin.memorandum", COMPLEMENT)),
        ),
        candidates,
    )
    if resolution.winner is None:
        return {"data": "", "datas": "", "source": "missing", "confidence": "missing", "conflicts": (), "resolution": resolution}
    data, datas = resolution.value
    # An abstention on the singular does not contradict the same set of observations.
    resolution = replace(resolution, conflicts=tuple(
        candidate for candidate in resolution.conflicts if candidate.value[1] != datas or (data and candidate.value[0])
    ))
    confidence = "medium" if resolution.winner.source == "memorando_gold" else _confidence(resolution.winner.source)
    return {
        "data": data,
        "datas": datas,
        "source": resolution.winner.source,
        "confidence": confidence,
        "conflicts": tuple(candidate.value for candidate in resolution.conflicts),
        "rule_id": resolution.rule_id,
        "resolution": resolution,
    }


def _has_process_mismatch(act_row: Dict[str, str]) -> bool:
    warning = _clean_spaces(act_row.get("validation_warning", ""))
    return "processo_divergente_documento=" in warning or "processo_referencia_externa_documento=" in warning


def _overall_quality_status(
    *,
    pt_quality: str,
    act_quality: str,
    memorando_document_gold: bool,
    ted_document_gold: bool,
    has_process_mismatch: bool,
    has_field_conflict: bool = False,
) -> str:
    if act_quality == "gold_complete" and not has_process_mismatch and not has_field_conflict:
        return "high"
    if not has_field_conflict and (
        act_quality.startswith("gold") or pt_quality == "gold" or memorando_document_gold or ted_document_gold
    ):
        return "medium"
    return "low"


def _primary_document(
    *,
    ted_gold: bool,
    ted_row: Dict[str, str],
    act_gold: bool,
    act_row: Dict[str, str],
    pt_gold: bool,
) -> tuple[str, str]:
    if ted_gold:
        return "TED", _ted_document_number(ted_row)
    if act_gold:
        return "ACT", _clean_spaces(act_row.get("numero_acordo", ""))
    if pt_gold:
        return "Plano de Trabalho", ""
    return "Parceria", ""


def _field_audit(value: Dict[str, Any], provenance: DashboardProvenance) -> str:
    return json.dumps(
        {
            "source": value.get("source", "missing"),
            "rule_id": value.get("rule_id", ""),
            "conflicts": list(value.get("conflicts", ())),
            "confidence": value.get("confidence", "missing"),
            "consolidation_rule": value["resolution"].rule_id,
            **provenance.resolution(value["resolution"]),
        },
        ensure_ascii=False,
        sort_keys=True,
    )


def _act_alias(field: str, act_column: str, preview_column: str, act_row: Dict[str, str],
               preview: Dict[str, str], act_gold: bool) -> FieldCandidate:
    act_value = _clean_spaces(act_row.get(act_column, "")) if act_gold else ""
    if act_value:
        return field_candidate(field, act_value, "act_gold", "act.instrument", PRIMARY, act_row, act_column)
    value = _clean_spaces(preview.get(preview_column, ""))
    return field_candidate(field, value, "preview_fallback" if value else "missing", "preview", PREVIEW, preview, preview_column)


def export_dashboard_ready_csv(output_dir: Path, logger: Any = None) -> Dict[str, Any]:
    csv_writer.ensure_output_dir(output_dir)
    ted_rows = _read_csv_rows(output_dir / "ted_normalizado_latest.csv", logger=logger)
    preview_rows = _dashboard_base_rows(output_dir, ted_rows, logger=logger)
    if not preview_rows:
        _log(logger, "info", "Dashboard exporter: nenhum preview encontrado em %s.", output_dir)
        return {"records": 0, "csv_path": None}

    pt_grouped = _group_rows(_read_csv_rows(output_dir / "pt_auditoria_latest.csv", logger=logger))
    act_grouped = _group_rows(_read_csv_rows(output_dir / "act_classificacao_latest.csv", logger=logger))
    act_status_grouped = _group_rows(_read_csv_rows(output_dir / "act_status_execucao_latest.csv", logger=logger))
    memorando_grouped = _group_rows(_read_csv_rows(output_dir / "memorando_normalizado_latest.csv", logger=logger))
    ted_grouped = _group_rows(ted_rows)
    ted_status_grouped = _group_rows(_read_csv_rows(output_dir / "ted_status_execucao_latest.csv", logger=logger))
    memorando_document_gold = _document_gold_index(
        output_dir / "v2" / "documento_administrativo_normalizado.v2.json",
        logger=logger,
    )
    ted_document_gold = _document_gold_index(output_dir / "v2" / "ted_normalizado.v2.json", logger=logger)
    provenance = DashboardProvenance(
        output_dir, lambda path: _read_json_payload(path, logger=logger), _normalize_processo,
        _load_preview_map(output_dir, logger=logger),
    )

    rows: List[Dict[str, Any]] = []
    divergence_rows: List[Dict[str, Any]] = []
    for preview in preview_rows:
        processo = _normalize_processo(preview.get("processo", ""))
        source_universe = "parcerias_vigentes" if _clean_spaces(preview.get("interno_descricao", "")) != "TED" else "ted_normalizado"
        pt_row = _best_pt_row(pt_grouped.get(processo, [])) if pt_grouped.get(processo) else {}
        act_row = _best_act_row(act_grouped.get(processo, [])) if act_grouped.get(processo) else {}
        act_attempt_rows = act_status_grouped.get(processo, [])
        memorando_row = _first_row(memorando_grouped.get(processo, []))
        ted_row = _best_ted_row(ted_grouped.get(processo, []))
        ted_status_rows = ted_status_grouped.get(processo, [])
        ted_gold = _is_ted_gold(ted_row)
        ted_api_payload, ted_payload_source = _ted_payload(ted_row, output_dir, logger=logger) if ted_gold else ({}, "missing")

        pt_quality = _pt_quality(pt_row)
        act_quality = _act_quality(act_row)
        ted_quality = _ted_quality(ted_row, ted_status_rows)
        pt_gold = pt_row.get("publication_status", "") == PT_PUBLICATION_STATUS_GOLD
        act_gold = _is_act_gold(act_row)
        memorando_gold = bool(memorando_row.get("json_path", ""))
        has_process_mismatch = _has_process_mismatch(act_row)
        act_missing = _act_missing_fields(act_row)
        act_rejection_summary = _summarize_act_rejections(act_attempt_rows)

        preview_partner = _clean_spaces(preview.get("parceiro", ""))
        preview_objeto = _clean_spaces(preview.get("objeto", ""))
        act_partner = _act_alias("act_orgao_convenente", "orgao_convenente", "parceiro", act_row, preview, act_gold)
        act_object = _act_alias("act_objeto", "objeto", "objeto", act_row, preview, act_gold)

        best_numero = _best_numero(preview, act_row, act_gold)
        act_numero = _clean_spaces(act_row.get("numero_acordo", "")) if act_gold else ""
        ted_numero = _clean_spaces(ted_row.get("numero_ted", "")) if ted_gold else ""
        ted_ano = _clean_spaces(ted_row.get("ano_ted", "")) if ted_gold else ""
        documento_principal_tipo, documento_principal_numero = _primary_document(
            ted_gold=ted_gold,
            ted_row=ted_row,
            act_gold=act_gold,
            act_row=act_row,
            pt_gold=pt_gold,
        )
        best_parceiro = _best_partner(preview, pt_row, act_row, act_gold=act_gold, pt_gold=pt_gold)
        best_vigencia = _best_vigencia(preview, pt_row, act_row, act_gold=act_gold, pt_gold=pt_gold, provenance=provenance)
        best_data_assinatura = _best_data_assinatura(
            pt_row,
            act_row,
            memorando_row,
            act_gold=act_gold,
            pt_gold=pt_gold,
            memorando_gold=memorando_gold,
        )
        best_objeto = _best_object(preview, pt_row, act_row, act_gold=act_gold, pt_gold=pt_gold)
        has_field_conflict = any(
            resolution.get("conflicts")
            for resolution in (best_parceiro, best_objeto, best_vigencia, best_data_assinatura)
        ) or bool(best_numero.get("warning"))

        notes: List[str] = []
        issues: List[str] = []
        if best_numero.get("warning"):
            issues.append(best_numero["warning"])
        for field_name, resolution in (
            ("parceiro", best_parceiro),
            ("objeto", best_objeto),
            ("vigencia", best_vigencia),
            ("data_assinatura", best_data_assinatura),
        ):
            if resolution.get("conflicts"):
                issues.append(f"{field_name}_conflict")
        if act_quality != "gold_complete":
            notes.append(f"act={act_quality}")
        if pt_quality != "gold":
            notes.append(f"pt={pt_quality}")
        if ted_quality != "gold":
            notes.append(f"ted={ted_quality}")
        if has_process_mismatch:
            notes.append(_clean_spaces(act_row.get("validation_warning", "")))
        if act_gold and act_quality == "gold_partial":
            if act_missing:
                notes.append(f"act_missing={','.join(act_missing)}")
        if act_object.source == "preview_fallback":
            notes.append("act_objeto=preview_fallback")
        if act_partner.source == "preview_fallback":
            notes.append("act_parceiro=preview_fallback")
        if pt_quality == "silver_only" and _period_label(pt_row):
            notes.append(f"pt_silver_vigencia={_period_label(pt_row)}")
        if ted_gold:
            notes.append("ted=gold")
        if _clean_spaces(act_row.get("validation_warning", "")):
            for warning in act_row.get("validation_warning", "").split(";"):
                warning = _clean_spaces(warning)
                if warning and warning not in issues:
                    issues.append(warning)
        if act_gold and not _is_valid_numero_acordo(act_row.get("numero_acordo", "")) and act_row.get("numero_acordo", ""):
            issues.append("numero_placeholder")
        if best_numero["source"] == "missing" and not documento_principal_numero:
            issues.append("numero_missing")
        if best_vigencia["source"] == "preview_fallback" and not (best_vigencia["inicio"] and best_vigencia["fim"]):
            issues.append("vigencia_sem_data_base")
        if best_parceiro["source"] == "preview_fallback":
            issues.append("parceiro_preview_fallback")
        if best_objeto["source"] == "preview_fallback":
            issues.append("objeto_preview_fallback")
        if act_quality == "silver_only":
            issues.append("act_silver_only")
        if not _is_valid_processo(processo):
            issues.append("processo_invalido")
        if ted_row and not ted_gold:
            issues.append(f"ted_ignored={ted_quality}")

        dashboard_row = (
            {
                "processo": processo,
                "source_universe": source_universe,
                "act_numero": act_numero,
                "ted_numero": ted_numero,
                "ted_ano": ted_ano,
                "documento_principal_tipo": documento_principal_tipo,
                "documento_principal_numero": documento_principal_numero,
                "preview_parceiro": preview_partner,
                "preview_numero_act": _clean_spaces(preview.get("numero_act", "")),
                "preview_objeto": preview_objeto,
                "preview_vigencia": _clean_spaces(preview.get("vigencia", "")),
                "pt_gold": pt_gold,
                "pt_json_path": pt_row.get("json_path", "") if pt_gold else "",
                "pt_data_assinatura": pt_row.get("data_assinatura", "") if pt_row else "",
                "pt_vigencia_inicio": pt_row.get("vigencia_inicio", "") if pt_gold else "",
                "pt_vigencia_fim": pt_row.get("vigencia_fim", "") if pt_gold else "",
                "pt_quality": pt_quality,
                "act_gold": act_gold,
                "act_json_path": act_row.get("json_path", "") if act_gold else "",
                "act_numero_acordo": act_numero,
                "act_data_assinatura": act_row.get("data_assinatura", "") if act_gold else "",
                "act_data_inicio_vigencia": act_row.get("data_inicio_vigencia", "") if act_gold else "",
                "act_data_fim_vigencia": act_row.get("data_fim_vigencia", "") if act_gold else "",
                "act_orgao_convenente": act_partner.value,
                "act_objeto": act_object.value,
                "act_quality": act_quality,
                "has_process_mismatch": has_process_mismatch,
                "source_act_objeto": act_object.source,
                "source_act_parceiro": act_partner.source,
                "memorando_gold": memorando_gold,
                "memorando_json_path": memorando_row.get("json_path", "") if memorando_gold else "",
                "memorando_data_assinatura": memorando_row.get("data_assinatura", "") if memorando_gold else "",
                "ted_quality": ted_quality,
                "ted_gold": ted_gold,
                "ted_json_path": ted_row.get("json_path", "") if ted_gold else "",
                "ted_objeto": _clean_spaces(str(ted_api_payload.get("objeto", "") or "")) if ted_gold else "",
                "ted_valor_global": _clean_spaces(str(ted_api_payload.get("valor_global", "") or "")) if ted_gold else "",
                "ted_situacao": _clean_spaces(str(ted_api_payload.get("situacao", "") or "")) if ted_gold else "",
                "ted_uf": _clean_spaces(str(ted_api_payload.get("uf", "") or "")) if ted_gold else "",
                "quality_status": _overall_quality_status(
                    pt_quality=pt_quality,
                    act_quality=act_quality,
                    memorando_document_gold=_has_document_gold(memorando_row, memorando_document_gold, output_dir),
                    ted_document_gold=_has_document_gold(ted_row, ted_document_gold, output_dir),
                    has_process_mismatch=has_process_mismatch,
                    has_field_conflict=has_field_conflict,
                ),
                "quality_notes": "; ".join(note for note in notes if note),
                "act_attempts_count": len(act_attempt_rows),
                "act_rejection_summary": act_rejection_summary,
                "best_numero_acordo": best_numero["value"],
                "best_numero_acordo_source": best_numero["source"],
                "best_numero_acordo_confidence": best_numero["confidence"],
                "best_parceiro": best_parceiro["value"],
                "best_parceiro_source": best_parceiro["source"],
                "best_parceiro_confidence": best_parceiro["confidence"],
                "best_vigencia_inicio": best_vigencia["inicio"],
                "best_vigencia_fim": best_vigencia["fim"],
                "best_vigencia_raw": best_vigencia["raw"],
                "best_vigencia_source": best_vigencia["source"],
                "best_vigencia_confidence": best_vigencia["confidence"],
                "best_data_assinatura": best_data_assinatura["data"],
                "best_datas_assinatura": best_data_assinatura["datas"],
                "best_data_assinatura_source": best_data_assinatura["source"],
                "best_data_assinatura_confidence": best_data_assinatura["confidence"],
                "best_objeto": best_objeto["value"],
                "best_objeto_source": best_objeto["source"],
                "best_objeto_confidence": best_objeto["confidence"],
                "normalization_issues": "; ".join(dict.fromkeys(issue for issue in issues if issue)),
                "v2_numero_resolution": _field_audit(best_numero, provenance),
                "v2_parceiro_resolution": _field_audit(best_parceiro, provenance),
                "v2_objeto_resolution": _field_audit(best_objeto, provenance),
                "v2_vigencia_resolution": _field_audit(best_vigencia, provenance),
                "v2_data_assinatura_resolution": _field_audit(best_data_assinatura, provenance),
            }
        )
        projection = {candidate.field_name: provenance.projection(candidate) for candidate in (act_partner, act_object)}
        ted_payload_row = ted_row if ted_payload_source != "ted_api_payload" else {**ted_row, **{
            name: ted_api_payload.get(name) for name in ("objeto", "valor_global", "situacao", "uf")
        }}
        for row, source, function, relation, columns in (
            (act_row, "act_gold", "act.instrument", PRIMARY, {
                "act_numero": "numero_acordo", "act_data_assinatura": "data_assinatura",
                "act_data_inicio_vigencia": "data_inicio_vigencia", "act_data_fim_vigencia": "data_fim_vigencia",
            }),
            (pt_row, "pt_gold" if pt_gold else "pt_silver_structured", "pt.work_plan", COMPLEMENT, {
                "pt_data_assinatura": "data_assinatura", "pt_vigencia_inicio": "vigencia_inicio", "pt_vigencia_fim": "vigencia_fim",
            }),
            (memorando_row, "memorando_gold", "admin.memorandum", COMPLEMENT, {"memorando_data_assinatura": "data_assinatura"}),
            (ted_row, "ted_gold", "ted.instrument", PRIMARY, {"ted_numero": "numero_ted", "ted_ano": "ano_ted"}),
            (ted_payload_row, ted_payload_source, "ted.instrument", PRIMARY, {
                "ted_objeto": "objeto", "ted_valor_global": "valor_global", "ted_situacao": "situacao", "ted_uf": "uf",
            }),
        ):
            for field, column in columns.items():
                value = dashboard_row[field]
                projection[field] = provenance.projection(field_candidate(
                    field, value, source, function, relation, row, column,
                ))
        dashboard_row["v2_projected_fields"] = json.dumps(projection, ensure_ascii=False, sort_keys=True)
        primary_row, primary_source, primary_function = {
            "TED": (ted_row, "ted_gold", "ted.instrument"),
            "ACT": (act_row, "act_gold", "act.instrument"),
            "Plano de Trabalho": (pt_row, "pt_gold", "pt.work_plan"),
            "Parceria": ({}, "missing", ""),
        }[documento_principal_tipo]
        primary = {
            "type": documento_principal_tipo, "number": documento_principal_numero,
            "source_path": primary_row.get("json_path", ""),
            "rule_id": "dashboard.primary_document.v1",
            "source_record": provenance.candidate(field_candidate(
                "documento_principal_tipo", documento_principal_tipo, primary_source, primary_function, PRIMARY, primary_row,
            ))["source_record"] if primary_row else None,
        }
        dashboard_row["v2_primary_document_identity"] = json.dumps(primary, ensure_ascii=False, sort_keys=True)
        rows.append(dashboard_row)
        divergence_rows.append(
            {
                "processo": processo,
                "source_universe": source_universe,
                "act_numero": dashboard_row["act_numero"],
                "ted_numero": dashboard_row["ted_numero"],
                "ted_ano": dashboard_row["ted_ano"],
                "documento_principal_tipo": dashboard_row["documento_principal_tipo"],
                "documento_principal_numero": dashboard_row["documento_principal_numero"],
                "dashboard_join_key": processo,
                "process_key_valid": _is_valid_processo(processo),
                "quality_status": dashboard_row["quality_status"],
                "pt_quality": pt_quality,
                "act_quality": act_quality,
                "ted_quality": ted_quality,
                "ted_gold": ted_gold,
                "ted_json_path": ted_row.get("json_path", "") if ted_gold else "",
                "act_chosen_documento": act_row.get("candidate_json_path", "") or act_row.get("json_path", ""),
                "act_attempts_count": len(act_attempt_rows),
                "act_rejection_summary": act_rejection_summary,
                "act_missing_fields": ",".join(act_missing),
                "preview_numero_act": _clean_spaces(preview.get("numero_act", "")),
                "act_numero_acordo": act_row.get("numero_acordo", "") if act_gold else "",
                "preview_vigencia": _clean_spaces(preview.get("vigencia", "")),
                "pt_vigencia": _period_label(pt_row),
                "act_vigencia": _period_label(act_row),
                "preview_parceiro": preview_partner,
                "act_orgao_convenente": act_row.get("orgao_convenente", "") if act_gold else "",
                "best_numero_acordo": dashboard_row["best_numero_acordo"],
                "best_numero_acordo_source": dashboard_row["best_numero_acordo_source"],
                "best_parceiro": dashboard_row["best_parceiro"],
                "best_parceiro_source": dashboard_row["best_parceiro_source"],
                "best_vigencia": _period_label({"vigencia_inicio": dashboard_row["best_vigencia_inicio"], "vigencia_fim": dashboard_row["best_vigencia_fim"]})
                or dashboard_row["best_vigencia_raw"],
                "best_vigencia_source": dashboard_row["best_vigencia_source"],
                "normalization_issues": dashboard_row["normalization_issues"],
                "quality_notes": dashboard_row["quality_notes"],
            }
        )

    columns = [
        "processo",
        "source_universe",
        "act_numero",
        "ted_numero",
        "ted_ano",
        "documento_principal_tipo",
        "documento_principal_numero",
        "preview_parceiro",
        "preview_numero_act",
        "preview_objeto",
        "preview_vigencia",
        "pt_gold",
        "pt_json_path",
        "pt_data_assinatura",
        "pt_vigencia_inicio",
        "pt_vigencia_fim",
        "pt_quality",
        "act_gold",
        "act_json_path",
        "act_numero_acordo",
        "act_data_assinatura",
        "act_data_inicio_vigencia",
        "act_data_fim_vigencia",
        "act_orgao_convenente",
        "act_objeto",
        "act_quality",
        "has_process_mismatch",
        "source_act_objeto",
        "source_act_parceiro",
        "memorando_gold",
        "memorando_json_path",
        "memorando_data_assinatura",
        "ted_quality",
        "ted_gold",
        "ted_json_path",
        "ted_objeto",
        "ted_valor_global",
        "ted_situacao",
        "ted_uf",
        "quality_status",
        "quality_notes",
        "act_attempts_count",
        "act_rejection_summary",
        "best_numero_acordo",
        "best_numero_acordo_source",
        "best_numero_acordo_confidence",
        "best_parceiro",
        "best_parceiro_source",
        "best_parceiro_confidence",
        "best_vigencia_inicio",
        "best_vigencia_fim",
        "best_vigencia_raw",
        "best_vigencia_source",
        "best_vigencia_confidence",
        "best_data_assinatura",
        "best_datas_assinatura",
        "best_data_assinatura_source",
        "best_data_assinatura_confidence",
        "best_objeto",
        "best_objeto_source",
        "best_objeto_confidence",
        "normalization_issues",
    ]
    csv_path = output_dir / "dashboard_ready_latest.csv"
    csv_writer.write_csv(rows, csv_path, columns=columns)
    v2_columns = columns + [
        "v2_primary_document_identity",
        "v2_numero_resolution",
        "v2_parceiro_resolution",
        "v2_objeto_resolution",
        "v2_vigencia_resolution",
        "v2_data_assinatura_resolution",
        "v2_projected_fields",
    ]
    v2_path = output_dir / "dashboard_ready_v2_latest.csv"
    csv_writer.write_csv(rows, v2_path, columns=v2_columns)
    divergence_columns = [
        "processo",
        "source_universe",
        "act_numero",
        "ted_numero",
        "ted_ano",
        "documento_principal_tipo",
        "documento_principal_numero",
        "dashboard_join_key",
        "process_key_valid",
        "quality_status",
        "pt_quality",
        "act_quality",
        "ted_quality",
        "ted_gold",
        "ted_json_path",
        "act_chosen_documento",
        "act_attempts_count",
        "act_rejection_summary",
        "act_missing_fields",
        "preview_numero_act",
        "act_numero_acordo",
        "preview_vigencia",
        "pt_vigencia",
        "act_vigencia",
        "preview_parceiro",
        "act_orgao_convenente",
        "best_numero_acordo",
        "best_numero_acordo_source",
        "best_parceiro",
        "best_parceiro_source",
        "best_vigencia",
        "best_vigencia_source",
        "normalization_issues",
        "quality_notes",
    ]
    divergence_path = output_dir / "divergence_matrix_latest.csv"
    csv_writer.write_csv(divergence_rows, divergence_path, columns=divergence_columns)
    review_queue_path = None
    try:
        from app.services.normalization_review import export_review_queue

        review_result = export_review_queue(output_dir, logger=logger)
        review_queue_path = review_result.get("latest_path")
    except Exception as exc:
        _log(logger, "warning", "Dashboard exporter: falha ao gerar normalization_review_queue_latest.csv (%s).", exc)
    _log(logger, "info", "Dashboard exporter: arquivo gerado com %d linha(s) em %s.", len(rows), csv_path)
    return {
        "records": len(rows),
        "csv_path": csv_path,
        "latest_path": csv_path,
        "v2_path": v2_path,
        "divergence_path": divergence_path,
        "review_queue_path": review_queue_path,
    }
