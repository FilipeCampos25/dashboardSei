from __future__ import annotations

import re
import unicodedata
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qs, urlparse

from app.documents.common import maybe_fix_mojibake
from app.services.semantic_states import AffinityState

AFFINITY_RULE_VERSION = "act-process-affinity-v3"
_ACQUISITION_AFFINITY_VERSION = "act-process-affinity-v2"
PROCESS_PATTERN = re.compile(r"(?<!\d)(\d{5}\.\d{6}/\d{4}-\d{2})(?!\d)")
_PROCESS_LABEL = r"processo(?:\s+(?:inpe|sei|mcti|md))?(?:\s+(?:n[.o°]*|numero))?\s*[-:]?\s*$"


def _spaces(value: Any) -> str:
    return " ".join(str(value or "").replace("\r", "\n").split()).strip()


def _norm(value: Any) -> str:
    text = _spaces(value).lower()
    # The snapshots include both valid UTF-8 and common UTF-8-as-latin1 text.
    for _ in range(2):
        if any(marker in text for marker in ("ã", "â", "�")):
            try:
                repaired = text.encode("latin1").decode("utf-8")
            except (UnicodeEncodeError, UnicodeDecodeError):
                break
            if repaired == text:
                break
            text = repaired
    return "".join(
        char for char in unicodedata.normalize("NFKD", text) if not unicodedata.combining(char)
    )


def _context(text: str, start: int, end: int, radius: int = 150) -> str:
    left = max(0, start - radius)
    right = min(len(text), end + radius)
    return _spaces(text[left:right])


def _zone(text: str, start: int, context: str) -> str:
    normalized_context = _norm(context)
    ratio = start / max(len(text), 1)
    if ratio >= 0.72 and any(
        marker in normalized_context
        for marker in ("referencia: processo", "autenticidade", "codigo verificador", "codigo crc", "sei n")
    ):
        return "authentication_footer"
    if any(marker in normalized_context for marker in ("documento assinado eletronicamente", "assinam eletronicamente")):
        return "signature"
    before = _norm(text[:start])
    first_clause = min(
        (position for position in (before.find("clausula primeira"), before.find("clausula 1")) if position >= 0),
        default=-1,
    )
    if start <= 1400 and first_clause < 0:
        return "header"
    if first_clause < 0 or start < first_clause:
        return "preamble"
    return "body"


def _label_and_role(context: str, zone: str) -> tuple[str, str]:
    normalized = _norm(context)
    if "referencia: processo" in normalized:
        return "reference_footer", "origin"
    if re.search(r"processo\s+(?:inpe|sei|mcti|md|n|no|numero)", normalized):
        if zone == "header":
            return "institutional_process_header", "related"
        return "labeled_process", "cited"
    if any(marker in normalized for marker in ("processo relacionado", "processo do parceiro", "processo administrativo")):
        return "related_process", "related"
    if any(marker in normalized for marker in ("tendo em vista o que consta", "nos autos do processo", "consta do processo")):
        return "legal_reference", "cited"
    return "unlabeled_process", "unknown"


def _local_process_label(text: str, position: int, zone: str) -> tuple[str, str]:
    prefix = _norm(maybe_fix_mojibake(text[max(0, position - 150):position]))
    if re.search(rf"\breferencia:\s*{_PROCESS_LABEL}", prefix):
        return "reference_footer", "origin"
    line_prefix = _norm(maybe_fix_mojibake(text[text.rfind("\n", 0, position) + 1:position]))
    if zone == "header" and (
        re.search(rf"(?:^|[.;]\s+){_PROCESS_LABEL}", line_prefix)
        or re.match(rf"^acordo de cooperacao(?: tecnica)?\s*\(\s*{_PROCESS_LABEL}", line_prefix)
    ):
        return "institutional_process_header", "related"
    if re.search(r"processo\s+(?:relacionado|do parceiro|administrativo)\s*:?\s*$", prefix):
        return "related_process", "related"
    if re.search(rf"\b{_PROCESS_LABEL}", prefix):
        return "labeled_process", "cited"
    return "unlabeled_process", "unknown"


def _content_occurrences(
    snapshot: Dict[str, Any], collection: Dict[str, Any], *, contextual_references: bool
) -> List[Dict[str, Any]]:
    occurrences: List[Dict[str, Any]] = []
    sources = (
        ("snapshot_title", str(snapshot.get("title", "") or ""), "title_tree"),
        ("tree_label", str(collection.get("chosen_documento", "") or ""), "title_tree"),
        ("document_text", str(snapshot.get("text", "") or ""), ""),
    )
    for source, text, fixed_zone in sources:
        for match in PROCESS_PATTERN.finditer(text):
            evidence = _context(text, match.start(), match.end())
            zone = fixed_zone or _zone(text, match.start(), evidence)
            if contextual_references:
                label, role = _local_process_label(text, match.start(), zone)
            else:
                label, role = _label_and_role(evidence, zone)
            occurrences.append(
                {
                    "process": match.group(1),
                    "zone": zone,
                    "label": label,
                    "context": evidence,
                    "position": match.start(),
                    "source": source,
                    "role": role,
                }
            )
    return occurrences


def _metadata_evidence(
    current_process: str, snapshot: Dict[str, Any], collection: Dict[str, Any]
) -> List[Dict[str, Any]]:
    evidence: List[Dict[str, Any]] = []
    if current_process:
        evidence.append(
            {
                "type": "collection_process_context",
                "process": current_process,
                "strength": "low",
                "role": "current_link",
                "proves_origin": False,
            }
        )
    found_in = _spaces(collection.get("found_in", "")).lower()
    if found_in in {"tree", "filter"}:
        evidence.append(
            {
                "type": f"found_in_{found_in}",
                "process": current_process,
                "strength": "medium" if found_in == "tree" else "low",
                "role": "current_link",
                "proves_origin": False,
            }
        )
    url = str(snapshot.get("url", "") or "")
    query = parse_qs(urlparse(url).query)
    for key in ("id_anexo", "id_documento", "id_procedimento"):
        if query.get(key):
            evidence.append(
                {
                    "type": key,
                    "value": query[key][0],
                    "process": current_process,
                    "strength": "medium" if key == "id_anexo" else "low",
                    "role": "current_link",
                    "proves_origin": False,
                }
            )
            break
    # Future collectors may provide an independent SEI relationship/origin field.
    for key in ("document_origin_process", "origin_process", "processo_origem", "processo_documento"):
        value = _spaces(collection.get(key, ""))
        if PROCESS_PATTERN.fullmatch(value):
            evidence.append(
                {
                    "type": key,
                    "process": value,
                    "strength": "high",
                    "role": "origin",
                    "proves_origin": True,
                }
            )
    for key in ("juntado_ao_processo", "related_to_current_process", "encaminhado_no_processo"):
        if collection.get(key) is True:
            evidence.append(
                {
                    "type": key,
                    "process": current_process,
                    "strength": "high",
                    "role": "current_link",
                    "proves_origin": False,
                }
            )
    return evidence


def _origin_candidate(
    occurrences: List[Dict[str, Any]], metadata: List[Dict[str, Any]], *, contextual_references: bool
) -> Dict[str, Any]:
    candidates: List[Dict[str, Any]] = []
    for item in metadata:
        if item.get("role") == "origin" and item.get("process"):
            candidates.append(
                {"process": item["process"], "source": f"metadata.{item['type']}", "confidence": "high", "score": 120}
            )
    for item in occurrences:
        score = 0
        confidence = "low"
        source = f"{item['zone']}.{item['label']}"
        if (
            item["zone"] == "authentication_footer"
            and item["label"] == "reference_footer"
            and (contextual_references or re.search(
                rf"referencia:\s*processo(?:\s+n)?\s*{re.escape(item['process'])}",
                _norm(item["context"]),
            ))
        ):
            score, confidence = 110, "high"
        elif item["zone"] == "header" and item["label"] == "institutional_process_header":
            score, confidence = 80, "medium"
        if score:
            candidates.append(
                {"process": item["process"], "source": source, "confidence": confidence, "score": score}
            )
    if not candidates:
        return {"process": "", "source": "", "confidence": "low", "conflicting_processes": []}
    winner = max(candidates, key=lambda item: int(item["score"]))
    conflicting_processes = list(dict.fromkeys(
        item["process"] for item in candidates if item["process"] != winner["process"]
    ))
    return {
        **{key: winner[key] for key in ("process", "source", "confidence")},
        "conflicting_processes": conflicting_processes,
    }


def assess_act_process_affinity(
    snapshot: Dict[str, Any], *, current_process: str, collection: Optional[Dict[str, Any]] = None,
    contextual_references: bool = True,
) -> Dict[str, Any]:
    """Assess ACT/process affinity while preserving the evidence for each occurrence."""
    collection = collection or {}
    current_process = _spaces(current_process)
    occurrences = _content_occurrences(snapshot, collection, contextual_references=contextual_references)
    metadata = _metadata_evidence(current_process, snapshot, collection)
    current_occurrences = [item for item in occurrences if item["process"] == current_process]
    external_occurrences = [item for item in occurrences if item["process"] != current_process]
    origin = _origin_candidate(occurrences, metadata, contextual_references=contextual_references)

    if contextual_references:
        strong_current_zone = any(
            (item["zone"], item["label"]) in {
                ("header", "institutional_process_header"),
                ("authentication_footer", "reference_footer"),
            }
            for item in current_occurrences
        )
    else:
        strong_current_zone = any(item["zone"] in {"header", "authentication_footer"} for item in current_occurrences)
    strong_current_metadata = any(
        item.get("process") == current_process and item.get("proves_origin") for item in metadata
    )
    explicit_link = any(
        item.get("role") == "current_link"
        and item.get("strength") in {"medium", "high"}
        and item.get("type") not in {"collection_process_context"}
        for item in metadata
    )
    origin_external = bool(origin["process"] and origin["process"] != current_process)
    origin_conflict = bool(origin.get("conflicting_processes"))

    if origin_conflict:
        status = "ambiguous"
        confidence = "low"
    elif strong_current_zone or strong_current_metadata:
        status = "strong_match"
        confidence = "high"
    elif origin_external and explicit_link:
        status = "related_document"
        confidence = "high" if origin["confidence"] == "high" else "medium"
    elif origin_external:
        status = "probable_external_document"
        confidence = origin["confidence"]
    elif current_occurrences:
        # A body citation alone is deliberately not promotion evidence.
        status = "ambiguous"
        confidence = "low"
    elif external_occurrences and explicit_link:
        status = "related_document"
        confidence = "medium"
    else:
        status = "unknown"
        confidence = "low"

    external_processes: List[Dict[str, Any]] = []
    for process in dict.fromkeys(item["process"] for item in external_occurrences):
        process_occurrences = [item for item in external_occurrences if item["process"] == process]
        role = "origin" if process == origin["process"] else next(
            (item["role"] for item in process_occurrences if item["role"] != "unknown"), "unknown"
        )
        external_processes.append(
            {"process": process, "role": role, "occurrences": process_occurrences}
        )

    mentioned_processes: List[Dict[str, Any]] = []
    for process in dict.fromkeys(item["process"] for item in occurrences):
        process_occurrences = [item for item in occurrences if item["process"] == process]
        if process == origin["process"] and any(
            item["zone"] in {"header", "authentication_footer"} for item in process_occurrences
        ):
            continue
        mentioned_processes.append({"process": process, "occurrences": process_occurrences})

    eligible = status == "strong_match"
    reason_code = {
        "strong_match": "act.affinity.matched",
        "related_document": "act.affinity.related",
        "probable_external_document": "act.affinity.external",
        "ambiguous": "act.affinity.ambiguous",
        "unknown": "act.affinity.unknown",
    }[status]
    semantic_state = (
        AffinityState.MATCHED
        if status == "strong_match"
        else AffinityState.AMBIGUOUS
        if status in {"ambiguous", "unknown"}
        else AffinityState.MISMATCHED
    )

    evidence = [
        f"current_content_occurrences={len(current_occurrences)}",
        f"external_processes={len(external_processes)}",
        f"origin={origin['process'] or 'unknown'}:{origin['source'] or 'none'}",
        f"current_metadata_link={str(explicit_link).lower()}",
        f"reason_code={reason_code}",
    ]
    return {
        "host_process": current_process,
        "origin_process": origin,
        "mentioned_processes": mentioned_processes,
        "current_process_explicit": {
            "found": bool(current_occurrences),
            "occurrences": current_occurrences,
        },
        "current_process_in_metadata": {
            "found": bool(metadata),
            "evidences": metadata,
        },
        "external_processes_found": external_processes,
        "document_origin_process": origin,
        "affinity_status": status,
        "affinity_confidence": confidence,
        "affinity_state": semantic_state.value,
        "canonical_eligible": eligible,
        "reason_code": reason_code,
        "affinity_evidence": evidence,
        "affinity_rule_version": AFFINITY_RULE_VERSION if contextual_references else _ACQUISITION_AFFINITY_VERSION,
        "shadow_only": False,
    }
