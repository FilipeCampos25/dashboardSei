from __future__ import annotations

import json
import re
import shutil
import unicodedata
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

from app.config import get_settings
from app.documents.common import document_extraction_issue, persisted_acquisition_state
from app.output import csv_writer
from app.services.act_field_consolidation import consolidate_act_fields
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
    CONFIDENCE_LOW,
    CONFIDENCE_MEDIUM,
    SOURCE_DERIVED,
    SOURCE_DOCUMENT_METADATA,
    SOURCE_DOCUMENT_TEXT,
    SOURCE_DOCUMENT_TITLE,
    SOURCE_MISSING,
    DocumentIdentity,
    build_document_contract,
    make_field,
    make_missing_field,
)
from app.services.act_process_affinity import assess_act_process_affinity
from app.services.semantic_states import (
    AffinityState,
    CanonicalState,
    ClassificationState,
    DocumentFunctionState,
    PublicationState,
    SemanticState,
)

DOC_CLASS_ACT_FINAL = "act_final"
DOC_CLASS_MEMORANDO = "memorando"
DOC_CLASS_OFICIO = "oficio"
DOC_CLASS_DESPACHO = "despacho"
DOC_CLASS_INFORMACAO_TECNICA = "informacao_tecnica"
DOC_CLASS_NOTA_TECNICA = "nota_tecnica"
DOC_CLASS_DOCUMENTO_ADMINISTRATIVO_RELACIONADO = "documento_administrativo_relacionado"
DOC_CLASS_TED = "ted"
DOC_CLASS_EXTRATO = "extrato"
DOC_CLASS_MINUTA = "minuta"
DOC_CLASS_TERMO_ADITIVO = "termo_aditivo"
DOC_CLASS_TERMO_ADESAO = "termo_adesao"
DOC_CLASS_RELATORIO = "relatorio"
DOC_CLASS_PLANO_TRABALHO = "plano_trabalho"
DOC_CLASS_PUBLICACAO = "publicacao"
DOC_CLASS_STUB = "stub"
DOC_CLASS_EMAIL_OUTRO = "email_outro"

ACT_CANONICAL_MINIMUM_SCORE = 0.0
ACT_CANONICAL_MINIMUM_MARGIN = 1.0

RESOLVED_TYPE_ACT = "act"
RESOLVED_TYPE_MEMORANDO = "memorando"
RESOLVED_TYPE_OFICIO = "oficio"
RESOLVED_TYPE_DESPACHO = "despacho"
RESOLVED_TYPE_INFORMACAO_TECNICA = "informacao_tecnica"
RESOLVED_TYPE_NOTA_TECNICA = "nota_tecnica"
RESOLVED_TYPE_DOCUMENTO_ADMINISTRATIVO_RELACIONADO = "documento_administrativo_relacionado"
RESOLVED_TYPE_TED = "termo_execucao_descentralizada"
RESOLVED_TYPE_ACT_RELATED = "act_relacionado"

SNAPSHOT_PREFIX_ACT = "acordo_cooperacao_tecnica"
SNAPSHOT_PREFIX_MEMORANDO = "memorando_entendimentos"
SNAPSHOT_PREFIX_TED = "termo_execucao_descentralizada"

DOC_CLASS_PRIORITY = {
    DOC_CLASS_ACT_FINAL: 100,
    DOC_CLASS_MEMORANDO: 80,
    DOC_CLASS_OFICIO: 75,
    DOC_CLASS_DESPACHO: 75,
    DOC_CLASS_INFORMACAO_TECNICA: 75,
    DOC_CLASS_NOTA_TECNICA: 75,
    DOC_CLASS_DOCUMENTO_ADMINISTRATIVO_RELACIONADO: 60,
    DOC_CLASS_TED: 80,
    DOC_CLASS_EXTRATO: 30,
    DOC_CLASS_MINUTA: 20,
    DOC_CLASS_TERMO_ADITIVO: 20,
    DOC_CLASS_TERMO_ADESAO: 20,
    DOC_CLASS_RELATORIO: 20,
    DOC_CLASS_PLANO_TRABALHO: 20,
    DOC_CLASS_PUBLICACAO: 20,
    DOC_CLASS_STUB: 10,
    DOC_CLASS_EMAIL_OUTRO: 0,
}

INVALID_TAIL_MARKERS = (
    "documento assinado eletronicamente",
    "a autenticidade do documento pode ser conferida",
    "codigo verificador",
    "codigo crc",
    "criado por ",
)

EMAIL_MARKERS = ("assunto:", "para:", "de:", "enviado:", "enviada:", "cc:", "cco:")

DOC_CLASS_RESOLVED_TYPE = {
    DOC_CLASS_ACT_FINAL: RESOLVED_TYPE_ACT,
    DOC_CLASS_MEMORANDO: RESOLVED_TYPE_MEMORANDO,
    DOC_CLASS_OFICIO: RESOLVED_TYPE_OFICIO,
    DOC_CLASS_DESPACHO: RESOLVED_TYPE_DESPACHO,
    DOC_CLASS_INFORMACAO_TECNICA: RESOLVED_TYPE_INFORMACAO_TECNICA,
    DOC_CLASS_NOTA_TECNICA: RESOLVED_TYPE_NOTA_TECNICA,
    DOC_CLASS_DOCUMENTO_ADMINISTRATIVO_RELACIONADO: RESOLVED_TYPE_DOCUMENTO_ADMINISTRATIVO_RELACIONADO,
    DOC_CLASS_TED: RESOLVED_TYPE_TED,
    DOC_CLASS_EXTRATO: RESOLVED_TYPE_ACT_RELATED,
    DOC_CLASS_MINUTA: RESOLVED_TYPE_ACT_RELATED,
    DOC_CLASS_TERMO_ADITIVO: RESOLVED_TYPE_ACT_RELATED,
    DOC_CLASS_TERMO_ADESAO: RESOLVED_TYPE_ACT_RELATED,
    DOC_CLASS_RELATORIO: RESOLVED_TYPE_ACT_RELATED,
    DOC_CLASS_PLANO_TRABALHO: RESOLVED_TYPE_ACT_RELATED,
    DOC_CLASS_PUBLICACAO: RESOLVED_TYPE_ACT_RELATED,
    DOC_CLASS_STUB: RESOLVED_TYPE_ACT_RELATED,
    DOC_CLASS_EMAIL_OUTRO: RESOLVED_TYPE_ACT_RELATED,
}

DOC_CLASS_SNAPSHOT_PREFIX = {
    DOC_CLASS_ACT_FINAL: SNAPSHOT_PREFIX_ACT,
    DOC_CLASS_MEMORANDO: SNAPSHOT_PREFIX_MEMORANDO,
    DOC_CLASS_OFICIO: SNAPSHOT_PREFIX_MEMORANDO,
    DOC_CLASS_DESPACHO: SNAPSHOT_PREFIX_MEMORANDO,
    DOC_CLASS_INFORMACAO_TECNICA: SNAPSHOT_PREFIX_MEMORANDO,
    DOC_CLASS_NOTA_TECNICA: SNAPSHOT_PREFIX_MEMORANDO,
    DOC_CLASS_DOCUMENTO_ADMINISTRATIVO_RELACIONADO: SNAPSHOT_PREFIX_MEMORANDO,
    DOC_CLASS_TED: SNAPSHOT_PREFIX_TED,
    DOC_CLASS_EXTRATO: SNAPSHOT_PREFIX_ACT,
    DOC_CLASS_MINUTA: SNAPSHOT_PREFIX_ACT,
    DOC_CLASS_TERMO_ADITIVO: SNAPSHOT_PREFIX_ACT,
    DOC_CLASS_TERMO_ADESAO: SNAPSHOT_PREFIX_ACT,
    DOC_CLASS_RELATORIO: SNAPSHOT_PREFIX_ACT,
    DOC_CLASS_PLANO_TRABALHO: SNAPSHOT_PREFIX_ACT,
    DOC_CLASS_PUBLICACAO: SNAPSHOT_PREFIX_ACT,
    DOC_CLASS_STUB: SNAPSHOT_PREFIX_ACT,
    DOC_CLASS_EMAIL_OUTRO: SNAPSHOT_PREFIX_ACT,
}

REQUESTED_TYPE_TO_PREFIX = {
    "act": SNAPSHOT_PREFIX_ACT,
    "administrativo": SNAPSHOT_PREFIX_MEMORANDO,
    "memorando": SNAPSHOT_PREFIX_MEMORANDO,
    "ted": SNAPSHOT_PREFIX_TED,
}

VALIDATION_STATUS_VALID = "valid_for_requested_type"
VALIDATION_STATUS_RELATED = "related_but_not_requested"
VALIDATION_STATUS_REJECTED = "rejected_snapshot"

PUBLICATION_STATUS_GOLD = "published_gold"
PUBLICATION_STATUS_SILVER = "retained_silver"

HEADER_SCAN_CHARS = 1800
OPENING_SCAN_CHARS = 4200
LEAD_SCAN_CHARS = 350
PROCESS_SCAN_CHARS = 12000
SECTION_WINDOW_CHARS = 2200

DATE_PATTERN = r"(\d{1,2}(?:[./-]\d{1,2}[./-]\d{4}|\s+de\s+[A-Za-z\u00c0-\u00ff]+\s+de\s+\d{4}))"
PROCESS_PATTERN = r"[0-9]{5}\.[0-9]{6}/[0-9]{4}-[0-9]{2}"
SECTION_STOP_PATTERN = (
    r"(?:\n\s*(?:\d+\s*[.)-]\s*)?CL[\u00c1A]USULA\b"
    r"|\n\s*SUBCL[\u00c1A]USULA\b"
    r"|\n\s*REFER[\u00caE]NCIA:\b"
    r"|\bDocumento assinado eletronicamente\b)"
)

CONTRACTUAL_MARKERS = (
    "que entre si celebram",
    "resolvem celebrar",
    "uniao, representada",
    "participe 1",
    "participes",
    "clausula primeira",
)

TREE_PENALTY_MARKERS = (
    "anexo",
    "minuta",
    "publicacao",
    "extrato",
    "reuniao",
    "alterado",
    "plano de trabalho",
    " pt ",
)

PUBLICATION_CONTEXT_MARKERS = (
    "extrato",
    "acordo",
    "instrumento",
    "termo",
    "ajuste",
    "publicacao do acordo",
    "publicacao do instrumento",
    "publicacao do termo",
    "publicacao do presente",
    "publicacao deste",
)

NOMINATION_PUBLICATION_MARKERS = (
    "nomeado",
    "nomeada",
    "nomeacao",
    "portaria",
    "representado",
    "representada",
    "ato de nomeacao",
    "boletim de comunicacoes administrativas",
)

HEADER_REJECTION_MARKERS = {
    "relatorio de encerramento": (DOC_CLASS_RELATORIO, "cabecalho_relatorio_encerramento"),
    "relatorio final": (DOC_CLASS_RELATORIO, "cabecalho_relatorio_final"),
    "minuta": (DOC_CLASS_MINUTA, "cabecalho_minuta"),
    "extrato": (DOC_CLASS_EXTRATO, "cabecalho_extrato"),
    "termo de adesao": (DOC_CLASS_TERMO_ADESAO, "cabecalho_termo_adesao"),
    "termo aditivo": (DOC_CLASS_TERMO_ADITIVO, "cabecalho_termo_aditivo"),
    "proposta de termo aditivo": (DOC_CLASS_TERMO_ADITIVO, "cabecalho_proposta_termo_aditivo"),
    "memorando de entendimentos": (DOC_CLASS_MEMORANDO, "cabecalho_memorando"),
    "memorando": (DOC_CLASS_MEMORANDO, "cabecalho_memorando"),
    "oficio": (DOC_CLASS_OFICIO, "cabecalho_oficio"),
    "despacho": (DOC_CLASS_DESPACHO, "cabecalho_despacho"),
    "informacao tecnica": (DOC_CLASS_INFORMACAO_TECNICA, "cabecalho_informacao_tecnica"),
    "nota tecnica": (DOC_CLASS_NOTA_TECNICA, "cabecalho_nota_tecnica"),
    "termo de execucao descentralizada": (DOC_CLASS_TED, "cabecalho_ted"),
    "portaria": (DOC_CLASS_EMAIL_OUTRO, "cabecalho_portaria"),
    "publicacao": (DOC_CLASS_PUBLICACAO, "cabecalho_publicacao"),
    "e-mail": (DOC_CLASS_EMAIL_OUTRO, "cabecalho_email"),
    "email": (DOC_CLASS_EMAIL_OUTRO, "cabecalho_email"),
    "plano de trabalho": (DOC_CLASS_PLANO_TRABALHO, "cabecalho_plano_trabalho"),
    "reuniao": (DOC_CLASS_EMAIL_OUTRO, "cabecalho_reuniao"),
    "convenio": (DOC_CLASS_EMAIL_OUTRO, "cabecalho_convenio"),
}

ADMINISTRATIVE_DOC_CLASSES = (
    DOC_CLASS_MEMORANDO,
    DOC_CLASS_OFICIO,
    DOC_CLASS_DESPACHO,
    DOC_CLASS_INFORMACAO_TECNICA,
    DOC_CLASS_NOTA_TECNICA,
    DOC_CLASS_DOCUMENTO_ADMINISTRATIVO_RELACIONADO,
)

ADMINISTRATIVE_RELATED_MARKERS = (
    "encaminhamento",
    "encaminha",
    "encaminho",
    "encaminhamos",
    "solicitacao",
    "solicita",
    "solicito",
    "solicitamos",
)

ADMINISTRATIVE_HEADER_MARKERS = {
    "memorando de entendimentos": (DOC_CLASS_MEMORANDO, "cabecalho_memorando"),
    "memorando": (DOC_CLASS_MEMORANDO, "cabecalho_memorando"),
    "oficio": (DOC_CLASS_OFICIO, "cabecalho_oficio"),
    "despacho": (DOC_CLASS_DESPACHO, "cabecalho_despacho"),
    "informacao tecnica": (DOC_CLASS_INFORMACAO_TECNICA, "cabecalho_informacao_tecnica"),
    "nota tecnica": (DOC_CLASS_NOTA_TECNICA, "cabecalho_nota_tecnica"),
}

ACT_HEADER_MARKERS = (
    "acordo de cooperacao tecnica",
    "acordo de cooperacao",
)

ACT_DECLARED_HEADING = re.compile(
    r"^(acordo de cooperacao(?: tecnica)?)(?=$|[-/:(]|\s+(?:[-/:(]|\d|n[.°]|no\b|numero\b|que entre si celebram\b))"
)
ACT_LABEL_PREFIX = re.compile(r"^(?:(?:sei|anexo)\s*[-–—:]\s*|(?:\d+[.)-]|primeir[oa]|segund[oa]|terceir[oa])\s+)+")

FINAL_REPORT_MARKERS = (
    "relatorio final",
    "relatorio de encerramento",
    "relatorio conclusivo",
    "relatorio final de execucao",
)

REPORT_MARKERS = (
    "relatorio conjunto de execucao",
    "relatorio conjunto de atividades",
    "relatorio de execucao",
    "relatorio das atividades",
)

INTERNAL_ACT_MARKERS = (
    "censipam",
    "ministerio da defesa",
    "centro gestor e operacional do sistema de protecao da amazonia",
    "sistema de protecao da amazonia",
)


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
    if not text or not any(marker in text for marker in ("Ã", "Â", "â", "\ufffd")):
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
        "Гўв‚¬вЂњ": "-",
        "Гўв‚¬вЂќ": "-",
        "вЂ“": "-",
        "вЂ”": "-",
    }
    for src, dst in replacements.items():
        text = text.replace(src, dst)
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    text = re.sub(r"\bPORINTERM[EÉ]DIO\b", "POR INTERMEDIO", text, flags=re.IGNORECASE)
    text = re.sub(r"\bPARAOPERA[CÇ][AÃ]O\b", "PARA OPERACAO", text, flags=re.IGNORECASE)
    text = re.sub(r"(?<=[a-z\u00e0-\u00ff])(?=[A-Z\u00c0-\u00dd])", " ", text)
    text = re.sub(r"(?<=[A-Za-z\u00c0-\u00ff])(?=\d{4}\b)", " ", text)
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def _normalize_text(value: str) -> str:
    text = _clean_spaces(_prepare_text(value))
    if not text:
        return ""
    text = unicodedata.normalize("NFKD", text)
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    text = text.lower().replace("\u00ba", "o").replace("\u00b0", "o")
    return re.sub(r"\s+", " ", text).strip()


def _trim_noise(value: str) -> str:
    prepared = _prepare_text(value)
    if not prepared:
        return ""
    for marker in INVALID_TAIL_MARKERS:
        match = re.search(re.escape(marker), prepared, flags=re.IGNORECASE)
        if match:
            prepared = prepared[: match.start()]
            break
    return prepared.strip()


def _has_content(value: str, min_alpha: int = 8) -> bool:
    cleaned = _trim_noise(value)
    return len(re.findall(r"[A-Za-z\u00c0-\u00ff]", cleaned)) >= min_alpha


def _text_blobs(
    snapshot: Dict[str, Any],
    collection_context: Optional[Dict[str, Any]] = None,
) -> Dict[str, str]:
    title = _prepare_text(str(snapshot.get("title", "") or ""))
    text = _trim_noise(str(snapshot.get("text", "") or ""))
    selected = _prepare_text(str((collection_context or {}).get("chosen_documento", "") or ""))
    lead = text[:LEAD_SCAN_CHARS].strip()
    header = text[:HEADER_SCAN_CHARS].strip()
    opening = text[:OPENING_SCAN_CHARS].strip()
    return {
        "title": title,
        "text": text,
        "selected": selected,
        "lead": lead,
        "header": header,
        "opening": opening,
        "normalized_title": _normalize_text(title),
        "normalized_text": _normalize_text(text),
        "normalized_selected": _normalize_text(selected),
        "normalized_lead": _normalize_text(lead),
        "normalized_header": _normalize_text(header),
        "normalized_opening": _normalize_text(opening),
    }


def _classification_record(doc_class: str, reason: str) -> Dict[str, Any]:
    return {
        "doc_class": doc_class,
        "resolved_document_type": DOC_CLASS_RESOLVED_TYPE.get(doc_class, RESOLVED_TYPE_ACT_RELATED),
        "snapshot_prefix": DOC_CLASS_SNAPSHOT_PREFIX.get(doc_class, SNAPSHOT_PREFIX_ACT),
        "classification_reason": reason,
        "classification_priority": DOC_CLASS_PRIORITY.get(doc_class, 0),
    }


def _act_function_record(doc_class: str, reason: str) -> Dict[str, Any]:
    related_functions = {
        DOC_CLASS_RELATORIO: "act.report",
        DOC_CLASS_PLANO_TRABALHO: "act.work_plan",
        DOC_CLASS_EXTRATO: "act.extract",
        DOC_CLASS_PUBLICACAO: "act.extract",
        DOC_CLASS_TERMO_ADITIVO: "act.amendment",
        DOC_CLASS_TERMO_ADESAO: "act.related",
        DOC_CLASS_MINUTA: "act.related",
    }
    if doc_class == DOC_CLASS_ACT_FINAL:
        classification = ClassificationState.CONFIRMED
        function = DocumentFunctionState.INSTRUMENT
        resolved_function = "act.instrument"
    elif doc_class in related_functions:
        classification = ClassificationState.RELATED
        function = DocumentFunctionState.RELATED
        resolved_function = related_functions[doc_class]
    elif doc_class == DOC_CLASS_STUB:
        classification = ClassificationState.REJECTED
        function = DocumentFunctionState.INELIGIBLE
        resolved_function = None
    else:
        classification = ClassificationState.AMBIGUOUS
        function = DocumentFunctionState.AMBIGUOUS
        resolved_function = None
    return {
        "classification_state": classification.value,
        "document_function": function.value,
        "resolved_function": resolved_function,
        "function_reason": reason,
    }


def _act_declared_other_type(heading: str) -> Optional[Tuple[str, str]]:
    heading = ACT_LABEL_PREFIX.sub("", heading)
    for marker, classification in HEADER_REJECTION_MARKERS.items():
        if re.match(rf"^{re.escape(marker)}\b", heading):
            return classification
    if re.match(r"^relatorio\b", heading):
        return DOC_CLASS_RELATORIO, "cabecalho_relatorio"
    if any(re.match(rf"^(?:assunto:\s*)?{marker}\b", heading) for marker in ADMINISTRATIVE_RELATED_MARKERS):
        return DOC_CLASS_DOCUMENTO_ADMINISTRATIVO_RELACIONADO, "conteudo_administrativo_relacionado"
    return None


def _act_opening_identity(blobs: Dict[str, str]) -> Optional[Tuple[str, str]]:
    """Identify an instrument by its own heading and clauses, or an explicit competing heading."""
    if not re.search(r"\bclausula\s+(?:primeira|1a?)\b", blobs["normalized_text"]):
        return None
    if not any(marker in blobs["normalized_opening"] for marker in CONTRACTUAL_MARKERS):
        return None

    for label in (blobs["normalized_title"], blobs["normalized_selected"]):
        other = _act_declared_other_type(label)
        if other:
            return other
        if re.search(r"\bminuta\s*$", label):
            return DOC_CLASS_MINUTA, "cabecalho_minuta"
        # Tree labels can carry the document's function after the agreement number.
        for suffix in re.split(r"\s+[-–—]\s+|[\[(]", label)[1:]:
            other = _act_declared_other_type(suffix.strip())
            if other:
                return other

    declared = None
    for line in blobs["header"].splitlines():
        heading = _normalize_text(line)
        other = _act_declared_other_type(heading)
        if other:
            return other
        match = ACT_DECLARED_HEADING.match(heading)
        if match and declared is None:
            reason = "cabecalho_act_tecnica_contratual" if match[1].endswith("tecnica") else "cabecalho_act_generico_contratual"
            declared = DOC_CLASS_ACT_FINAL, reason
        if declared and any(marker in heading for marker in CONTRACTUAL_MARKERS):
            break
    return declared


def _classify_snapshot_core(
    snapshot: Dict[str, Any],
    collection_context: Optional[Dict[str, Any]] = None,
    *,
    review_act_identity: bool = False,
) -> Dict[str, Any]:
    blobs = _text_blobs(snapshot, collection_context)
    rejection_blob = " ".join(
        part for part in (blobs["normalized_title"], blobs["normalized_lead"], blobs["normalized_selected"]) if part
    )
    header_blob = " ".join(
        part for part in (blobs["normalized_title"], blobs["normalized_header"], blobs["normalized_selected"]) if part
    )
    opening_blob = " ".join(
        part for part in (blobs["normalized_title"], blobs["normalized_opening"], blobs["normalized_selected"]) if part
    )
    full_blob = " ".join(part for part in (header_blob, blobs["normalized_text"]) if part)

    if not opening_blob:
        return _classification_record(DOC_CLASS_EMAIL_OUTRO, "snapshot_vazio")

    if "pesquisar no processo" in opening_blob or "tipos de documentos disponiveis neste processo" in opening_blob:
        return _classification_record(DOC_CLASS_STUB, "pagina_de_pesquisa")

    if "clique aqui para visualizar o conteudo deste documento" in opening_blob:
        return _classification_record(DOC_CLASS_STUB, "stub_visualizacao")

    title_or_selected_blob = " ".join(
        part for part in (blobs["normalized_title"], blobs["normalized_selected"]) if part
    )
    if "e-mail" in title_or_selected_blob or "email" in title_or_selected_blob:
        return _classification_record(DOC_CLASS_EMAIL_OUTRO, "email_ou_mensagem")

    email_hits = sum(marker in full_blob for marker in EMAIL_MARKERS)
    if review_act_identity and email_hits < 3:
        opening_identity = _act_opening_identity(blobs)
        if opening_identity:
            return _classification_record(*opening_identity)

    for marker, (doc_class, reason) in ADMINISTRATIVE_HEADER_MARKERS.items():
        if marker not in rejection_blob:
            continue
        if marker == "oficio" and re.search(r"\boficio\b", rejection_blob) is None:
            continue
        return _classification_record(doc_class, reason)

    if re.search(r"\bmemo\b", rejection_blob):
        return _classification_record(DOC_CLASS_MEMORANDO, "cabecalho_memo")

    if email_hits >= 3 or "e-mail" in rejection_blob or "email" in rejection_blob:
        return _classification_record(DOC_CLASS_EMAIL_OUTRO, "email_ou_mensagem")

    for marker, (doc_class, reason) in HEADER_REJECTION_MARKERS.items():
        if marker not in rejection_blob:
            continue
        if marker == "oficio" and re.search(r"\boficio\b", rejection_blob) is None:
            continue
        if doc_class == DOC_CLASS_TED and not (
            "termo de execucao descentralizada" in rejection_blob or re.search(r"\bted\b", rejection_blob)
        ):
            continue
        return _classification_record(doc_class, reason)

    if re.search(r"\bmemo\b", rejection_blob):
        return _classification_record(DOC_CLASS_MEMORANDO, "cabecalho_memo")

    if any(marker in opening_blob for marker in ADMINISTRATIVE_RELATED_MARKERS):
        return _classification_record(
            DOC_CLASS_DOCUMENTO_ADMINISTRATIVO_RELACIONADO,
            "conteudo_administrativo_relacionado",
        )

    has_act_marker = any(marker in header_blob for marker in ACT_HEADER_MARKERS)
    has_contractual_language = any(marker in opening_blob for marker in CONTRACTUAL_MARKERS) or any(
        marker in opening_blob
        for marker in (
            "objeto do presente acordo",
            "para os fins que especifica",
            "resolvem firmar",
            "doravante denominado",
            "doravante denominada",
        )
    )
    if has_act_marker and has_contractual_language:
        if "acordo de cooperacao tecnica" in header_blob:
            return _classification_record(DOC_CLASS_ACT_FINAL, "cabecalho_act_tecnica_contratual")
        return _classification_record(DOC_CLASS_ACT_FINAL, "cabecalho_act_generico_contratual")

    return _classification_record(DOC_CLASS_EMAIL_OUTRO, "conteudo_nao_classificado")


def _accepted_doc_classes_for_requested_type(requested_type: str) -> Tuple[str, ...]:
    return {
        "act": (DOC_CLASS_ACT_FINAL,),
        "administrativo": ADMINISTRATIVE_DOC_CLASSES,
        "memorando": ADMINISTRATIVE_DOC_CLASSES,
        "nota_tecnica": (DOC_CLASS_NOTA_TECNICA,),
        "informacao_tecnica": (DOC_CLASS_INFORMACAO_TECNICA,),
        "despacho": (DOC_CLASS_DESPACHO,),
        "oficio": (DOC_CLASS_OFICIO,),
        "ted": (DOC_CLASS_TED,),
    }.get(requested_type, ())


def _has_internal_act_context(
    snapshot: Dict[str, Any],
    collection_context: Optional[Dict[str, Any]] = None,
) -> bool:
    blobs = _text_blobs(snapshot, collection_context)
    opening_blob = " ".join(
        part
        for part in (
            blobs["normalized_title"],
            blobs["normalized_selected"],
            blobs["normalized_opening"],
        )
        if part
    )
    return any(marker in opening_blob for marker in INTERNAL_ACT_MARKERS)


def _extract_document_processes(snapshot: Dict[str, Any]) -> List[str]:
    source = " ".join(
        part
        for part in (
            _prepare_text(str(snapshot.get("title", "") or "")),
            _trim_noise(str(snapshot.get("text", "") or ""))[:PROCESS_SCAN_CHARS],
        )
        if part
    )
    normalized = _normalize_text(source)
    if not normalized:
        return []

    processes: List[str] = []
    for match in re.findall(PROCESS_PATTERN, normalized):
        cleaned = _clean_spaces(match)
        if cleaned and cleaned not in processes:
            processes.append(cleaned)
    return processes


def _assess_process_alignment(
    snapshot: Dict[str, Any],
    *,
    processo: str,
    has_internal_context: Optional[bool] = None,
) -> Dict[str, Any]:
    payload_processo = _clean_spaces(processo)
    document_processos = _extract_document_processes(snapshot)
    if not payload_processo or not document_processos:
        return {
            "status": "unknown",
            "document_processo": "",
            "document_processos": document_processos,
        }
    if payload_processo in document_processos:
        return {
            "status": "aligned",
            "document_processo": payload_processo,
            "document_processos": document_processos,
        }
    internal_context = has_internal_context if has_internal_context is not None else _has_internal_act_context(snapshot)
    return {
        "status": "external_reference" if internal_context else "material_mismatch",
        "document_processo": document_processos[0],
        "document_processos": document_processos,
    }


def classify_cooperation_snapshot(
    snapshot: Dict[str, Any],
    requested_type: str,
    collection_context: Optional[Dict[str, Any]] = None,
    processo: str = "",
    *,
    review_act_identity: bool = False,
) -> Dict[str, Any]:
    requested = _clean_spaces(requested_type or "").lower()
    review_act_identity = requested == "act" and review_act_identity
    base = _classify_snapshot_core(snapshot, collection_context, review_act_identity=review_act_identity)
    accepted_doc_classes = _accepted_doc_classes_for_requested_type(requested)
    doc_class = str(base.get("doc_class", "") or "")
    classification_reason = str(base.get("classification_reason", "") or "")
    is_canonical = doc_class in accepted_doc_classes
    discard_reason = "" if is_canonical else doc_class
    has_internal_context = False
    process_alignment = {"status": "unknown", "document_processo": "", "document_processos": []}
    process_affinity: Dict[str, Any] = {}

    if requested == "act" and doc_class == DOC_CLASS_ACT_FINAL:
        has_internal_context = _has_internal_act_context(snapshot, collection_context)
        process_alignment = _assess_process_alignment(
            snapshot,
            processo=processo,
            has_internal_context=has_internal_context,
        )
        if not has_internal_context:
            is_canonical = False
            classification_reason = "act_sem_marcador_interno"
            discard_reason = "act_sem_marcador_interno"
        elif process_alignment["status"] == "material_mismatch":
            is_canonical = False
            classification_reason = "processo_divergente_documento"
            discard_reason = "processo_divergente_documento"

        process_affinity = assess_act_process_affinity(
            snapshot,
            current_process=processo,
            collection=collection_context,
            contextual_references=review_act_identity,
        )
        if not process_affinity.get("canonical_eligible", False):
            is_canonical = False
            discard_reason = str(process_affinity.get("reason_code", "act.affinity.unknown"))

    validation_status = VALIDATION_STATUS_VALID if is_canonical else VALIDATION_STATUS_RELATED
    if doc_class in {DOC_CLASS_STUB, DOC_CLASS_EMAIL_OUTRO}:
        validation_status = VALIDATION_STATUS_REJECTED

    publication_status = PUBLICATION_STATUS_GOLD if is_canonical else PUBLICATION_STATUS_SILVER
    normalization_status = "classificado_canonico" if is_canonical else "descartado_semantico"
    if publication_status == PUBLICATION_STATUS_GOLD:
        normalization_status = "publicado_canonico"

    result = {
        **base,
        "requested_type": requested,
        "accepted_doc_classes": accepted_doc_classes,
        "is_canonical_candidate": is_canonical,
        "validation_status": validation_status,
        "publication_status": publication_status,
        "normalization_status": normalization_status,
        "discard_reason": "" if is_canonical else discard_reason,
        "classification_reason": classification_reason,
        "requested_snapshot_prefix": REQUESTED_TYPE_TO_PREFIX.get(requested, SNAPSHOT_PREFIX_ACT),
        "has_internal_context": has_internal_context,
        "process_alignment_status": process_alignment["status"],
        "document_processo": process_alignment["document_processo"],
        "document_processos": process_alignment["document_processos"],
    }
    if requested == "act":
        result.update(_act_function_record(doc_class, classification_reason))
        if not process_affinity:
            process_affinity = assess_act_process_affinity(
                snapshot,
                current_process=processo,
                collection=collection_context,
                contextual_references=review_act_identity,
            )
        result["process_affinity"] = process_affinity
        result["affinity_reason_code"] = process_affinity.get("reason_code", "")
    return result


def classify_act_snapshot(
    snapshot: Dict[str, Any],
    collection_context: Optional[Dict[str, Any]] = None,
    processo: str = "",
) -> Dict[str, Any]:
    return classify_cooperation_snapshot(
        snapshot=snapshot,
        requested_type="act",
        collection_context=collection_context,
        processo=processo,
        review_act_identity=True,
    )


def _read_json(path: Path) -> Dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _sanitize_filename_part(value: str, fallback: str = "sem_id") -> str:
    cleaned = re.sub(r"[^\w.-]+", "_", (value or "").strip()).strip("_")
    return (cleaned or fallback)[:80]


def _act_alias_path(output_dir: Path, processo: str) -> Path:
    return output_dir / f"{SNAPSHOT_PREFIX_ACT}_{_sanitize_filename_part(processo)}.json"


def _collect_act_snapshot_paths(output_dir: Path) -> List[Path]:
    candidate_dir = output_dir / "candidates"
    candidate_paths = sorted(candidate_dir.glob(f"{SNAPSHOT_PREFIX_ACT}_*.json"))
    if candidate_paths:
        return candidate_paths
    return sorted(output_dir.glob(f"{SNAPSHOT_PREFIX_ACT}_*.json"))


def _publish_act_alias(
    output_dir: Path,
    source_path: Path,
    processo: str,
    party_extraction: Optional[Dict[str, Any]] = None,
    process_affinity: Optional[Dict[str, Any]] = None,
) -> Path:
    alias_path = _act_alias_path(output_dir, processo)
    if source_path.resolve() != alias_path.resolve():
        alias_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source_path, alias_path)
    if party_extraction is not None or process_affinity is not None:
        payload = _read_json(alias_path)
        analysis = payload.get("analysis")
        if not isinstance(analysis, dict):
            analysis = {}
            payload["analysis"] = analysis
        if party_extraction is not None:
            analysis["party_extraction"] = party_extraction
        if process_affinity is not None:
            analysis["process_affinity"] = process_affinity
        alias_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return alias_path


def _normalize_date_token(token: str) -> str:
    raw = _clean_spaces(_prepare_text(token))
    normalized = _normalize_text(raw)
    if not normalized:
        return ""

    for pattern in (
        r"(\d{4})-(\d{1,2})-(\d{1,2})",
        r"(\d{1,2})/(\d{1,2})/(\d{4})",
        r"(\d{1,2})\.(\d{1,2})\.(\d{4})",
        r"(\d{1,2})-(\d{1,2})-(\d{4})",
    ):
        match = re.fullmatch(pattern, normalized)
        if match:
            try:
                if pattern.startswith(r"(\d{4})"):
                    return date(int(match.group(1)), int(match.group(2)), int(match.group(3))).isoformat()
                return date(int(match.group(3)), int(match.group(2)), int(match.group(1))).isoformat()
            except ValueError:
                return ""

    month_map = {
        "jan": 1,
        "janeiro": 1,
        "fev": 2,
        "fevereiro": 2,
        "mar": 3,
        "marco": 3,
        "abr": 4,
        "abril": 4,
        "mai": 5,
        "maio": 5,
        "jun": 6,
        "junho": 6,
        "jul": 7,
        "julho": 7,
        "ago": 8,
        "agosto": 8,
        "set": 9,
        "setembro": 9,
        "out": 10,
        "outubro": 10,
        "nov": 11,
        "novembro": 11,
        "dez": 12,
        "dezembro": 12,
    }
    textual = re.fullmatch(r"(\d{1,2})\s+de\s+([a-zc]+)\s+de\s+(\d{4})", normalized)
    if textual:
        month = month_map.get(textual.group(2), 0)
        if month:
            try:
                return date(int(textual.group(3)), month, int(textual.group(1))).isoformat()
            except ValueError:
                return ""
    return ""


def _month_last_day(year: int, month: int) -> int:
    if month == 12:
        return 31
    return (date(year, month + 1, 1) - date(year, month, 1)).days


def _add_duration(start_iso: str, raw_amount: str, raw_unit: str) -> str:
    if not start_iso:
        return ""
    amount = int(raw_amount)
    base = datetime.fromisoformat(start_iso)
    unit = _normalize_text(raw_unit)
    if "ano" in unit:
        try:
            target = base.replace(year=base.year + amount).date()
        except ValueError:
            target = base.replace(month=2, day=28, year=base.year + amount).date()
        return (target - timedelta(days=1)).isoformat()
    if "mes" in unit:
        month_index = base.month - 1 + amount
        year = base.year + month_index // 12
        month = month_index % 12 + 1
        day = min(base.day, _month_last_day(year, month))
        target = date(year, month, day)
        return (target - timedelta(days=1)).isoformat()
    return ""


def _dedupe(values: Iterable[str]) -> List[str]:
    out: List[str] = []
    for value in values:
        cleaned = _clean_spaces(value)
        if cleaned and cleaned not in out:
            out.append(cleaned)
    return out


def _extract_signature_dates(text: str) -> List[str]:
    prepared = _prepare_text(text)
    if not prepared:
        return []
    matches: List[str] = []
    for pattern in (
        rf"documento assinado eletronicamente .*? em {DATE_PATTERN}",
        rf"assinad[oa].{{0,200}}?\bem\s+{DATE_PATTERN}",
        rf"(?:bras[ií]lia(?:,\s*df)?|cidade)\s*,?\s*em\s+{DATE_PATTERN}",
    ):
        for match in re.finditer(pattern, prepared, flags=re.IGNORECASE | re.DOTALL):
            token = match.group(1)
            iso = _normalize_date_token(token)
            if iso:
                matches.append(iso)
    return _dedupe(matches)


def _extract_data_assinatura(snapshot: Dict[str, Any]) -> str:
    signatures = _extract_signature_dates(str(snapshot.get("text", "") or ""))
    return max(signatures) if signatures else ""


def _date_before(left: str, right: str) -> bool:
    try:
        return bool(left and right and date.fromisoformat(left) < date.fromisoformat(right))
    except ValueError:
        return False


def _first_clause_index(text: str) -> int:
    match = re.search(r"\bCL[\u00c1A]USULA\b", text, flags=re.IGNORECASE)
    return match.start() if match else -1


def _publication_context(text: str, token_start: int) -> str:
    start = max(0, token_start - 260)
    end = min(len(text), token_start + 420)
    return text[start:end]


def _publication_rejection_reason(
    *,
    text: str,
    token_start: int,
    publication_date: str,
    data_assinatura: str,
) -> str:
    context = _publication_context(text, token_start)
    normalized_context = _normalize_text(context)
    first_clause = _first_clause_index(text)
    is_preamble = first_clause >= 0 and token_start < first_clause
    has_publication_marker = any(
        marker in normalized_context
        for marker in ("publicad", "publicacao", "dou", "diario oficial")
    )
    has_nomination_marker = any(marker in normalized_context for marker in NOMINATION_PUBLICATION_MARKERS)
    if is_preamble and has_publication_marker and has_nomination_marker:
        return "data_publicacao_descartada_preambulo_nomeacao"
    if _date_before(publication_date, data_assinatura):
        return "data_publicacao_descartada_anterior_assinatura"
    if not any(marker in normalized_context for marker in PUBLICATION_CONTEXT_MARKERS):
        return "data_publicacao_descartada_contexto_incompativel"
    return ""


def _extract_data_publicacao_info(snapshot: Dict[str, Any], data_assinatura: str = "") -> Dict[str, str]:
    text = _prepare_text(str(snapshot.get("text", "") or ""))
    if not text:
        return {"data_publicacao": "", "warning": ""}
    patterns = (
        rf"(?:publicad[oa]|publicacao|publica[cç][aã]o)[^\n. ]*(?:[^\n.]{{0,180}}?){DATE_PATTERN}",
        rf"(?:diario oficial da uniao|dou)[^\n. ]*(?:[^\n.]{{0,180}}?){DATE_PATTERN}",
        rf"{DATE_PATTERN}[^\n.]{{0,120}}?(?:diario oficial da uniao|dou)",
    )
    candidates: List[Tuple[str, int, str]] = []
    rejected_reasons: List[str] = []
    for pattern in patterns:
        for match in re.finditer(pattern, text, flags=re.IGNORECASE):
            token = match.group(1)
            iso = _normalize_date_token(token)
            if iso:
                candidates.append((iso, match.start(1), token))
    for publication_date, token_start, _ in sorted(candidates, key=lambda item: item[0]):
        rejection = _publication_rejection_reason(
            text=text,
            token_start=token_start,
            publication_date=publication_date,
            data_assinatura=data_assinatura,
        )
        if rejection:
            rejected_reasons.append(rejection)
            continue
        return {"data_publicacao": publication_date, "warning": ""}
    return {"data_publicacao": "", "warning": "; ".join(_dedupe(rejected_reasons))}


def _extract_data_publicacao(snapshot: Dict[str, Any], data_assinatura: str = "") -> str:
    return _extract_data_publicacao_info(snapshot, data_assinatura=data_assinatura)["data_publicacao"]


def _extract_preamble(text: str) -> str:
    prepared = _prepare_text(text)
    if not prepared:
        return ""
    stop = re.search(r"\bCL[\u00c1A]USULA\b", prepared, flags=re.IGNORECASE)
    if stop:
        return prepared[: stop.start()].strip()
    return prepared[:OPENING_SCAN_CHARS].strip()


def _extract_focus_window(text: str, patterns: Tuple[str, ...], window_chars: int = SECTION_WINDOW_CHARS) -> str:
    prepared = _prepare_text(text)
    if not prepared:
        return ""
    for pattern in patterns:
        match = re.search(pattern, prepared, flags=re.IGNORECASE)
        if match:
            return prepared[match.start() : match.start() + window_chars].strip()
    return ""


def _extract_section(text: str, heading_patterns: Tuple[str, ...]) -> str:
    prepared = _prepare_text(text)
    if not prepared:
        return ""
    for heading_pattern in heading_patterns:
        match = re.search(heading_pattern, prepared, flags=re.IGNORECASE)
        if not match:
            continue
        tail = prepared[match.end() :]
        stop = re.search(SECTION_STOP_PATTERN, tail, flags=re.IGNORECASE)
        return tail[: stop.start()].strip() if stop else tail.strip()
    return ""


def _clean_clause_value(value: str) -> str:
    cleaned = _trim_noise(value)
    cleaned = re.split(r"\bSubcl[a\u00e1]usula\b", cleaned, maxsplit=1, flags=re.IGNORECASE)[0]
    cleaned = re.sub(r"^[\s\-:.;]+", "", cleaned)
    return _clean_spaces(cleaned)


ACT_NUMBER_VALUE_PATTERN = (
    r"(?:\d{1,4}\s*/\s*\d{2,4}"
    r"|\d{1,4}-\d{4}(?:/[a-z0-9.-]+)+)"
)
ACT_NUMBER_MARKER_PATTERN = r"(?:\bact\b|\bacordo de cooperacao tecnica\b|\bacordo de cooperacao\b)"
ACT_NUMBER_LABEL_PATTERN = r"(?:n\s*(?:o|\.|umero)|numero)"


def _numero_comparison_key(value: str) -> str:
    normalized = _normalize_text(value).replace(" ", "")
    match = re.fullmatch(r"0*(\d+)/(0*\d+)", normalized)
    if match:
        return f"{int(match.group(1))}/{int(match.group(2))}"
    return normalized


def _numero_evidence(
    *, value: str, source_type: str, evidence: str, rule_id: str, confidence: str, priority: int
) -> Dict[str, Any]:
    return {
        "value": _clean_spaces(value).rstrip(".,;:"),
        "source_type": source_type,
        "evidence": _clean_spaces(evidence)[:300],
        "rule_id": rule_id,
        "confidence": confidence,
        "priority": priority,
    }


def _collect_numero_from_source(
    source: str,
    *,
    source_type: str,
    confidence: str,
    priority: int,
    rule_prefix: str,
    contextual: bool = False,
) -> List[Dict[str, Any]]:
    evidences: List[Dict[str, Any]] = []
    prepared = _prepare_text(source)
    if not prepared:
        return evidences
    chunks = prepared.splitlines() if contextual else [prepared]
    marker = rf"^(?:(?:sei(?:/[^ ]+)?\s+-\s+(?:\d+\s+-\s+)?)|outros\s+)?{ACT_NUMBER_MARKER_PATTERN}"
    number = rf"({ACT_NUMBER_VALUE_PATTERN})(?![\w/-]|\.\d)"
    direct_pattern = rf"{marker}\s*(?:{ACT_NUMBER_LABEL_PATTERN})?\s*[:.\-]?\s*{number}"
    contextual_pattern = rf"{marker}\s*/\s*(?!processo\b)[^();:]{{1,160}}?{ACT_NUMBER_LABEL_PATTERN}\s*[:.\-]?\s*{number}"
    placeholder_pattern = rf"{marker}\s*(?:{ACT_NUMBER_LABEL_PATTERN})?\s*[:.\-]?\s*((?:x+/20xx|x+[/.-]?x+|s\s*/\s*n(?:umero|o)?))"
    for chunk in chunks:
        normalized = _normalize_text(chunk)
        if not normalized:
            continue
        patterns = [(f"{rule_prefix}.adjacent", direct_pattern)]
        if contextual:
            patterns.append((f"{rule_prefix}.contextual", contextual_pattern))
        patterns.append((f"{rule_prefix}.placeholder", placeholder_pattern))
        for rule_id, pattern in patterns:
            for match in re.finditer(pattern, normalized, flags=re.IGNORECASE):
                evidence = _numero_evidence(
                    value=match.group(1),
                    source_type=source_type,
                    evidence=chunk,
                    rule_id=rule_id,
                    confidence=confidence,
                    priority=priority,
                )
                if not any(
                    item["rule_id"] == evidence["rule_id"]
                    and _numero_comparison_key(item["value"]) == _numero_comparison_key(evidence["value"])
                    for item in evidences
                ):
                    evidences.append(evidence)
    return evidences


def _extract_numero_acordo(snapshot: Dict[str, Any], collection: Dict[str, Any]) -> Dict[str, Any]:
    evidences: List[Dict[str, Any]] = []
    evidences.extend(
        _collect_numero_from_source(
            _extract_preamble(_trim_noise(str(snapshot.get("text", "") or "")))[:HEADER_SCAN_CHARS],
            source_type=SOURCE_DOCUMENT_TEXT,
            confidence=CONFIDENCE_HIGH,
            priority=300,
            rule_prefix="act.numero.header",
            contextual=True,
        )
    )
    evidences.extend(
        _collect_numero_from_source(
            str(collection.get("chosen_documento", "") or ""),
            source_type=SOURCE_DOCUMENT_TITLE,
            confidence=CONFIDENCE_MEDIUM,
            priority=200,
            rule_prefix="act.numero.selected_title",
        )
    )
    evidences.extend(
        _collect_numero_from_source(
            str(snapshot.get("title", "") or ""),
            source_type=SOURCE_DOCUMENT_METADATA,
            confidence=CONFIDENCE_MEDIUM,
            priority=100,
            rule_prefix="act.numero.snapshot_title",
        )
    )
    valid = [item for item in evidences if not _is_placeholder_numero_acordo(str(item.get("value", "")))]
    if not valid:
        return {"value": "", "field_source": "", "source_type": SOURCE_MISSING, "confidence": CONFIDENCE_LOW, "evidence": "", "warning": "numero_placeholder" if evidences else "", "evidences": evidences}
    chosen = max(valid, key=lambda item: int(item["priority"]))
    chosen_key = _numero_comparison_key(chosen["value"])
    conflicts = [item for item in valid if _numero_comparison_key(item["value"]) != chosen_key]
    if any(item["priority"] == chosen["priority"] for item in conflicts):
        return {
            "value": "", "field_source": "act.numero.conflict", "source_type": SOURCE_MISSING,
            "confidence": CONFIDENCE_LOW, "evidence": "", "warning": "numero_acordo_conflict: same_priority",
            "evidences": evidences, "state": FieldState.CONFLICT.value,
        }
    warning = ""
    if conflicts:
        details = ", ".join(f"{item['source_type']}={item['value']}" for item in conflicts)
        warning = f"numero_acordo_conflict: selected={chosen['source_type']}={chosen['value']}; alternatives={details}"
    return {
        "value": chosen["value"],
        "field_source": chosen["rule_id"],
        "source_type": chosen["source_type"],
        "confidence": chosen["confidence"],
        "evidence": chosen["evidence"],
        "warning": warning,
        "evidences": evidences,
    }


def _is_placeholder_numero_acordo(value: str) -> bool:
    normalized = _normalize_text(value).replace(" ", "")
    if not normalized:
        return False
    if re.fullmatch(r"x+[/.-]?(?:x+|\d*x+\d*)", normalized):
        return True
    if re.fullmatch(r"s[/.-]?n(?:o|umero)?", normalized):
        return True
    return any(marker in normalized for marker in ("semnumero", "semnumeracao", "xxxxx", "xx/20xx"))


def _extract_document_process(snapshot: Dict[str, Any]) -> str:
    processes = _extract_document_processes(snapshot)
    return processes[0] if processes else ""


def _extract_explicit_period(prepared: str) -> Tuple[str, str]:
    match = re.search(
        rf"(?:de|entre)\s+{DATE_PATTERN}\s+(?:a|ate|at[e\u00e9]|-)\s+{DATE_PATTERN}",
        prepared,
        flags=re.IGNORECASE,
    )
    if not match:
        return ("", "")
    start_iso = _normalize_date_token(match.group(1))
    end_iso = _normalize_date_token(match.group(2))
    return (start_iso, end_iso) if start_iso and end_iso else ("", "")


def _extract_first_date_after_marker(prepared: str, marker: str) -> str:
    match = re.search(rf"{re.escape(marker)}.{{0,160}}?{DATE_PATTERN}", prepared, flags=re.IGNORECASE | re.DOTALL)
    return _normalize_date_token(match.group(1)) if match else ""


def _extract_vigencia_raw(snapshot: Dict[str, Any]) -> str:
    text = str(snapshot.get("text", "") or "")
    section = _extract_section(
        text,
        (
            r"(?:\d+\s*[.)-]\s*)?CL[\u00c1A]USULA\s+(?:NONA|S[\u00c9E]TIMA|OITAVA|QUINTA|D[\u00c9E]CIMA(?:\s+\w+)*)\s*[-â€“â€”]?\s*(?:DO\s+)?PRAZO(?:\s+E\s+VIG[\u00caE]NCIA)?",
            r"(?:\d+\s*[.)-]\s*)?CL[\u00c1A]USULA\s+.*?\s*[-â€“â€”]?\s*(?:DA|DO)\s+VIG[\u00caE]NCIA",
            r"\bPRAZO\s+E\s+VIG[\u00caE]NCIA\b",
            r"\bPRAZO\s+DE\s+VIG[\u00caE]NCIA\b",
            r"\bVIG[\u00caE]NCIA\b\s*:",
        ),
    )
    if not section:
        section = _extract_focus_window(
            text,
            (
                r"\bPRAZO\s+DE\s+VIG[\u00caE]NCIA\b",
                r"\bPRAZO\s+E\s+VIG[\u00caE]NCIA\b",
                r"\bVIG[\u00caE]NCIA\b",
            ),
        )
    return _clean_clause_value(section) if section else ""


def resolve_act_vigencia(
    vigencia_raw: str,
    data_assinatura: str = "",
    data_publicacao: str = "",
    outras_datas: Optional[Iterable[str]] = None,
) -> Dict[str, str]:
    prepared = _prepare_text(vigencia_raw or "")
    normalized = _normalize_text(prepared)
    result = {
        "vigencia_inicio": "",
        "vigencia_fim": "",
        "field_source_vigencia": "",
        "warning": "",
        "amount": "",
        "unit": "",
        "anchor": "",
    }
    if not normalized:
        return result

    explicit_start, explicit_end = _extract_explicit_period(prepared)
    if explicit_start and explicit_end:
        return {
            **result,
            "vigencia_inicio": explicit_start,
            "vigencia_fim": explicit_end,
            "field_source_vigencia": "clausula_vigencia_periodo_explicito",
            "anchor": "data_explicita",
        }

    duration = re.search(r"(\d{1,3})\s*(?:\([^)]+\))?\s+(mes(?:es)?|anos?)", normalized, flags=re.IGNORECASE)
    if duration:
        result["amount"] = duration.group(1)
        result["unit"] = duration.group(2)

    start_match = re.search(
        rf"(?:a partir de|a contar de|contados? de|contado da)\s+{DATE_PATTERN}",
        prepared,
        flags=re.IGNORECASE,
    )
    if start_match:
        start_iso = _normalize_date_token(start_match.group(1))
        if start_iso:
            return {
                **result,
                "vigencia_inicio": start_iso,
                "vigencia_fim": _add_duration(start_iso, result["amount"], result["unit"]) if duration else "",
                "field_source_vigencia": "clausula_vigencia_data_inicial_explicita",
                "anchor": "data_explicita",
            }

    if "assinatura" in normalized:
        result["anchor"] = "assinatura"
        source = "clausula_vigencia_ultima_assinatura" if "ultima assinatura" in normalized else "clausula_vigencia_assinatura"
        if not data_assinatura:
            return {**result, "warning": "vigencia_dependente_assinatura_sem_data"}
        return {
            **result,
            "vigencia_inicio": data_assinatura,
            "vigencia_fim": _add_duration(data_assinatura, result["amount"], result["unit"]) if duration else "",
            "field_source_vigencia": source,
        }

    if "publicacao" in normalized or "diario oficial" in normalized or re.search(r"\bdou\b", normalized):
        result["anchor"] = "publicacao"
        if not data_publicacao:
            data_publicacao = _extract_first_date_after_marker(prepared, "publicacao")
        if not data_publicacao:
            return {**result, "warning": "vigencia_dependente_publicacao_sem_data"}
        if _date_before(data_publicacao, data_assinatura):
            return {
                **result,
                "warning": "vigencia_dependente_publicacao_sem_data; data_publicacao_descartada_anterior_assinatura",
            }
        return {
            **result,
            "vigencia_inicio": data_publicacao,
            "vigencia_fim": _add_duration(data_publicacao, result["amount"], result["unit"]) if duration else "",
            "field_source_vigencia": "clausula_vigencia_publicacao",
        }

    normalized_other_dates = [_normalize_date_token(value) for value in (outras_datas or [])]
    normalized_other_dates = [value for value in normalized_other_dates if value]
    if duration and len(normalized_other_dates) == 1:
        start_iso = normalized_other_dates[0]
        return {
            **result,
            "vigencia_inicio": start_iso,
            "vigencia_fim": _add_duration(start_iso, result["amount"], result["unit"]),
            "field_source_vigencia": "clausula_vigencia_data_contextual",
            "anchor": "data_contextual",
        }

    return result


def _extract_vigencia_legacy(snapshot: Dict[str, Any]) -> Tuple[str, str, str, str]:
    text = str(snapshot.get("text", "") or "")
    section = _extract_section(
        text,
        (
            r"(?:\d+\s*[.)-]\s*)?CL[\u00c1A]USULA\s+(?:NONA|S[\u00c9E]TIMA|OITAVA|QUINTA|D[\u00c9E]CIMA(?:\s+\w+)*)\s*[-–—]?\s*(?:DO\s+)?PRAZO(?:\s+E\s+VIG[\u00caE]NCIA)?",
            r"(?:\d+\s*[.)-]\s*)?CL[\u00c1A]USULA\s+.*?\s*[-–—]?\s*(?:DA|DO)\s+VIG[\u00caE]NCIA",
            r"\bPRAZO\s+E\s+VIG[\u00caE]NCIA\b",
            r"\bPRAZO\s+DE\s+VIG[\u00caE]NCIA\b",
            r"\bVIG[\u00caE]NCIA\b\s*:",
        ),
    )
    if not section:
        section = _extract_focus_window(
            text,
            (
                r"\bPRAZO\s+DE\s+VIG[\u00caE]NCIA\b",
                r"\bPRAZO\s+E\s+VIG[\u00caE]NCIA\b",
                r"\bVIG[\u00caE]NCIA\b",
            ),
        )
        if not section:
            return ("", "", "", "")

    prepared = _prepare_text(section)
    explicit_start, explicit_end = _extract_explicit_period(prepared)
    if explicit_start and explicit_end:
        return (explicit_start, explicit_end, "clausula_vigencia_periodo_explicito", "")

    normalized = _normalize_text(prepared)
    duration = re.search(r"(\d{1,3})\s*(?:\([^)]+\))?\s+(mes(?:es)?|anos?)", normalized, flags=re.IGNORECASE)

    start_match = re.search(
        rf"(?:a partir de|a contar de|contados? de|contado da)\s+{DATE_PATTERN}",
        prepared,
        flags=re.IGNORECASE,
    )
    if start_match:
        start_iso = _normalize_date_token(start_match.group(1))
        if not start_iso:
            return ("", "", "", "")
        if duration:
            end_iso = _add_duration(start_iso, duration.group(1), duration.group(2))
            return (start_iso, end_iso, "clausula_vigencia_data_inicial_explicita", "")
        return (start_iso, "", "clausula_vigencia_data_inicial_explicita", "")

    if "assinatura" in normalized:
        signatures = _extract_signature_dates(text)
        start_iso = max(signatures) if signatures else ""
        if not start_iso:
            return ("", "", "", "vigencia_dependente_assinatura_sem_data")
        if duration:
            end_iso = _add_duration(start_iso, duration.group(1), duration.group(2))
            source = "clausula_vigencia_ultima_assinatura" if "ultima assinatura" in normalized else "clausula_vigencia_assinatura"
            return (start_iso, end_iso, source, "")
        source = "clausula_vigencia_ultima_assinatura" if "ultima assinatura" in normalized else "clausula_vigencia_assinatura"
        return (start_iso, "", source, "")

    if "publicacao" in normalized:
        publication_date = _extract_first_date_after_marker(prepared, "publicacao")
        if not publication_date:
            return ("", "", "", "vigencia_dependente_publicacao_sem_data")
        signatures = _extract_signature_dates(text)
        signature_date = max(signatures) if signatures else ""
        if _date_before(publication_date, signature_date):
            return (
                "",
                "",
                "",
                "vigencia_dependente_publicacao_sem_data; data_publicacao_descartada_anterior_assinatura",
            )
        if duration:
            end_iso = _add_duration(publication_date, duration.group(1), duration.group(2))
            return (publication_date, end_iso, "clausula_vigencia_publicacao_explicita", "")
        return (publication_date, "", "clausula_vigencia_publicacao_explicita", "")

    return ("", "", "", "")


def _extract_vigencia(snapshot: Dict[str, Any]) -> Tuple[str, str, str, str]:
    raw = _extract_vigencia_raw(snapshot)
    data_assinatura = _extract_data_assinatura(snapshot)
    resolved = resolve_act_vigencia(
        raw,
        data_assinatura=data_assinatura,
        data_publicacao=_extract_data_publicacao(snapshot, data_assinatura=data_assinatura),
        outras_datas=_extract_signature_dates(str(snapshot.get("text", "") or "")),
    )
    return (
        resolved["vigencia_inicio"],
        resolved["vigencia_fim"],
        resolved["field_source_vigencia"],
        resolved["warning"],
    )


def _extract_vigencia_rule(snapshot: Dict[str, Any]) -> Dict[str, str]:
    text = str(snapshot.get("text", "") or "")
    section = _extract_section(
        text,
        (
            r"(?:\d+\s*[.)-]\s*)?CL[\u00c1A]USULA\s+(?:NONA|S[\u00c9E]TIMA|OITAVA|QUINTA|D[\u00c9E]CIMA(?:\s+\w+)*)\s*[-–—]?\s*(?:DO\s+)?PRAZO(?:\s+E\s+VIG[\u00caE]NCIA)?",
            r"(?:\d+\s*[.)-]\s*)?CL[\u00c1A]USULA\s+.*?\s*[-–—]?\s*(?:DA|DO)\s+VIG[\u00caE]NCIA",
            r"\bPRAZO\s+E\s+VIG[\u00caE]NCIA\b",
            r"\bPRAZO\s+DE\s+VIG[\u00caE]NCIA\b",
            r"\bVIG[\u00caE]NCIA\b\s*:",
        ),
    )
    if not section:
        section = _extract_focus_window(
            text,
            (
                r"\bPRAZO\s+DE\s+VIG[\u00caE]NCIA\b",
                r"\bPRAZO\s+E\s+VIG[\u00caE]NCIA\b",
                r"\bVIG[\u00caE]NCIA\b",
            ),
        )
    normalized = _normalize_text(section)
    if not normalized:
        return {"amount": "", "unit": "", "anchor": ""}

    duration = re.search(r"(\d{1,3})\s*(?:\([^)]+\))?\s+(mes(?:es)?|anos?)", normalized, flags=re.IGNORECASE)
    anchor = ""
    if "publicacao" in normalized:
        anchor = "publicacao"
    elif "assinatura" in normalized:
        anchor = "assinatura"
    elif re.search(r"\ba partir de\b|\ba contar de\b", normalized):
        anchor = "data_explicita"
    return {
        "amount": duration.group(1) if duration else "",
        "unit": duration.group(2) if duration else "",
        "anchor": anchor,
    }


def _looks_like_internal_orgao(value: str) -> bool:
    normalized = _normalize_text(value)
    return any(
        marker in normalized
        for marker in (
            "ministerio da defesa",
            "centro gestor e operacional do sistema de protecao da amazonia",
            "censipam",
            "uniao",
        )
    )


def _clean_party_candidate(value: str) -> str:
    candidate = _clean_spaces(value)
    candidate = re.sub(r"^(?:e\s+)?(?:a|o|as|os)\s+", "", candidate, flags=re.IGNORECASE)
    for pattern in (
        r",?\s+por\s+(?:interm[eé]dio|meio)\s+d[aoe]\s+.*$",
        r",\s+neste\s+ato.*$",
        r",\s+doravante.*$",
        r",\s+com\s+sede.*$",
        r",\s*inscrit[oa].*$",
        r",\s+qualificad[oa].*$",
        r",\s+portador(?:a)?\s+.*$",
    ):
        candidate = re.sub(pattern, "", candidate, flags=re.IGNORECASE)
    candidate = re.sub(r"\s*\([^)]*\)", "", candidate)
    return candidate.strip(" ,.;:-")


def _split_orgao_candidate(value: str) -> Dict[str, str]:
    prepared = _clean_spaces(_prepare_text(value))
    intermediary = ""
    split = re.search(
        r"\bpor\s+(?:interm[eé]dio|meio)\s+d[aoe]\s+(.+)$",
        prepared,
        flags=re.IGNORECASE,
    )
    if split:
        intermediary = _clean_party_candidate(split.group(1))
        prepared = prepared[:split.start()].rstrip(" ,")
    cleaned = _clean_party_candidate(prepared)
    name = cleaned
    sigla = ""
    paren_sigla = re.search(r"\(([A-Z0-9]{2,}(?:/[A-Z0-9]{2,})?)\)\s*$", prepared)
    if paren_sigla:
        sigla = paren_sigla.group(1)
        name = _clean_party_candidate(prepared[: paren_sigla.start()])
        cleaned = f"{name} - {sigla}" if name else sigla
    sigla_match = re.search(r"\s[-–—]\s*([A-Z0-9]{2,}(?:/[A-Z0-9]{2,})?)\s*$", cleaned)
    if sigla_match and not sigla:
        sigla = sigla_match.group(1)
        name = cleaned[: sigla_match.start()].strip(" -–—")
    return {
        "orgao_convenente": cleaned,
        "orgao_convenente_nome": name,
        "orgao_convenente_sigla": sigla,
        "orgao_intermediario": intermediary,
    }


def _extract_orgao_intermediario(snapshot: Dict[str, Any], counterparty_name: str) -> str:
    preamble = _extract_preamble(str(snapshot.get("text", "") or ""))
    if not preamble or not counterparty_name:
        return ""
    party = re.escape(counterparty_name)
    # Work within each qualification paragraph so an intermediate body remains attached to its own party.
    candidates = {}
    qualifications = {}
    for paragraph in re.split(r"\n\s*\n", _prepare_text(preamble)):
        line = _clean_spaces(paragraph)
        match = re.search(
            rf"\b{party}(?:\s*(?:\([^)]*\)|[-–—]\s*[A-Z0-9]{{2,}}))?\s*,?\s+"
            r"por\s+(?:interm[eé]dio|meio)\s+d[aoe]\s+(.+?)(?=,|;|\.\s|$)",
            line, flags=re.IGNORECASE,
        )
        if match:
            candidate = _split_orgao_candidate(match[1])["orgao_convenente"]
            if _has_content(candidate, min_alpha=4) and not _looks_like_internal_orgao(candidate):
                candidates.setdefault(_party_key(candidate), candidate)
                if re.match(rf"^(?:(?:a|o|as|os)\s+)?{party}\b", line, re.IGNORECASE):
                    qualifications.setdefault(_party_key(candidate), candidate)
    candidates = qualifications or candidates
    return next(iter(candidates.values())) if len(candidates) == 1 else ""


def _extract_orgao_convenente_legacy(snapshot: Dict[str, Any]) -> Tuple[str, str]:
    preamble = _extract_preamble(str(snapshot.get("text", "") or ""))
    if not preamble:
        return ("", "")

    for pattern in (
        r"que entre si celebram\s+a\s+uniao,\s+por\s+interm[eé]dio\s+do\s+(.+?)(?:,\s*|\s+)e\s+o\s+ministerio\s+da\s+defesa",
        r"que entre si celebram.*?censipam\s+e\s+(?:a|o|as|os)\s+(.+?)(?:,\s+para os fins que especifica|,\s+doravante|,\s+neste ato)",
        r"que entre si celebram\s+(?:a|o|as|os)\s+(.+?)(?:,\s*|\s+)e\s+(?:o|a)\s+(?:centro gestor e operacional do sistema de protecao da amazonia|censipam)",
    ):
        match = re.search(pattern, preamble, flags=re.IGNORECASE | re.DOTALL)
        if not match:
            continue
        candidate = _clean_party_candidate(match.group(1))
        if _has_content(candidate, min_alpha=4) and not _looks_like_internal_orgao(candidate):
            return (candidate, "preambulo_qualificacao_partes")

    for paragraph in re.split(r"\n\s*\n", _prepare_text(preamble)):
        snippet = _clean_spaces(paragraph[:900])
        if not snippet:
            continue
        for pattern in (
            r"^(?:a|o)\s+(.+?)(?:,\s+com\s+sede|,\s*inscrit[oa]|,\s+neste\s+ato|,\s+doravante)",
            r"^(?:a|o)\s+(.+?)(?:\s+com\s+sede|\s*inscrit[oa])",
        ):
            match = re.search(pattern, snippet, flags=re.IGNORECASE)
            if not match:
                continue
            candidate = _split_orgao_candidate(match.group(1))["orgao_convenente"]
            if _has_content(candidate, min_alpha=4) and not _looks_like_internal_orgao(candidate):
                return (_clean_spaces(match.group(1)), "preambulo_paragrafo_partes")

    normalized_preamble = _normalize_text(preamble)
    for pattern in (
        r"que entre si celebram\s+a\s+uniao,\s+por\s+intermedio\s+do\s+(.+?)(?:,\s*|\s+)e\s+o\s+ministerio\s+da\s+defesa",
        r"que entre si celebram.*?censipam\s+e\s+(?:a|o|as|os)\s+(.+?)(?:,\s+para os fins que especifica|,\s+doravante|,\s+neste ato)",
        r"que entre si celebram\s+(?:a|o|as|os)\s+(.+?)(?:,\s*|\s+)e\s+(?:o|a)\s+(?:centro gestor e operacional do sistema de protecao da amazonia|censipam)",
    ):
        match = re.search(pattern, normalized_preamble, flags=re.IGNORECASE | re.DOTALL)
        if not match:
            continue
        candidate = _clean_party_candidate(match.group(1))
        if _has_content(candidate, min_alpha=4) and not _looks_like_internal_orgao(candidate):
            return (candidate, "preambulo_normalizado_partes")

    for source in (preamble, normalized_preamble):
        match = re.search(
            r"\bcensipam\s+e\s+(?:a|o|as|os)\s+(.+?)(?:\s+para os fins que especifica|\.|\n|$)",
            source,
            flags=re.IGNORECASE | re.DOTALL,
        )
        if match:
            candidate = _clean_party_candidate(match.group(1))
            if _has_content(candidate, min_alpha=4) and not _looks_like_internal_orgao(candidate):
                return (candidate, "preambulo_partes_fallback")

    return ("", "")


_PARTY_CONFIDENCE_SCORE = {
    CONFIDENCE_HIGH: 3,
    CONFIDENCE_MEDIUM: 2,
    CONFIDENCE_LOW: 1,
}

_NON_PARTY_ROLE_PATTERNS = (
    ("interveniente", r"\binterveniente\b"),
    ("anuente", r"\banuente\b"),
    ("beneficiario", r"\bbenefici[aá]ri[oa]\b"),
    ("executor", r"\bexecutor(?:a)?\b"),
)


def _party_key(value: str) -> str:
    normalized = _normalize_text(_clean_party_candidate(value))
    normalized = re.sub(r"\bpara\s+os\s+fins.*$", "", normalized)
    normalized = re.sub(r"\b(?:a|o|as|os)\b", " ", normalized)
    return re.sub(r"[^a-z0-9]+", " ", normalized).strip()


def _party_sigla(value: str) -> str:
    prepared = _clean_spaces(_prepare_text(value))
    match = re.search(
        r"(?:\(([A-Z0-9]{2,}(?:/[A-Z0-9]{2,})?)\)|[-–—]\s*([A-Z0-9]{2,}(?:/[A-Z0-9]{2,})?)|doravante\s+denominad[oa]\s+([A-Z0-9]{2,}))\s*$",
        prepared,
        flags=re.IGNORECASE,
    )
    return next((group.upper() for group in match.groups() if group), "") if match else ""


def _candidate_role(evidence: str, default: str = "participe_direto") -> str:
    normalized = _normalize_text(evidence)
    for role, pattern in _NON_PARTY_ROLE_PATTERNS:
        if re.search(pattern, normalized, flags=re.IGNORECASE):
            return role
    return default


def _make_party_candidate(
    value: str,
    *,
    role: str,
    zone: str,
    evidence: str,
    position: int,
    confidence: str,
    source_rule: str,
) -> Optional[Dict[str, Any]]:
    raw_value = _clean_spaces(value)
    parts = _split_orgao_candidate(raw_value)
    cleaned = parts.get("orgao_convenente", "")
    if not _has_content(cleaned, min_alpha=4):
        return None
    resolved_role = "parte_interna" if _looks_like_internal_orgao(cleaned) else role
    return {
        "name": parts.get("orgao_convenente_nome", "") or cleaned,
        "sigla": parts.get("orgao_convenente_sigla", "") or _party_sigla(raw_value),
        "raw_name": raw_value,
        "normalized_value": cleaned,
        "role": resolved_role,
        "zone": zone,
        "evidence": _clean_spaces(evidence)[:700],
        "position": max(position, 0),
        "confidence": confidence,
        "institutional_link": bool(parts.get("orgao_convenente_nome") and (parts.get("orgao_convenente_sigla") or _party_sigla(raw_value))),
        "source_rule": source_rule,
        "rejection_reason": "parte_interna" if resolved_role == "parte_interna" else "",
    }


def _extract_party_candidates(snapshot: Dict[str, Any]) -> Dict[str, Any]:
    text = str(snapshot.get("text", "") or "")
    prepared = _prepare_text(text)
    preamble = _extract_preamble(text)
    candidates: List[Dict[str, Any]] = []

    def add(value: str, role: str, zone: str, evidence: str, confidence: str, rule: str) -> None:
        candidate = _make_party_candidate(
            value,
            role=role,
            zone=zone,
            evidence=evidence,
            position=prepared.lower().find(_prepare_text(value).lower()),
            confidence=confidence,
            source_rule=rule,
        )
        if candidate:
            candidates.append(candidate)

    # Preserve the proven patterns as a compatibility candidate while richer
    # qualification evidence is collected below.
    legacy_value, legacy_source = _extract_orgao_convenente_legacy(snapshot)
    if legacy_value:
        confidence = CONFIDENCE_HIGH if legacy_source == "preambulo_paragrafo_partes" else CONFIDENCE_MEDIUM
        add(legacy_value, "participe_direto", "formula_celebratoria", legacy_value, confidence, legacy_source)

    opening = _prepare_text(preamble or prepared[:OPENING_SCAN_CHARS])
    for paragraph in re.split(r"\n\s*\n", opening):
        qualification = re.match(
            r"^(?:[AaOo]\s+)?([^,.;]{4,145}\([A-Z0-9]{2,}\)),?\s+por\s+(?:interm[eé]dio|meio)\b",
            _clean_spaces(paragraph),
        )
        if qualification:
            add(qualification[1], _candidate_role(paragraph), "qualificacao_inicial", qualification[0],
                CONFIDENCE_HIGH, "act.partes.qualificacao_com_intermediario")
    internal = re.search(
        r"\bcentro\s+gestor\s+e\s+operacional\s+do\s+sistema\s+de\s+prote[cç][aã]o\s+da\s+amaz[oôó]nia"
        r"(?:\s*(?:\(CENSIPAM\)|[-–—]\s*CENSIPAM))?|\bCENSIPAM\b",
        opening, flags=re.IGNORECASE,
    )
    opening_normalized = _normalize_text(opening)
    if internal:
        add(
            internal[0],
            "parte_interna",
            "qualificacao_inicial",
            internal[0],
            CONFIDENCE_HIGH,
            "act.partes.interna_censipam",
        )

    for table in snapshot.get("tables", []) or []:
        rows = table.get("rows", []) if isinstance(table, dict) else []
        for row in rows:
            cells = [_clean_spaces(str(cell or "")) for cell in row] if isinstance(row, list) else []
            for index, cell in enumerate(cells):
                label = _normalize_text(cell)
                if len(label) > 60 or not re.fullmatch(
                    r"(?:(?:identificacao|qualificacao)\s+d[oa]s?\s+)?(?:participe|parte)\s*(?:1|2|3|i{1,3})?\s*:??",
                    label,
                ):
                    continue
                value = cells[index + 1] if index + 1 < len(cells) else re.sub(r"^.*?[:\-–—]\s*", "", cell)
                add(value, _candidate_role(cell), "tabela_identificacao", " | ".join(cells), CONFIDENCE_HIGH, "act.partes.tabela_identificacao")

    # Formula celebratoria: tolerate an omitted article and either ordering of
    # CENSIPAM and the counterparty. The delimiter prevents body text capture.
    after_internal_patterns = (
        (opening, r"\bcensipam\s*,?\s+e\s+(?:(?:a|o|as|os)\s+)?(.+?)(?=(?:,\s*|\s+)(?:para\s+os\s+fins|doravante|neste\s+ato|por\s+(?:meio|interm[eé]dio))|\.\s|$)"),
        (opening_normalized, r"\bcentro\s+gestor\s+e\s+operacional\s+do\s+sistema\s+de\s+protecao\s+da\s+amazonia\s*[-–—]?\s*censipam\s*,?\s+e\s+(?:(?:a|o|as|os)\s+)?(.+?)(?=(?:,\s*|\s+)(?:para\s+os\s+fins|doravante|neste\s+ato|por\s+(?:meio|intermedio))|\.\s|$)"),
    )
    for source, pattern in after_internal_patterns:
        match = re.search(pattern, source, flags=re.IGNORECASE | re.DOTALL)
        if match:
            add(match.group(1), "participe_direto", "formula_celebratoria", match.group(0), CONFIDENCE_MEDIUM, "act.partes.formula_celebratoria")

    before_internal = re.search(
        r"que\s+entre\s+si\s+celebram\s+(?:(?:a|o|as|os)\s+)?(.+?)\s*,?\s+e\s+(?:(?:a|o)\s+)?(?:centro\s+gestor\s+e\s+operacional\s+do\s+sistema\s+de\s+protecao\s+da\s+amazonia|censipam)",
        opening_normalized,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if before_internal:
        add(before_internal.group(1), "participe_direto", "formula_celebratoria", before_internal.group(0), CONFIDENCE_MEDIUM, "act.partes.formula_invertida")

    # Qualification blocks bind full institutional names to their declared
    # acronym. They outrank a bare celebratory formula.
    qualification_pattern = re.compile(
        r"(?:(?:^|[.;:]\s+|,\s+e\s+)(?:a|o|as|os)?\s*)"
        r"([A-ZÀ-Ý][A-ZÀ-Ý0-9 /&.\-–—\r\n]{5,180}?)"
        r",\s*doravante\s+denominad[oa]\s+(?:(?:como|simplesmente)\s+)?([A-Z0-9]{2,})\b",
        flags=re.IGNORECASE | re.MULTILINE,
    )
    for match in qualification_pattern.finditer(opening):
        name = _clean_party_candidate(match.group(1))
        value = f"{name} - {match.group(2).upper()}"
        add(value, "participe_direto", "qualificacao_inicial", match.group(0), CONFIDENCE_HIGH, "act.partes.qualificacao_doravante")

    obligations_pattern = re.compile(
        r"\b(?:o|a)?\s*censipam\s+e\s+(?:(?:a|o|as|os)\s+)?([^.;:]{4,180}?)\s+(?:ficam|ficarao|obrigam-se)\s+(?:obrigad[oa]s?|a\s+)",
        flags=re.IGNORECASE,
    )
    body_without_object = re.sub(
        r"CL[ÁA]USULA\s+PRIMEIRA.*?(?=CL[ÁA]USULA\s+(?:SEGUNDA|2))",
        "",
        prepared,
        flags=re.IGNORECASE | re.DOTALL,
    )
    for match in obligations_pattern.finditer(body_without_object):
        add(match.group(1), "participe_direto", "clausula_participes", match.group(0), CONFIDENCE_MEDIUM, "act.partes.clausula_obrigacoes")

    # Explicit non-party roles are retained for audit and can never become the
    # singular counterparty merely because they occur near the parties.
    for role, marker in _NON_PARTY_ROLE_PATTERNS:
        role_pattern = re.compile(
            rf"(?:{marker})\s*[:\-–—]?\s*(?:(?:a|o)\s+)?([^.;\n]{{4,180}})",
            flags=re.IGNORECASE,
        )
        for match in role_pattern.finditer(opening):
            add(match.group(1), role, "qualificacao_inicial", match.group(0), CONFIDENCE_HIGH, f"act.partes.{role}")

    # Signature institutions are fallback evidence only. A parenthesized
    # acronym confirms an already linked institution; it does not turn a
    # personal name into an organization.
    signature_start = _normalize_text(prepared).find("documento assinado eletronicamente")
    signature_text = prepared[signature_start:] if signature_start >= 0 else prepared[-2500:]
    signature_siglas = {
        sigla.upper()
        for sigla in re.findall(r"(?:Diretor|Presidente|Secret[aá]ri[oa]|Representante)[^\n]{0,100}\(([A-Z0-9]{2,})\)", signature_text, flags=re.IGNORECASE)
    }
    for candidate in candidates:
        if candidate.get("sigla", "").upper() in signature_siglas:
            candidate["signature_confirmation"] = True
    institutional_signature = re.compile(
        r"(?:Representante|Diretor(?:a)?(?:-Geral)?|Presidente|Secret[aá]ri[oa])\s+d[ao]\s+"
        r"([A-ZÀ-Ý][A-Za-zÀ-ÿ0-9 /&.\-–—]{4,100}?)(?=\n|$)",
        flags=re.IGNORECASE | re.MULTILINE,
    )
    for match in institutional_signature.finditer(signature_text):
        add(match.group(1), "participe_direto", "assinaturas", match.group(0), CONFIDENCE_LOW, "act.partes.assinatura_institucional")

    grouped: Dict[tuple[str, str], Dict[str, Any]] = {}
    for candidate in candidates:
        sigla = candidate.get("sigla", "").lower()
        name = candidate["name"]
        if sigla:
            name = re.sub(rf"\s[-–—]\s*{re.escape(sigla)}$", "", name, flags=re.IGNORECASE)
        key = _party_key(name)
        merge_key = (key, sigla)
        existing = next(
            (
                item for (group_name, acronym), item in grouped.items()
                if group_name == key and (not sigla or not acronym or acronym == sigla)
            ),
            None,
        )
        if existing is None:
            candidate["evidences"] = [candidate["evidence"]]
            candidate["zones"] = [candidate["zone"]]
            grouped[merge_key] = candidate
            continue
        existing["evidences"].append(candidate["evidence"])
        if candidate["zone"] not in existing["zones"]:
            existing["zones"].append(candidate["zone"])
        if (
            _PARTY_CONFIDENCE_SCORE[candidate["confidence"]] > _PARTY_CONFIDENCE_SCORE[existing["confidence"]]
            or (candidate.get("institutional_link") and not existing.get("institutional_link"))
        ):
            for field in ("name", "sigla", "raw_name", "normalized_value", "role", "zone", "confidence", "source_rule", "institutional_link"):
                existing[field] = candidate[field]
        existing["signature_confirmation"] = bool(existing.get("signature_confirmation") or candidate.get("signature_confirmation"))

    resolved = list(grouped.values())
    direct = [candidate for candidate in resolved if candidate["role"] == "participe_direto" and not _looks_like_internal_orgao(candidate["normalized_value"])]
    direct.sort(key=lambda item: (-_PARTY_CONFIDENCE_SCORE[item["confidence"]], item["position"]))
    selected: Optional[Dict[str, Any]] = None
    warning = ""
    if direct:
        top_score = _PARTY_CONFIDENCE_SCORE[direct[0]["confidence"]]
        tied = [candidate for candidate in direct if _PARTY_CONFIDENCE_SCORE[candidate["confidence"]] == top_score]
        if len(tied) == 1:
            selected = tied[0]
        elif len({_party_key(candidate["normalized_value"]) for candidate in tied}) == 1:
            selected = tied[0]
        else:
            warning = "multiplos_participes_ambiguos"
            for candidate in tied:
                candidate["rejection_reason"] = warning
    if selected and len(direct) > 1:
        warning = "multiplos_participes_contraparte_priorizada"
        for candidate in direct:
            if candidate is not selected and not candidate.get("rejection_reason"):
                candidate["rejection_reason"] = "menor_confianca_estrutural"

    return {
        "candidates": resolved,
        "internal_party": next((candidate for candidate in resolved if candidate["role"] == "parte_interna"), None),
        "selected_counterparty": selected,
        "warning": warning,
        "source_scope": "snapshot_act_canonico",
    }


def _extract_orgao_convenente(snapshot: Dict[str, Any]) -> Tuple[str, str]:
    extraction = _extract_party_candidates(snapshot)
    selected = extraction.get("selected_counterparty")
    if not selected:
        return ("", "")
    return (str(selected.get("normalized_value", "") or ""), str(selected.get("source_rule", "") or ""))


def _extract_objeto(snapshot: Dict[str, Any]) -> Tuple[str, str]:
    text = str(snapshot.get("text", "") or "")
    section = _extract_section(
        text,
        (
            r"(?:\d+\s*[.)-]\s*)?CL[\u00c1A]USULA\s+PRIMEIRA\s*[-–—]?\s*(?:DO|DA)\s+OBJETO",
            r"(?:\d+\s*[.)-]\s*)?CL[\u00c1A]USULA\s+.*?\s*[-–—]?\s*(?:DO|DA)\s+OBJETO",
            r"\bDO\s+OBJETO\b\s*:",
            r"\bOBJETO\b\s*:",
        ),
    )
    if section:
        cleaned = _clean_clause_value(section)
        return (cleaned, "clausula_objeto") if cleaned else ("", "")

    prepared = _prepare_text(text[:HEADER_SCAN_CHARS])
    match = re.search(r"\bOBJETO\b\s*:\s*(.+)", prepared, flags=re.IGNORECASE)
    if match:
        return (_clean_spaces(match.group(1)), "cabecalho_objeto")
    return ("", "")


_GESTAO_NEXT_LABEL = (
    r"(?:Gestor(?:es)?(?:\s+(?:Titular(?:es)?|Substituto(?:s)?|Respons[a\u00e1]vel(?:is)?))?"
    r"|Representante(?:s)?(?:\s+(?:Titular(?:es)?|Substituto(?:s)?))?"
    r"|Fiscal(?:is)?(?:\s+(?:Titular(?:es)?|Substituto(?:s)?))?"
    r"|Titular(?:es)?|Substituto(?:s)?|Suplente(?:s)?"
    r"|Unidade(?:\s+Respons[a\u00e1]vel|\s+Demandante)?|[AÁ]rea\s+Respons[a\u00e1]vel)"
)


def _extract_labeled_candidates(text: str, labels: Tuple[str, ...]) -> List[Dict[str, str]]:
    prepared = _prepare_text(text)
    label_pattern = "|".join(f"(?:{label})" for label in labels)
    pattern = re.compile(
        rf"(?P<label>{label_pattern})\s*(?:-|–|—|:)\s*(?P<value>.+?)"
        rf"(?=(?:\s+{_GESTAO_NEXT_LABEL}\s*(?:-|–|—|:))|[\r\n]|$)",
        flags=re.IGNORECASE,
    )
    candidates: List[Dict[str, str]] = []
    for match in pattern.finditer(prepared):
        raw_value = _clean_spaces(match.group("value"))
        for part in re.split(r"\s*(?:;|\||\s/\s)\s*", raw_value):
            value = _clean_spaces(part).strip(" -–—:;,|")
            if not _has_content(value, min_alpha=2):
                continue
            candidate = {
                "value": value,
                "evidence": value,
                "source_excerpt": _clean_spaces(match.group(0)),
                "label": _clean_spaces(match.group("label")),
            }
            known = {item["value"].casefold() for item in candidates}
            if candidate["value"].casefold() not in known:
                candidates.append(candidate)
    return candidates


def _resolve_gestao_candidates(
    field_name: str, candidates: List[Dict[str, str]], *, rule_prefix: str,
) -> Dict[str, Any]:
    if not candidates:
        return {"value": "", "state": FieldState.ABSENT, "reason": f"{rule_prefix}.absent", "candidates": []}
    state = FieldState.PRESENT if len(candidates) == 1 else FieldState.CONFLICT
    return {
        "value": candidates[0]["value"] if state is FieldState.PRESENT else "",
        "state": state,
        "reason": f"{rule_prefix}.single" if state is FieldState.PRESENT else f"{rule_prefix}.multiple_candidates",
        "candidates": [
            {**candidate, "field_name": field_name, "source_type": SOURCE_DOCUMENT_TEXT,
             "rule_id": f"{rule_prefix}.candidate"}
            for candidate in candidates
        ],
    }


def _extract_gestores(snapshot: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    text = str(snapshot.get("text", "") or "")
    titular = _extract_labeled_candidates(
        text,
        (r"Gestor(?:es)?\s+Titular(?:es)?", r"Representante(?:s)?\s+Titular(?:es)?",
         r"Fiscal(?:is)?\s+Titular(?:es)?", r"Titular(?:es)?",
         r"Gestor(?:es)?(?:\s+Respons[a\u00e1]vel(?:is)?)?"),
    )
    substituto = _extract_labeled_candidates(
        text,
        (r"Gestor(?:es)?\s+Substituto(?:s)?", r"Representante(?:s)?\s+Substituto(?:s)?",
         r"Fiscal(?:is)?\s+Substituto(?:s)?", r"Substituto(?:s)?", r"Suplente(?:s)?"),
    )
    return {
        "gestor_titular": _resolve_gestao_candidates(
            "gestor_titular", titular, rule_prefix="act.gestor_titular.explicit_label"
        ),
        "gestor_substituto": _resolve_gestao_candidates(
            "gestor_substituto", substituto, rule_prefix="act.gestor_substituto.explicit_label"
        ),
    }


def _extract_unidade_responsavel(snapshot: Dict[str, Any]) -> Dict[str, Any]:
    candidates = _extract_labeled_candidates(
        str(snapshot.get("text", "") or ""),
        (r"Unidade\s+Respons[a\u00e1]vel", r"[AÁ]rea\s+Respons[a\u00e1]vel", r"Unidade\s+Demandante", r"Unidade"),
    )
    return _resolve_gestao_candidates(
        "unidade_responsavel", candidates, rule_prefix="act.unidade_responsavel.explicit_label"
    )


def _extract_relatorio_encerramento(
    snapshot: Dict[str, Any], *, resolved_function: str | None = None,
) -> Dict[str, Any]:
    """Distinguish completed closure evidence from clauses about future duties."""

    prepared = _prepare_text(str(snapshot.get("text", "") or ""))
    sentences = [
        _clean_spaces(part)
        for part in re.split(r"(?<=[.!?;])\s+|[\r\n]+", prepared)
        if _clean_spaces(part)
    ]
    report_markers = FINAL_REPORT_MARKERS + REPORT_MARKERS
    closure_markers = (
        "act foi encerrado", "acordo foi encerrado", "ajuste foi encerrado",
        "parceria foi encerrada", "encerramento ocorrido", "act foi concluido",
        "acordo foi concluido", "ajuste foi concluido", "parceria foi concluida",
        "act foi finalizado", "acordo foi finalizado", "ajuste foi finalizado",
    )
    future_markers = (
        "devera apresentar", "devera ser apresentado", "devera ser elaborado",
        "sera apresentado", "sera elaborado", "deverao apresentar", "deverao elaborar",
        "apresentara", "apresentarao", "elaborara", "elaborarao", "mediante a elaboracao",
    )
    negative_markers = (
        "nao foi apresentado", "nao foi emitido", "nao foi elaborado",
        "nao existe relatorio", "sem relatorio de encerramento",
    )
    effective_report_patterns = (
        r"\b(?:foi|foram)\s+(?:apresentad[oa]s?|emitid[oa]s?|elaborad[oa]s?|concluid[oa]s?|aprovad[oa]s?)\b.{0,100}\brelatorio\b",
        r"\brelatorio\b.{0,100}\b(?:foi|foram)\s+(?:apresentad[oa]s?|emitid[oa]s?|elaborad[oa]s?|concluid[oa]s?|aprovad[oa]s?)\b",
        r"\brelatorio (?:final|de encerramento|conclusivo)\b.{0,80}\b(?:apresentado|emitido|elaborado|concluido|aprovado)\b",
    )
    relevant = [
        (sentence, _normalize_text(sentence))
        for sentence in sentences
        if any(marker in _normalize_text(sentence) for marker in report_markers + closure_markers)
    ]
    for sentence, normalized in relevant:
        if any(marker in normalized for marker in negative_markers):
            return {"confirmed": False, "state": FieldState.ABSENT,
                    "reason": "act.relatorio_encerramento.explicit_absence", "evidence": sentence}
    for sentence, normalized in relevant:
        if any(marker in normalized for marker in future_markers):
            return {"confirmed": False, "state": FieldState.EXPECTED_ELSEWHERE,
                    "reason": "act.relatorio_encerramento.future_obligation", "evidence": sentence}
    for sentence, normalized in relevant:
        if any(marker in normalized for marker in closure_markers):
            return {"confirmed": True, "state": FieldState.PRESENT,
                    "reason": "act.relatorio_encerramento.effective_event", "evidence": sentence}
        if any(re.search(pattern, normalized) for pattern in effective_report_patterns):
            return {"confirmed": True, "state": FieldState.PRESENT,
                    "reason": "act.relatorio_encerramento.effective_report", "evidence": sentence}
    if resolved_function == "act.report" and relevant:
        normalized_body = _normalize_text(prepared)
        functional_markers = ("apresenta os resultados", "descreve os resultados", "resultados finais")
        if any(marker in normalized_body for marker in functional_markers):
            evidence = next(
                (sentence for sentence in sentences if any(
                    marker in _normalize_text(sentence) for marker in functional_markers
                )),
                relevant[0][0],
            )
            return {"confirmed": True, "state": FieldState.PRESENT,
                    "reason": "act.relatorio_encerramento.functional_report", "evidence": evidence}
    if relevant:
        return {"confirmed": False, "state": FieldState.UNRESOLVED,
                "reason": "act.relatorio_encerramento.nominal_mention", "evidence": relevant[0][0]}
    return {"confirmed": False, "state": FieldState.NOT_EVALUATED,
            "reason": "act.relatorio_encerramento.no_evidence", "evidence": ""}


def _collect_validation_warnings(
    payload: Dict[str, Any],
    analysis: Dict[str, Any],
    vigencia_warning: str,
) -> str:
    warnings: List[str] = []
    alignment_status = _clean_spaces(str(analysis.get("process_alignment_status", "") or ""))
    document_processo = _clean_spaces(str(analysis.get("document_processo", "") or ""))
    if alignment_status == "material_mismatch" and document_processo:
        warnings.append(f"processo_divergente_documento={document_processo}")
    elif alignment_status == "external_reference" and document_processo:
        warnings.append(f"processo_referencia_externa_documento={document_processo}")
    if _clean_spaces(str(analysis.get("classification_reason", "") or "")) == "act_sem_marcador_interno":
        warnings.append("act_sem_marcador_interno")
    if vigencia_warning:
        warnings.append(vigencia_warning)
    payload_processo = _clean_spaces(str(payload.get("processo", "") or ""))
    if not payload_processo and document_processo:
        warnings.append(f"processo_documento_sem_payload={document_processo}")
    return "; ".join(warnings)


def canonical_score_breakdown(payload: Dict[str, Any], normalized_record: Dict[str, Any]) -> Dict[str, Any]:
    contributions = []

    def add(rule: str, points: int, evidence: str = "") -> None:
        contributions.append({"rule": rule, "points": points, "evidence": evidence})

    if normalized_record.get("doc_class") != DOC_CLASS_ACT_FINAL:
        add("doc_class_not_act_final", -1000, str(normalized_record.get("doc_class", "")))
        return {"score": -1000, "contributions": contributions}

    snapshot = payload.get("snapshot", {}) or {}
    collection = payload.get("collection", {}) or {}
    blobs = _text_blobs(snapshot, collection)
    label_blob = " ".join(part for part in (blobs["normalized_title"], blobs["normalized_selected"]) if part)
    opening_blob = blobs["normalized_opening"]
    valid_for_act = normalized_record.get("validation_status") == VALIDATION_STATUS_VALID
    opening_identity = _act_opening_identity(blobs) if valid_for_act else None
    declared_act = bool(opening_identity and opening_identity[0] == DOC_CLASS_ACT_FINAL)

    if "acordo de cooperacao tecnica" in opening_blob:
        add("opening_act_tecnica", 140)
    elif "acordo de cooperacao" in opening_blob:
        add("opening_acordo_cooperacao", 100)

    if "acordo de cooperacao tecnica" in label_blob:
        add("label_act_tecnica", 60)
    elif "acordo de cooperacao" in label_blob:
        add("label_acordo_cooperacao", 30)

    contractual = next((marker for marker in CONTRACTUAL_MARKERS if marker in opening_blob), "")
    if contractual:
        add("opening_contractual_marker", 60, contractual)
    if "para os fins que especifica" in opening_blob:
        add("opening_fins_especifica", 20)
    if "assinado" in opening_blob or "assinado" in label_blob:
        add("opening_or_label_assinado", 10)

    for field, points in (("numero_acordo", 20), ("objeto", 10), ("orgao_convenente", 10)):
        if normalized_record.get(field):
            add(f"field_{field}", points)

    if not valid_for_act:
        add("validation_not_valid", -500)
    if not bool(normalized_record.get("has_internal_context")):
        add("missing_internal_context", -400)
    if normalized_record.get("process_alignment_status") == "material_mismatch":
        add("process_material_mismatch", -400)
    elif normalized_record.get("process_alignment_status") == "external_reference":
        add("process_external_reference", -25)

    for marker in TREE_PENALTY_MARKERS:
        if marker in label_blob:
            add(f"label_penalty_{marker.strip().replace(' ', '_')}", -20 if marker == "anexo" else -80, marker)
    for marker in ("portaria", "publicacao", "reuniao", "plano de trabalho", "termo aditivo", "termo de adesao"):
        rule_marker = marker.replace(" ", "_")
        if marker in label_blob or (marker in opening_blob and not declared_act):
            add(f"opening_penalty_{rule_marker}", -180, marker)
        elif marker in opening_blob:
            add(f"opening_reference_{rule_marker}", 0, marker)

    richness = min(len(str(snapshot.get("text", "") or "")) // 5000, 10)
    if richness:
        add("text_length_tiebreak", richness)
    return {"score": sum(item["points"] for item in contributions), "contributions": contributions}


def _canonical_score(payload: Dict[str, Any], normalized_record: Dict[str, Any]) -> int:
    return canonical_score_breakdown(payload, normalized_record)["score"]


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


def _vigencia_source_type(field_source_vigencia: str) -> str:
    normalized = _normalize_text(field_source_vigencia)
    if "assinatura" in normalized or "publicacao" in normalized or "prazo" in normalized:
        return SOURCE_DERIVED
    if normalized:
        return SOURCE_DOCUMENT_TEXT
    return SOURCE_MISSING


def _gestao_contract_field(record: Dict[str, Any], field_name: str) -> Dict[str, Any]:
    result = (record.get("_gestao_results", {}) or {}).get(field_name, {})
    state = result.get("state", FieldState.ABSENT)
    candidates = list(result.get("candidates", []) or [])
    field = make_field(
        value=result.get("value", ""),
        raw_value=candidates[0].get("evidence", "") if len(candidates) == 1 else "",
        source_type=SOURCE_DOCUMENT_TEXT if candidates else SOURCE_MISSING,
        confidence=CONFIDENCE_MEDIUM if state is FieldState.PRESENT else CONFIDENCE_LOW,
        rule_id=str(result.get("reason", "") or f"act.{field_name}.absent"),
        warning="multiple_candidates" if state is FieldState.CONFLICT else "",
    )
    field["field_state"] = state.value
    field["evidence"] = candidates[0].get("evidence", "") if len(candidates) == 1 else ""
    field["evidences"] = candidates
    field["candidates"] = [candidate["value"] for candidate in candidates]
    return field


def _build_contract_fields(record: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    vigencia_source = _clean_spaces(str(record.get("field_source_vigencia", "") or ""))
    vigencia_source_type = _vigencia_source_type(vigencia_source)
    vigencia_confidence = CONFIDENCE_MEDIUM if vigencia_source_type == SOURCE_DERIVED else CONFIDENCE_HIGH
    vigencia_warning = _clean_spaces(str(record.get("vigencia_warning", "") or ""))
    numero_field = _field_or_missing(
            value=str(record.get("numero_acordo", "") or ""),
            raw_value=str(record.get("numero_acordo_raw", "") or ""),
            source_type=str(record.get("numero_acordo_source_type", "") or SOURCE_MISSING),
            confidence=str(record.get("numero_acordo_confidence", "") or CONFIDENCE_LOW),
            rule_id=str(record.get("field_source_numero_acordo", "") or "act.numero_acordo.missing"),
            warning=str(record.get("numero_acordo_warning", "") or ""),
        )
    numero_field["evidence"] = str(record.get("numero_acordo_evidence", "") or "")
    numero_field["evidences"] = record.get("numero_acordo_evidences", []) or []
    if record.get("_numero_acordo_state"):
        numero_field["field_state"] = record["_numero_acordo_state"]
    report_result = record.get("_relatorio_encerramento_result", {})
    report_state = report_result.get("state", FieldState.NOT_EVALUATED)
    report_field = make_field(
        value=True if report_state is FieldState.PRESENT else "",
        raw_value=report_result.get("evidence", ""),
        source_type=SOURCE_DOCUMENT_TEXT if report_result.get("evidence") else SOURCE_MISSING,
        confidence=CONFIDENCE_HIGH if report_state is FieldState.PRESENT else CONFIDENCE_LOW,
        rule_id=str(report_result.get("reason", "") or "act.relatorio_encerramento.no_evidence"),
    )
    report_field["field_state"] = report_state.value
    report_field["evidence"] = str(report_result.get("evidence", "") or "")
    return {
        "numero_acordo": numero_field,
        "data_assinatura": _field_or_missing(
            value=str(record.get("data_assinatura", "") or ""),
            source_type=SOURCE_DOCUMENT_TEXT,
            confidence=CONFIDENCE_MEDIUM,
            rule_id="act.data_assinatura.assinaturas_eletronicas",
        ),
        "data_publicacao": _field_or_missing(
            value=str(record.get("data_publicacao", "") or ""),
            source_type=SOURCE_DOCUMENT_TEXT,
            confidence=CONFIDENCE_MEDIUM,
            rule_id="act.data_publicacao.publicacao",
        ),
        "vigencia_raw": _field_or_missing(
            value=str(record.get("vigencia_raw", "") or ""),
            source_type=SOURCE_DOCUMENT_TEXT,
            confidence=CONFIDENCE_HIGH,
            rule_id="act.vigencia.raw",
            warning=vigencia_warning,
        ),
        "vigencia_inicio": _field_or_missing(
            value=str(record.get("vigencia_inicio", "") or ""),
            raw_value=str(record.get("vigencia_raw", "") or ""),
            source_type=vigencia_source_type,
            confidence=vigencia_confidence,
            rule_id=vigencia_source or "act.vigencia.missing",
            warning=vigencia_warning,
        ),
        "vigencia_fim": _field_or_missing(
            value=str(record.get("vigencia_fim", "") or ""),
            raw_value=str(record.get("vigencia_raw", "") or ""),
            source_type=vigencia_source_type,
            confidence=vigencia_confidence,
            rule_id=vigencia_source or "act.vigencia.missing",
            warning=vigencia_warning,
        ),
        "data_inicio_vigencia": _field_or_missing(
            value=str(record.get("data_inicio_vigencia", "") or ""),
            raw_value=str(record.get("vigencia_raw", "") or ""),
            source_type=vigencia_source_type,
            confidence=vigencia_confidence,
            rule_id=vigencia_source or "act.vigencia.missing",
            warning=vigencia_warning,
        ),
        "data_fim_vigencia": _field_or_missing(
            value=str(record.get("data_fim_vigencia", "") or ""),
            raw_value=str(record.get("vigencia_raw", "") or ""),
            source_type=vigencia_source_type,
            confidence=vigencia_confidence,
            rule_id=vigencia_source or "act.vigencia.missing",
            warning=vigencia_warning,
        ),
        "orgao_convenente": _field_or_missing(
            value=str(record.get("orgao_convenente", "") or ""),
            raw_value=(record.get("party_extraction", {}).get("selected_counterparty") or {}).get("raw_name", ""),
            source_type=SOURCE_DOCUMENT_TEXT,
            confidence=CONFIDENCE_HIGH,
            rule_id="act.orgao_convenente.preambulo",
        ),
        "orgao_convenente_nome": _field_or_missing(
            value=str(record.get("orgao_convenente_nome", "") or ""),
            source_type=SOURCE_DOCUMENT_TEXT,
            confidence=CONFIDENCE_HIGH,
            rule_id="act.orgao_convenente_nome.preambulo",
        ),
        "orgao_convenente_sigla": _field_or_missing(
            value=str(record.get("orgao_convenente_sigla", "") or ""),
            source_type=SOURCE_DOCUMENT_TEXT,
            confidence=CONFIDENCE_MEDIUM,
            rule_id="act.orgao_convenente_sigla.preambulo",
        ),
        "orgao_intermediario": _field_or_missing(
            value=str(record.get("orgao_intermediario", "") or ""),
            source_type=SOURCE_DOCUMENT_TEXT,
            confidence=CONFIDENCE_MEDIUM,
            rule_id="act.orgao_intermediario.preambulo",
        ),
        "objeto": _field_or_missing(
            value=str(record.get("objeto", "") or ""),
            source_type=SOURCE_DOCUMENT_TEXT if record.get("field_source_objeto") else SOURCE_MISSING,
            confidence=CONFIDENCE_HIGH if record.get("field_source_objeto") else CONFIDENCE_LOW,
            rule_id=str(record.get("field_source_objeto", "") or "act.objeto.missing"),
        ),
        "gestor_titular": _gestao_contract_field(record, "gestor_titular"),
        "gestor_substituto": _gestao_contract_field(record, "gestor_substituto"),
        "unidade_responsavel": _gestao_contract_field(record, "unidade_responsavel"),
        "relatorio_encerramento": report_field,
    }


def _act_source_kind(source_type: str) -> SourceKind | None:
    if source_type == SOURCE_DERIVED:
        return SourceKind.DERIVED
    if source_type in {SOURCE_DOCUMENT_TEXT, SOURCE_DOCUMENT_TITLE, SOURCE_DOCUMENT_METADATA}:
        return SourceKind.DOCUMENT
    return None


def _act_document_identity(record: Dict[str, Any], payload: Dict[str, Any]) -> DocumentIdentity:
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


def _act_field_evidences(
    field_name: str,
    field: Dict[str, Any],
    *,
    identity: DocumentIdentity,
    source_path: str | None,
    legacy_evidences: Iterable[Dict[str, Any]] = (),
) -> Tuple[FieldEvidence, ...]:
    location = EvidenceLocation(source_path=source_path) if source_path else None
    source_items = list(legacy_evidences)
    if not source_items:
        source_items = [field]

    evidences: List[FieldEvidence] = []
    for item in source_items:
        source_kind = _act_source_kind(str(item.get("source_type", "") or ""))
        if source_kind is None:
            continue
        rule_id = _clean_spaces(str(item.get("rule_id", "") or "")) or None
        raw_evidence = _clean_spaces(
            str(item.get("evidence", "") or item.get("raw_value", "") or "")
        ) or None
        evidence = FieldEvidence(
            field_name=field_name,
            source_kind=source_kind,
            source_document=identity,
            rule_id=rule_id,
            location=location,
            raw_evidence=raw_evidence,
        )
        if evidence not in evidences:
            evidences.append(evidence)
    return tuple(evidences)


def build_act_v2_record(
    record: Dict[str, Any],
    payload: Dict[str, Any],
    *,
    source_path: str | Path | None = None,
    identity: DocumentIdentity | None = None,
) -> Dict[str, Any]:
    """Build additive ACT V2 fields while preserving legacy field values."""

    identity = identity if identity is not None else _act_document_identity(record, payload)
    contract = record.get("normalization_contract", {})
    legacy_fields = contract.get("fields", {}) if isinstance(contract, dict) else {}
    resolved_source_path = str(source_path) if source_path else None
    field_results: List[FieldResult] = []
    for field_name, field in legacy_fields.items():
        if not isinstance(field, dict):
            continue
        value = field.get("value")
        explicit_state = field.get("field_state")
        state = FieldState(explicit_state) if explicit_state else None
        present = state is FieldState.PRESENT if state is not None else (
            value is not None and (not isinstance(value, str) or bool(value.strip()))
        )
        evidences = ()
        if present or (state is not None and (field.get("evidence") or field.get("evidences"))):
            legacy_evidences = field.get("evidences", ())
            if field_name == "numero_acordo":
                legacy_evidences = record.get("numero_acordo_evidences", [])
            evidences = _act_field_evidences(
                field_name,
                field,
                identity=identity,
                source_path=resolved_source_path,
                legacy_evidences=legacy_evidences,
            )
        field_results.append(
            FieldResult(
                field_name=field_name,
                state=state or (FieldState.PRESENT if present else FieldState.NOT_EVALUATED),
                value=value if present else None,
                evidences=evidences,
            )
        )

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
    previous_semantic = SemanticState.from_dict(adapted["semantic_state"])
    classification = ClassificationState(
        str(record.get("classification_state", ClassificationState.AMBIGUOUS.value))
    )
    function = DocumentFunctionState(
        str(record.get("document_function", DocumentFunctionState.AMBIGUOUS.value))
    )
    affinity = AffinityState(
        str(record.get("affinity_state", AffinityState.NOT_EVALUATED.value))
    )
    canonical_state = CanonicalState(
        str(record.get("canonical_state", previous_semantic.canonical.value))
    )
    publication_state = (
        PublicationState.PUBLISHED
        if canonical_state is CanonicalState.SELECTED
        else PublicationState.BLOCKED
        if canonical_state in {CanonicalState.UNRESOLVED, CanonicalState.TIE}
        else previous_semantic.publication
    )
    adapted["semantic_state"] = SemanticState(
        classification=classification,
        function=function,
        affinity=affinity,
        canonical=canonical_state,
        publication=publication_state,
        resolved_class=str(record.get("doc_class", "") or "") or None,
        resolved_function=str(record.get("resolved_function", "") or "") or None,
    ).to_dict()
    adapted["act_classification"] = {
        "reason": str(record.get("function_reason", "") or record.get("classification_reason", "") or ""),
        "evidence_source": "snapshot.content",
    }
    return adapted


def _refresh_contract(record: Dict[str, Any]) -> None:
    existing = record.get("normalization_contract")
    fields = existing.get("fields", {}) if isinstance(existing, dict) else _build_contract_fields(record)
    record["normalization_contract"] = build_document_contract(
        processo=str(record.get("processo", "") or ""),
        requested_type=str(record.get("requested_type", "") or ""),
        resolved_document_type=str(record.get("resolved_document_type", "") or ""),
        documento=None,
        found=True,
        is_canonical_candidate=bool(record.get("is_canonical_candidate")),
        validation_status=str(record.get("validation_status", "") or ""),
        publication_status=str(record.get("publication_status", "") or ""),
        normalization_status=str(record.get("normalization_status", "") or ""),
        fields=fields,
        extra_issues=[
            str(record.get("validation_warning", "") or ""),
            str(record.get("canon_rejection_reason", "") or ""),
        ],
    )


def build_normalized_record(payload: Dict[str, Any], json_path: Path) -> Dict[str, Any]:
    snapshot = payload.get("snapshot", {}) or {}
    collection = payload.get("collection", {}) or {}
    processo = _clean_spaces(str(payload.get("processo", "") or ""))
    requested_type = _clean_spaces(
        str(payload.get("requested_type", "") or str(payload.get("document_type", "") or ""))
    ).lower() or "act"
    analysis = classify_cooperation_snapshot(
        snapshot,
        requested_type,
        collection_context=collection,
        processo=processo,
        # Acquisition uses the original assessment to control its search loop.
        review_act_identity=True,
    )
    if analysis["is_canonical_candidate"] and (issue := document_extraction_issue(payload)):
        analysis.update(
            is_canonical_candidate=False,
            validation_status=VALIDATION_STATUS_REJECTED,
            publication_status=PUBLICATION_STATUS_SILVER,
            normalization_status="descartado_semantico",
            classification_reason=issue,
            discard_reason=issue,
            function_reason=issue,
            extraction_issue=issue,
        )

    numero_acordo = ""
    data_assinatura = ""
    datas_assinatura = ""
    data_publicacao = ""
    vigencia_raw = ""
    data_inicio_vigencia = ""
    data_fim_vigencia = ""
    orgao_convenente = ""
    orgao_convenente_nome = ""
    orgao_convenente_sigla = ""
    orgao_intermediario = ""
    objeto = ""
    gestor_titular = ""
    gestor_substituto = ""
    unidade_responsavel = ""
    field_source_numero_acordo = ""
    field_source_objeto = ""
    field_source_vigencia = ""
    field_source_gestao = ""
    gestao_results: Dict[str, Dict[str, Any]] = {
        name: {"value": "", "state": FieldState.ABSENT, "reason": f"act.{name}.absent", "candidates": []}
        for name in ("gestor_titular", "gestor_substituto", "unidade_responsavel")
    }
    vigencia_warning = ""
    vigencia_rule = {"amount": "", "unit": "", "anchor": ""}
    numero_warning = ""
    numero_source_type = SOURCE_MISSING
    numero_confidence = CONFIDENCE_LOW
    numero_evidence = ""
    numero_evidences: List[Dict[str, Any]] = []
    numero_state = ""
    data_publicacao_warning = ""
    party_extraction: Dict[str, Any] = {
        "candidates": [],
        "internal_party": None,
        "selected_counterparty": None,
        "warning": "",
        "source_scope": "snapshot_act_canonico",
    }
    relatorio_encerramento_result = _extract_relatorio_encerramento(
        snapshot, resolved_function=analysis.get("resolved_function")
    )

    if analysis.get("doc_class") == DOC_CLASS_ACT_FINAL:
        numero_result = _extract_numero_acordo(snapshot, collection)
        numero_acordo = str(numero_result.get("value", "") or "")
        field_source_numero_acordo = str(numero_result.get("field_source", "") or "")
        numero_source_type = str(numero_result.get("source_type", "") or SOURCE_MISSING)
        numero_confidence = str(numero_result.get("confidence", "") or CONFIDENCE_LOW)
        numero_evidence = str(numero_result.get("evidence", "") or "")
        numero_evidences = list(numero_result.get("evidences", []) or [])
        numero_state = str(numero_result.get("state", ""))
        numero_warning = str(numero_result.get("warning", "") or "")
        signature_dates = _extract_signature_dates(str(snapshot.get("text", "") or ""))
        data_assinatura = max(signature_dates) if signature_dates else ""
        datas_assinatura = " | ".join(signature_dates)
        publicacao_info = _extract_data_publicacao_info(snapshot, data_assinatura=data_assinatura)
        data_publicacao = publicacao_info["data_publicacao"]
        data_publicacao_warning = publicacao_info["warning"]
        vigencia_raw = _extract_vigencia_raw(snapshot)
        resolved_vigencia = resolve_act_vigencia(
            vigencia_raw,
            data_assinatura=data_assinatura,
            data_publicacao=data_publicacao,
            outras_datas=signature_dates,
        )
        data_inicio_vigencia = resolved_vigencia["vigencia_inicio"]
        data_fim_vigencia = resolved_vigencia["vigencia_fim"]
        field_source_vigencia = resolved_vigencia["field_source_vigencia"]
        vigencia_warning = resolved_vigencia["warning"]
        vigencia_rule = {
            "amount": resolved_vigencia["amount"],
            "unit": resolved_vigencia["unit"],
            "anchor": resolved_vigencia["anchor"],
        }
        party_extraction = _extract_party_candidates(snapshot)
        selected_party = party_extraction.get("selected_counterparty") or {}
        orgao_raw = str(selected_party.get("normalized_value", "") or "")
        orgao_parts = _split_orgao_candidate(orgao_raw) if orgao_raw else {}
        orgao_convenente = orgao_parts.get("orgao_convenente", "")
        orgao_convenente_nome = orgao_parts.get("orgao_convenente_nome", "")
        orgao_convenente_sigla = orgao_parts.get("orgao_convenente_sigla", "")
        orgao_intermediario = _extract_orgao_intermediario(snapshot, orgao_convenente_nome)
        objeto, field_source_objeto = _extract_objeto(snapshot)
        gestao_results.update(_extract_gestores(snapshot))
        gestao_results["unidade_responsavel"] = _extract_unidade_responsavel(snapshot)
        gestor_titular = str(gestao_results["gestor_titular"].get("value", "") or "")
        gestor_substituto = str(gestao_results["gestor_substituto"].get("value", "") or "")
        unidade_responsavel = str(gestao_results["unidade_responsavel"].get("value", "") or "")
        field_source_gestao = next(
            (str(result.get("reason", "") or "") for result in gestao_results.values() if result.get("candidates")),
            "",
        )
    elif analysis.get("doc_class") in {DOC_CLASS_EXTRATO, DOC_CLASS_PUBLICACAO}:
        publicacao_info = _extract_data_publicacao_info(snapshot)
        data_publicacao = publicacao_info["data_publicacao"]
        data_publicacao_warning = publicacao_info["warning"]

    validation_warning = _collect_validation_warnings(payload, analysis, vigencia_warning)
    if data_publicacao_warning:
        validation_warning = "; ".join(part for part in (validation_warning, data_publicacao_warning) if part)
    if numero_warning:
        validation_warning = "; ".join(part for part in (validation_warning, numero_warning) if part)
    party_warning = str(party_extraction.get("warning", "") or "")
    if party_warning:
        validation_warning = "; ".join(part for part in (validation_warning, party_warning) if part)
    document_processos = analysis.get("document_processos", []) or []
    process_affinity = analysis.get("process_affinity", {}) or {}
    record = {
        "requested_type": requested_type,
        "numero_acordo": numero_acordo,
        "processo": processo,
        "data_assinatura": data_assinatura,
        "datas_assinatura": datas_assinatura,
        "data_publicacao": data_publicacao,
        "vigencia_raw": vigencia_raw,
        "vigencia_inicio": data_inicio_vigencia,
        "vigencia_fim": data_fim_vigencia,
        "data_inicio_vigencia": data_inicio_vigencia,
        "data_fim_vigencia": data_fim_vigencia,
        "orgao_convenente": orgao_convenente,
        "orgao_convenente_nome": orgao_convenente_nome,
        "orgao_convenente_sigla": orgao_convenente_sigla,
        "orgao_intermediario": orgao_intermediario,
        "party_extraction": party_extraction,
        "objeto": objeto,
        "gestor_titular": gestor_titular,
        "gestor_substituto": gestor_substituto,
        "unidade_responsavel": unidade_responsavel,
        "_gestao_results": gestao_results,
        "classificacao": DOC_CLASS_ACT_FINAL if analysis.get("doc_class") == DOC_CLASS_ACT_FINAL else "",
        "relatorio_encerramento": bool(relatorio_encerramento_result["confirmed"]),
        "_relatorio_encerramento_result": relatorio_encerramento_result,
        "doc_class": analysis.get("doc_class", ""),
        "resolved_document_type": analysis.get("resolved_document_type", ""),
        "is_canonical_candidate": bool(analysis.get("is_canonical_candidate")),
        "validation_status": analysis.get("validation_status", ""),
        "publication_status": analysis.get("publication_status", ""),
        "normalization_status": analysis.get("normalization_status", ""),
        "discard_reason": analysis.get("discard_reason", ""),
        "classification_reason": analysis.get("classification_reason", ""),
        "classification_state": analysis.get("classification_state", ""),
        "document_function": analysis.get("document_function", ""),
        "resolved_function": analysis.get("resolved_function"),
        "function_reason": analysis.get("function_reason", ""),
        "extraction_issue": analysis.get("extraction_issue", ""),
        "canon_rejection_reason": ""
        if analysis.get("publication_status") == PUBLICATION_STATUS_GOLD
        else (analysis.get("classification_reason", "") or analysis.get("discard_reason", "")),
        "field_source_numero_acordo": field_source_numero_acordo,
        "numero_acordo_raw": numero_acordo,
        "numero_acordo_source_type": numero_source_type,
        "numero_acordo_confidence": numero_confidence,
        "numero_acordo_evidence": numero_evidence,
        "numero_acordo_evidences": numero_evidences,
        "_numero_acordo_state": numero_state,
        "numero_acordo_warning": numero_warning,
        "field_source_objeto": field_source_objeto,
        "field_source_vigencia": field_source_vigencia,
        "field_source_gestao": field_source_gestao,
        "vigencia_rule_amount": vigencia_rule.get("amount", ""),
        "vigencia_rule_unit": vigencia_rule.get("unit", ""),
        "vigencia_rule_anchor": vigencia_rule.get("anchor", ""),
        "vigencia_warning": vigencia_warning,
        "validation_warning": validation_warning,
        "has_internal_context": bool(analysis.get("has_internal_context")),
        "process_alignment_status": analysis.get("process_alignment_status", ""),
        "document_processo": analysis.get("document_processo", ""),
        "document_processos": " | ".join(document_processos),
        "process_affinity": process_affinity,
        "current_process_explicit": json.dumps(
            process_affinity.get("current_process_explicit", {}), ensure_ascii=False
        ),
        "current_process_in_metadata": json.dumps(
            process_affinity.get("current_process_in_metadata", {}), ensure_ascii=False
        ),
        "external_processes_found": json.dumps(
            process_affinity.get("external_processes_found", []), ensure_ascii=False
        ),
        "document_origin_process": str(
            (process_affinity.get("document_origin_process", {}) or {}).get("process", "")
        ),
        "document_origin_source": str(
            (process_affinity.get("document_origin_process", {}) or {}).get("source", "")
        ),
        "document_origin_confidence": str(
            (process_affinity.get("document_origin_process", {}) or {}).get("confidence", "")
        ),
        "affinity_status": str(process_affinity.get("affinity_status", "")),
        "affinity_confidence": str(process_affinity.get("affinity_confidence", "")),
        "host_process": str(process_affinity.get("host_process", "")),
        "mentioned_processes": json.dumps(process_affinity.get("mentioned_processes", []), ensure_ascii=False),
        "affinity_state": str(process_affinity.get("affinity_state", "")),
        "affinity_canonical_eligible": bool(process_affinity.get("canonical_eligible", False)),
        "affinity_reason_code": str(process_affinity.get("reason_code", "")),
        "affinity_evidence": " | ".join(process_affinity.get("affinity_evidence", []) or []),
        "affinity_rule_version": str(process_affinity.get("affinity_rule_version", "")),
        "snapshot_mode": _clean_spaces(str(snapshot.get("extraction_mode", "") or "")),
        "text_chars": len(str(snapshot.get("text", "") or "")),
        "candidate_json_path": str(json_path),
        "json_path": str(json_path),
        "canonical_score": 0,
    }
    record["canonical_score"] = _canonical_score(payload, record)
    record["normalization_contract"] = build_document_contract(
        processo=record["processo"],
        requested_type=record["requested_type"],
        resolved_document_type=record["resolved_document_type"],
        documento=_clean_spaces(str(payload.get("documento", "") or "")) or None,
        found=True,
        is_canonical_candidate=bool(record["is_canonical_candidate"]),
        validation_status=record["validation_status"],
        publication_status=record["publication_status"],
        normalization_status=record["normalization_status"],
        fields=_build_contract_fields(record),
        extra_issues=[
            record.get("validation_warning", ""),
            record.get("canon_rejection_reason", ""),
        ],
    )
    record.pop("_relatorio_encerramento_result", None)
    return record


def _build_field_diagnostics(records: List[Dict[str, Any]]) -> List[Dict[str, str]]:
    diagnostics: List[Dict[str, str]] = []
    for record in records:
        contract = record.get("normalization_contract", {})
        fields = contract.get("fields", {}) if isinstance(contract, dict) else {}
        processo = _clean_spaces(str(record.get("processo", "") or ""))
        for campo, field in fields.items():
            if not isinstance(field, dict):
                continue
            diagnostics.append(
                {
                    "processo": processo,
                    "campo": str(campo),
                    "valor": _clean_spaces(str(field.get("value", "") or "")),
                    "raw_value": _clean_spaces(str(field.get("raw_value", "") or "")),
                    "source_type": _clean_spaces(str(field.get("source_type", "") or "")),
                    "confidence": _clean_spaces(str(field.get("confidence", "") or "")),
                    "warning": _clean_spaces(str(field.get("warning", "") or "")),
                    "rule_id": _clean_spaces(str(field.get("rule_id", "") or "")),
                    "evidence": _clean_spaces(str(field.get("evidence", "") or "")),
                    "evidences": json.dumps(field.get("evidences", []) or [], ensure_ascii=False),
                }
            )
    return diagnostics


def _tracking_path_key(value: Any) -> str:
    path_text = str(value or "").strip()
    if not path_text:
        return ""
    try:
        return str(Path(path_text).resolve()).casefold()
    except OSError:
        return str(Path(path_text)).casefold()


def _synchronize_act_tracking_records(
    tracking_records: List[Dict[str, Any]],
    audit_records: List[Dict[str, Any]],
) -> None:
    """Project the already-computed canonical decision onto operational status rows."""
    audit_by_path = {
        _tracking_path_key(record.get("candidate_json_path")): record
        for record in audit_records
        if _tracking_path_key(record.get("candidate_json_path"))
    }
    audit_by_identity = {}
    for record in audit_records:
        if record.get("canonical_key"):
            key = (record["processo"], record["canonical_key"])
            # Only an exact artifact reference can distinguish repeated rows.
            audit_by_identity[key] = None if key in audit_by_identity else record
    synchronized_fields = (
        "publication_status",
        "normalization_status",
        "discard_reason",
        "canon_rejection_reason",
        "canonical_state",
        "canonical_reason",
        "canonical_selection_reason",
    )
    for tracking_record in tracking_records:
        audit_record = audit_by_path.get(_tracking_path_key(tracking_record.get("json_path")))
        if audit_record is None:
            identity = _act_document_identity(tracking_record, {"collection": tracking_record})
            audit_record = audit_by_identity.get(identity.canonical_identity)
        if audit_record is None:
            continue
        for field in synchronized_fields:
            tracking_record[field] = audit_record.get(field, "")


def export_normalized_csv(
    output_dir: Path,
    logger: Any = None,
    tracking_records: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    csv_writer.ensure_output_dir(output_dir)
    settings = get_settings()
    threshold = getattr(settings, "act_canonical_minimum_score", ACT_CANONICAL_MINIMUM_SCORE)
    min_margin = getattr(settings, "act_canonical_minimum_margin", ACT_CANONICAL_MINIMUM_MARGIN)
    json_paths = _collect_act_snapshot_paths(output_dir)
    if not json_paths:
        _log(logger, "info", "Normalizador ACT: nenhum JSON encontrado em %s.", output_dir)
        return {"records": 0, "csv_path": None, "audit_path": None}

    audit_records: List[Dict[str, Any]] = []
    grouped: Dict[str, List[Dict[str, Any]]] = {}
    payloads_by_record: Dict[int, Dict[str, Any]] = {}
    for json_path in json_paths:
        try:
            payload = _read_json(json_path)
            record = build_normalized_record(payload, json_path)
            payloads_by_record[id(record)] = payload
            grouped.setdefault(record["processo"], []).append(record)
            audit_records.append(record)
        except Exception as exc:
            _log(logger, "warning", "Normalizador ACT: falha ao processar %s (%s).", json_path, exc)

    canonical_records: List[Dict[str, Any]] = []
    for processo, records in grouped.items():
        identities = {
            id(record): _act_document_identity(record, payloads_by_record[id(record)])
            for record in records
        }
        semantic_candidates = [
            record
            for record in records
            if record.get("doc_class") == DOC_CLASS_ACT_FINAL
            and record.get("validation_status") == VALIDATION_STATUS_VALID
            and record.get("is_canonical_candidate") is True
        ]
        keys = [identities[id(record)].canonical_identity for record in semantic_candidates]
        repeated = {key for key in keys if key is not None and keys.count(key) > 1}
        identity_rejections = {}
        canonical_candidates = []
        for record, key in zip(semantic_candidates, keys):
            if key is None:
                identity_rejections[id(record)] = "canonical.ineligible.missing_identity"
            elif key in repeated:
                identity_rejections[id(record)] = "canonical.ineligible.duplicate_identity"
            else:
                canonical_candidates.append(record)
        competing = {id(record) for record in canonical_candidates}
        candidates = [
            CanonicalCandidate(
                identity=identities[id(record)],
                score=int(record.get("canonical_score", 0) or 0),
            )
            for record in canonical_candidates
        ]
        decision = select_canonical(candidates, threshold=threshold, min_margin=min_margin)
        winner_key = decision.winner_identity.canonical_identity if decision.winner_identity else None
        for record in records:
            identity = identities[id(record)]
            record["canonical_candidate_id"] = identity.candidate_id or ""
            record["canonical_key"] = identity.canonical_key or ""
            record["canonical_decision"] = decision.to_dict()
            record["canonical_state"] = (
                decision.canonical_state.value
                if id(record) in competing
                else CanonicalState.INELIGIBLE.value
            )
            record["canonical_reason"] = (
                decision.reason.value
                if id(record) in competing
                else str(
                    identity_rejections.get(id(record))
                    or record.get("extraction_issue")
                    or record.get("affinity_reason_code", "")
                    or record.get("function_reason", "")
                    or record.get("classification_reason", "")
                    or record.get("discard_reason", "")
                    or CanonicalState.INELIGIBLE.value
                )
            )
            record["canonical_selection_reason"] = decision.reason.value
            record["canonical_threshold"] = decision.threshold
            record["canonical_min_margin"] = decision.min_margin
            record["canonical_runner_up_score"] = decision.runner_up_score
            record["canonical_observed_margin"] = decision.observed_margin

        canonical = next(
            (
                record
                for record in canonical_candidates
                if identities[id(record)].canonical_identity == winner_key
            ),
            None,
        )
        if canonical is None:
            alias_path = _act_alias_path(output_dir, processo)
            if alias_path.exists() and any(Path(str(record.get("json_path", ""))).parent.name == "candidates" for record in records):
                try:
                    alias_path.unlink()
                except OSError as exc:
                    _log(logger, "warning", "Normalizador ACT: falha ao remover alias nao canonico %s (%s).", alias_path, exc)
            for record in records:
                record["publication_status"] = PUBLICATION_STATUS_SILVER
                if id(record) in competing:
                    record["normalization_status"] = "retido_selecao_nao_resolvida"
                    record["canon_rejection_reason"] = decision.reason.value
                else:
                    record["normalization_status"] = "descartado_nao_canonico"
                    if not record.get("discard_reason"):
                        record["discard_reason"] = record.get("doc_class", "")
                    if not record.get("canon_rejection_reason"):
                        record["canon_rejection_reason"] = record["canonical_reason"]
                _refresh_contract(record)
            continue
        for record in records:
            if record is canonical:
                source_path = Path(str(record.get("candidate_json_path", "") or record.get("json_path", "")))
                alias_path = _publish_act_alias(
                    output_dir,
                    source_path,
                    processo,
                    party_extraction=record.get("party_extraction", {}),
                    process_affinity=record.get("process_affinity", {}),
                )
                record["json_path"] = str(alias_path)
                record["normalization_status"] = "publicado_canonico"
                record["publication_status"] = PUBLICATION_STATUS_GOLD
                record["discard_reason"] = ""
                record["canon_rejection_reason"] = ""
                _refresh_contract(record)
                canonical_records.append(record)
            elif (
                id(record) not in identity_rejections
                and record.get("doc_class") == DOC_CLASS_ACT_FINAL
                and record.get("validation_status") == VALIDATION_STATUS_VALID
            ):
                record["normalization_status"] = "descartado_por_desempate"
                record["publication_status"] = PUBLICATION_STATUS_SILVER
                record["discard_reason"] = "act_final_nao_canonico"
                record["canon_rejection_reason"] = "act_final_nao_canonico"
                record["canonical_state"] = CanonicalState.UNRESOLVED.value
                _refresh_contract(record)
            else:
                record["normalization_status"] = "descartado_nao_canonico"
                record["publication_status"] = PUBLICATION_STATUS_SILVER
                if not record.get("discard_reason"):
                    record["discard_reason"] = record.get("doc_class", "")
                if not record.get("canon_rejection_reason"):
                    record["canon_rejection_reason"] = (
                        identity_rejections.get(id(record))
                        or record.get("classification_reason", "")
                        or record.get("discard_reason", "")
                    )
                _refresh_contract(record)
        _log(logger, "info", "Normalizador ACT: processo %s canonico=%s.", processo, canonical.get("json_path", ""))

    if tracking_records is not None:
        _synchronize_act_tracking_records(tracking_records, audit_records)

    audit_columns = [
        "requested_type",
        "processo",
        "numero_acordo",
        "doc_class",
        "resolved_document_type",
        "is_canonical_candidate",
        "validation_status",
        "publication_status",
        "normalization_status",
        "discard_reason",
        "classification_reason",
        "canon_rejection_reason",
        "data_assinatura",
        "datas_assinatura",
        "data_publicacao",
        "vigencia_raw",
        "vigencia_inicio",
        "vigencia_fim",
        "data_inicio_vigencia",
        "data_fim_vigencia",
        "orgao_convenente",
        "orgao_convenente_nome",
        "orgao_convenente_sigla",
        "orgao_intermediario",
        "objeto",
        "gestor_titular",
        "gestor_substituto",
        "unidade_responsavel",
        "relatorio_encerramento",
        "field_source_numero_acordo",
        "numero_acordo_source_type",
        "numero_acordo_confidence",
        "numero_acordo_evidence",
        "numero_acordo_evidences",
        "numero_acordo_warning",
        "field_source_objeto",
        "field_source_vigencia",
        "field_source_gestao",
        "vigencia_rule_amount",
        "vigencia_rule_unit",
        "vigencia_rule_anchor",
        "vigencia_warning",
        "validation_warning",
        "has_internal_context",
        "process_alignment_status",
        "document_processo",
        "document_processos",
        "current_process_explicit",
        "current_process_in_metadata",
        "external_processes_found",
        "document_origin_process",
        "document_origin_source",
        "document_origin_confidence",
        "host_process",
        "mentioned_processes",
        "affinity_status",
        "affinity_confidence",
        "affinity_state",
        "affinity_canonical_eligible",
        "affinity_reason_code",
        "affinity_evidence",
        "affinity_rule_version",
        "snapshot_mode",
        "text_chars",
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
        "candidate_json_path",
        "json_path",
    ]
    audit_path = output_dir / "act_classificacao_latest.csv"
    csv_writer.write_csv(audit_records, audit_path, columns=audit_columns)

    affinity_columns = [
        "processo",
        "candidate_json_path",
        "publication_status",
        "is_canonical_candidate",
        "process_alignment_status",
        "affinity_status",
        "affinity_confidence",
        "document_origin_process",
        "host_process",
        "mentioned_processes",
        "affinity_reason_code",
        "document_origin_source",
        "current_process_explicit",
        "current_process_in_metadata",
        "external_processes_found",
        "affinity_evidence",
        "affinity_rule_version",
        "shadow_only",
        "shadow_review_required",
    ]
    affinity_rows = []
    for row in audit_records:
        affinity_status = str(row.get("affinity_status", "") or "")
        affinity_rows.append(
            {
                **{column: row.get(column, "") for column in affinity_columns},
                "shadow_only": True,
                "shadow_review_required": row.get("publication_status") == PUBLICATION_STATUS_GOLD
                and affinity_status in {"related_document", "ambiguous", "probable_external_document"},
            }
        )
    affinity_path = output_dir / "act_process_affinity_shadow_latest.csv"
    csv_writer.write_csv(affinity_rows, affinity_path, columns=affinity_columns)

    normalized_columns = [
        "canonical_candidate_id",
        "canonical_key",
        "numero_acordo",
        "processo",
        "data_assinatura",
        "datas_assinatura",
        "data_publicacao",
        "vigencia_raw",
        "vigencia_inicio",
        "vigencia_fim",
        "data_inicio_vigencia",
        "data_fim_vigencia",
        "orgao_convenente",
        "orgao_convenente_nome",
        "orgao_convenente_sigla",
        "orgao_intermediario",
        "objeto",
        "gestor_titular",
        "gestor_substituto",
        "unidade_responsavel",
        "classificacao",
        "relatorio_encerramento",
    ]
    csv_path = output_dir / "act_normalizado_latest.csv"
    public_rows = [{column: row.get(column, "") for column in normalized_columns} for row in canonical_records]
    csv_writer.write_csv(public_rows, csv_path, columns=normalized_columns)
    v2_path = None
    if get_settings().v2_dual_write:
        envelope = {
            "schema_version": V2_SCHEMA_VERSION,
            "legacy_artifact": csv_path.name,
            "records": consolidate_act_fields([
                build_act_v2_record(
                    record,
                    payloads_by_record[id(record)],
                    source_path=Path(str(record.get("candidate_json_path", ""))).relative_to(output_dir).as_posix(),
                )
                for record in audit_records
            ], vigencia_resolver=resolve_act_vigencia),
        }
        v2_path = write_v2_sidecar(v2_sidecar_path(csv_path), envelope, family="ACT")
    diagnostic_columns = [
        "processo", "campo", "valor", "raw_value", "source_type", "confidence",
        "rule_id", "evidence", "evidences", "warning",
    ]
    diagnostics_path = output_dir / "act_field_diagnostics_latest.csv"
    csv_writer.write_csv(_build_field_diagnostics(audit_records), diagnostics_path, columns=diagnostic_columns)
    _log(
        logger,
        "info",
        "Normalizador ACT: CSV canonico gerado com %d registro(s), auditoria=%d.",
        len(public_rows),
        len(audit_records),
    )
    return {
        "records": len(public_rows),
        "csv_path": csv_path,
        "latest_path": csv_path,
        "audit_path": audit_path,
        "affinity_path": affinity_path,
        "diagnostics_path": diagnostics_path,
        "v2_path": v2_path,
    }
