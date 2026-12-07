"""Classify the function of a captured TED-family document."""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from typing import Any, Mapping

from app.documents.common import maybe_fix_mojibake
from app.services.semantic_states import ClassificationState, DocumentFunctionState


TED_CLASS = "ted"
TED_FUNCTION_INSTRUMENT = "ted.instrument"
TED_FUNCTION_WORK_PLAN = "ted.work_plan"
TED_FUNCTION_MEETING_MINUTES = "ted.meeting_minutes"
TED_FUNCTION_AMENDMENT = "ted.amendment"
TED_FUNCTION_EXTRACT = "ted.extract"
TED_FUNCTION_DRAFT = "ted.draft"
TED_FUNCTION_RELATED = "ted.related"
TED_REASON_CONFLICTING_HEADINGS = "ted.content.conflicting_headings"

_TED_NAME = "termo de execucao descentralizada"
_TED_REFERENCE = re.compile(rf"\b(?:ted|{_TED_NAME})\b")
_INSTRUMENT_HEADING = re.compile(
    rf"^(?:ted\s*[-–—]\s*)?{_TED_NAME}(?=$|\s*[:.(]|\s+(?:n[.°ºo]|numero\b|\d))"
    r"|^ted\s+(?:n[.°ºo]\s*)?\d+\s*/\s*\d{4}\b"
)
_DRAFT_SUFFIX = re.compile(r"(?:\(\s*minuta\s*\)|\[\s*minuta\s*\]|\s+[-–—]\s+minuta)\s*[.:]?$")
_RELATED_HEADINGS = (
    (TED_FUNCTION_DRAFT, r"minuta\b"),
    (TED_FUNCTION_EXTRACT, r"extrato\b"),
    (TED_FUNCTION_MEETING_MINUTES, r"ata(?: de reuniao| (?=termo\b|ted\b))\b|reuniao de trabalho\b"),
    (TED_FUNCTION_AMENDMENT, r"(?:(?:primeir[oa]|segund[oa]|terceir[oa]|\d+[.º°o]?)\s+|proposta de\s+)?(?:termo aditivo|aditivo ao)\b"),
    (TED_FUNCTION_WORK_PLAN, r"plano de trabalho(?=$|\s*[-–—:.(]|\s+(?:do\b|para\b|n[.°ºo]|\d))"),
    (TED_FUNCTION_RELATED, r"(?:oficio|relatorio|memorando|despacho|nota tecnica|informacao tecnica|portaria|e-mail)\b"),
)
_SECTION_START = re.compile(r"^(?:\d{1,2}\s*[.\-–—]\s*\D|clausula\s+(?:primeira|\d)|(?:do )?objeto\s*[:.])")
_INSTRUMENT_STRUCTURE = re.compile(
    r"(?:^|[.\n])\s*(?:\d{1,2}\s*[.\-–—]\s*)?"
    r"(?:objeto(?:\s*[:.]| do termo\b)|(?:dados cadastrais da )?unidade descentralizad(?:ora|a)\b|"
    r"clausula\s+(?:primeira|\d)|valor global\s*:|obrigacoes\b)"
)


@dataclass(frozen=True)
class TedClassification:
    """Auditable result limited to the existing family-specific V2 labels."""

    classification: str
    function: str
    resolved_class: str | None
    resolved_function: str | None
    reason: str
    evidence_source: str


def _normalized(value: Any) -> str:
    text = " ".join(maybe_fix_mojibake(str(value or "")).split())
    normalized = unicodedata.normalize("NFKD", text)
    return "".join(char for char in normalized if not unicodedata.combining(char)).lower()


def _table_cells(snapshot: Mapping[str, Any]) -> list[list[str]]:
    rows = []
    for table in snapshot.get("tables", []) or []:
        if not isinstance(table, Mapping):
            continue
        for row in table.get("rows", []) or []:
            cells = [_normalized(cell) for cell in (row if isinstance(row, list) else [row])]
            if any(cells):
                rows.append(cells)
    return rows


def _result(*, classification: ClassificationState, function: DocumentFunctionState, resolved_function: str | None, reason: str, evidence_source: str) -> TedClassification:
    return TedClassification(
        classification=classification.value,
        function=function.value,
        resolved_class=TED_CLASS if resolved_function else None,
        resolved_function=resolved_function,
        reason=reason,
        evidence_source=evidence_source,
    )


def _heading_function(heading: str) -> str | None:
    heading = re.sub(r"^(?:anexo|outros)\s*(?:[-–—:]\s*|\s+)", "", heading)
    for function, pattern in _RELATED_HEADINGS:
        if re.match(pattern, heading):
            return function
    if _INSTRUMENT_HEADING.match(heading):
        if _DRAFT_SUFFIX.search(heading):
            return TED_FUNCTION_DRAFT
        return TED_FUNCTION_INSTRUMENT
    return None


def _label_conflicts(label: str) -> bool:
    labels = [label, *re.split(r"\s+[-–—]\s+|[\[(]", label)[1:]]
    return any(_heading_function(part.strip()) not in {None, TED_FUNCTION_INSTRUMENT} for part in labels)


def classify_ted_snapshot(snapshot: Mapping[str, Any], *, chosen_documento: str = "") -> TedClassification:
    """Use the document heading and structure, with tree labels as secondary evidence."""
    title = _normalized(snapshot.get("title", ""))
    raw_text = maybe_fix_mojibake(str(snapshot.get("text", "") or ""))
    lines = [_normalized(line) for line in raw_text.splitlines() if line.strip()]
    table_rows = _table_cells(snapshot)
    content = "\n".join([*lines, *(cell for row in table_rows for cell in row)])

    if not content:
        if _TED_REFERENCE.search(title):
            return _result(
                classification=ClassificationState.CANDIDATE,
                function=DocumentFunctionState.NOT_EVALUATED,
                resolved_function=None,
                reason="ted.title_only_candidate",
                evidence_source="snapshot.title",
            )
        return _result(
            classification=ClassificationState.AMBIGUOUS,
            function=DocumentFunctionState.AMBIGUOUS,
            resolved_function=None,
            reason="ted.no_verifiable_content",
            evidence_source="none",
        )

    # The first structural section closes the heading. References in the body
    # (including headings for incorporated plans) do not redefine the document.
    headings = []
    for raw_line in raw_text[:1400].splitlines():
        line = _normalized(raw_line)
        if _SECTION_START.match(line):
            break
        function = _heading_function(line)
        if function:
            headings.append(function)
        elif line and headings:
            break
    evidence_source = "snapshot.text"
    if not headings and table_rows:
        headings = [function for cell in table_rows[0] if (function := _heading_function(cell))]
        evidence_source = "snapshot.tables"

    declared = headings[0] if headings else None
    if declared and declared != TED_FUNCTION_INSTRUMENT:
        return _result(
            classification=ClassificationState.RELATED,
            function=DocumentFunctionState.RELATED,
            resolved_function=declared,
            reason="ted.content.related_document" if declared == TED_FUNCTION_RELATED else f"ted.content.{declared.removeprefix('ted.')}",
            evidence_source=evidence_source,
        )

    if declared == TED_FUNCTION_INSTRUMENT:
        conflicts = [
            source for source, conflict in (
                (evidence_source, any(function != declared for function in headings)),
                ("snapshot.title", _label_conflicts(title)),
                ("collection.chosen_documento", _label_conflicts(_normalized(chosen_documento))),
            ) if conflict
        ]
        if conflicts:
            return _result(
                classification=ClassificationState.AMBIGUOUS,
                function=DocumentFunctionState.AMBIGUOUS,
                resolved_function=None,
                reason=TED_REASON_CONFLICTING_HEADINGS,
                evidence_source=conflicts[0],
            )
        if _INSTRUMENT_STRUCTURE.search(content):
            return _result(
                classification=ClassificationState.CONFIRMED,
                function=DocumentFunctionState.INSTRUMENT,
                resolved_function=TED_FUNCTION_INSTRUMENT,
                reason="ted.content.instrument",
                evidence_source=evidence_source,
            )
        return _result(
            classification=ClassificationState.AMBIGUOUS,
            function=DocumentFunctionState.AMBIGUOUS,
            resolved_function=None,
            reason="ted.content.insufficient_instrument_structure",
            evidence_source=evidence_source,
        )

    if _TED_REFERENCE.search(content):
        return _result(
            classification=ClassificationState.AMBIGUOUS,
            function=DocumentFunctionState.AMBIGUOUS,
            resolved_function=None,
            reason="ted.content.insufficient_instrument_evidence",
            evidence_source="snapshot.text_or_tables",
        )

    return _result(
        classification=ClassificationState.AMBIGUOUS,
        function=DocumentFunctionState.AMBIGUOUS,
        resolved_function=None,
        reason="ted.content.unclassified",
        evidence_source="snapshot.text_or_tables",
    )
