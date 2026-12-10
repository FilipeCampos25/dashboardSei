from __future__ import annotations

import re
import unicodedata
from datetime import date

from app.services.field_states import FieldResult, FieldState
from app.services.gold_contracts import EvidenceLocation, FieldEvidence, SourceKind
from app.services.normalization_contract import DocumentIdentity


_MONTHS = {
    form: month
    for month, name in enumerate(
        "janeiro fevereiro marco abril maio junho julho agosto setembro outubro novembro dezembro".split(), 1
    )
    for form in (name, name[:3])
}
_MONTH = "(?:" + "|".join((*_MONTHS, "março")) + ")"
DATE_TOKEN = (
    rf"(?<!\w)(?:\d{{4}}-\d{{2}}-\d{{2}}|\d{{1,2}}\s*[./-]\s*\d{{1,2}}\s*[./-]\s*\d{{4}}"
    rf"|\d{{1,2}}[º°o]?\s+de\s+{_MONTH}\s+de\s+\d{{4}}"
    rf"|{_MONTH}\s*(?:(?:/|de)\s*)?\d{{2,4}}|\d{{1,2}}\s*/\s*\d{{4}}|\d{{4}})(?!\w)"
)


def parse_document_date(raw: str) -> tuple[str, str]:
    """Return the normalized token and its original precision."""
    text = "".join(c for c in unicodedata.normalize("NFKD", raw.lower()) if not unicodedata.combining(c))
    text = " ".join(text.split())
    year, month, day = 0, 0, 0
    precision = "dia"
    if match := re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", text):
        year, month, day = map(int, match.groups())
    elif match := re.fullmatch(r"(\d{1,2})\s*([./-])\s*(\d{1,2})\s*\2\s*(\d{4})", text):
        day, month, year = (int(match[i]) for i in (1, 3, 4))
    elif match := re.fullmatch(rf"(\d{{1,2}})[o°]?\s+de\s+({_MONTH})\s+de\s+(\d{{4}})", text):
        day, month, year = int(match[1]), _MONTHS[match[2]], int(match[3])
    elif match := re.fullmatch(rf"({_MONTH})\s*(?:(?:/|de)\s*)?(\d{{2}}|\d{{4}})", text):
        month, year = _MONTHS[match[1]], int(match[2])
        if len(match[2]) == 2:
            year += 2000 if year < 70 else 1900
        precision = "mes"
    elif match := re.fullmatch(r"(\d{1,2})\s*/\s*(\d{4})", text):
        month, year = int(match[1]), int(match[2])
        precision = "mes"
    elif re.fullmatch(r"\d{4}", text) and int(text):
        return text, "ano"
    try:
        if precision == "mes":
            return date(year, month, 1).isoformat()[:7], precision
        return date(year, month, day).isoformat(), precision
    except ValueError:
        return "", "invalida"


def complete_document_date(raw: str) -> str:
    value, precision = parse_document_date(raw)
    return value if precision == "dia" else ""


_SIGNATURE = re.compile(
    r"(?im)(?:^|(?<=\.))\s*(?:documento\s+)?assinad[oa]"
    r"(?:\s+(?:eletronicamente|digitalmente)(?:\s+por\b"
    r"(?:(?!\b(?:documento\s+assinado|a\s+autenticidade)\b)[^;]){1,230}?)?)?"
    rf"\s+em\s+(?P<date>{DATE_TOKEN})",
)


def signature_observations(text: str) -> list[tuple[str, str, str, int]]:
    return [(*parse_document_date(match['date']), match['date'], match.start('date'))
            for match in _SIGNATURE.finditer(text or "")]


def signature_dates(observations: list[tuple[str, str, str, int]]) -> list[str]:
    return list(dict.fromkeys(value for value, precision, _, _ in observations if precision == "dia"))


def adjudicate_signature(dates: list[str], *, last_explicit: bool = False) -> str:
    return max(dates) if dates and (len(dates) == 1 or last_explicit) else ""


def signature_field_result(
    field_name: str,
    value: str,
    observations: list[tuple[str, str, str, int]],
    identity: DocumentIdentity,
    source_path: str | None,
    family: str,
    absent_state: FieldState = FieldState.NOT_EVALUATED,
) -> FieldResult:
    state = absent_state
    if value:
        state = FieldState.PRESENT
    elif field_name == "data_assinatura" and len(signature_dates(observations)) > 1:
        state = FieldState.CONFLICT
    elif observations:
        state = FieldState.UNRESOLVED
    return FieldResult(field_name, state, value or None, tuple(
        FieldEvidence(
            field_name=field_name, source_kind=SourceKind.DOCUMENT, source_document=identity,
            raw_evidence=token, rule_id=f"{family}.assinatura.eletronica.{precision}",
            location=EvidenceLocation(source_path=source_path, section="assinaturas", position=position),
        ) for _, precision, token, position in observations
    ))
