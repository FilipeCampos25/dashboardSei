"""Material evidence for the candidates already selected by the dashboard."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable

from app.services import act_normalizer, pt_normalizer
from app.services.artifact_references import artifact_reference
from app.services.dashboard_field_resolver import FieldCandidate, FieldResolution
from app.services.gold_contracts import EvidenceLocation, FieldEvidence, SourceKind
from app.services.normalization_contract import DocumentIdentity
from app.services.portable_paths import PortablePathError


PREVIEW_CSV = "parcerias_vigentes_latest.csv"
_ARTIFACTS = {
    "act": ("act_classificacao_latest.csv", "act_normalizado.v2.json"),
    "pt": ("pt_auditoria_latest.csv", "pt_normalizado.v2.json"),
    "admin": ("memorando_normalizado_latest.csv", "documento_administrativo_normalizado.v2.json"),
    "ted": ("ted_normalizado_latest.csv", "ted_normalizado.v2.json"),
}
_ACT_ENDPOINTS = {"data_inicio_vigencia": "vigencia_inicio", "data_fim_vigencia": "vigencia_fim"}


def field_candidate(
    field_name: str, value: Any, source: str, function: str, relation: str,
    row: dict, *columns: str, components: dict[str, tuple[str, ...]] | None = None,
    transformations: dict[str, str] | None = None,
) -> FieldCandidate:
    components = components or {}
    columns += tuple(column for group in components.values() for column in group)
    return FieldCandidate(field_name, value, source, function, relation, {
        "row": row,
        "inputs": {column: row[column] for column in columns if row.get(column)},
        "components": components,
        "transformations": transformations or {},
    })


def _text(value: Any) -> str:
    return " ".join(str(value).split()) if value is not None else ""


def _identity(value: dict | None) -> dict | None:
    if not isinstance(value, dict):
        return None
    identity = DocumentIdentity.from_dict(value)
    if identity.canonical_identity is None:
        return None
    return {key: val for key, val in identity.to_dict().items() if key != "source_url"}


def _snapshot_identity(payload: dict) -> DocumentIdentity:
    persisted = payload.get("identity")
    persisted = persisted if isinstance(persisted, dict) else payload
    return DocumentIdentity.from_dict({**persisted, "process_id": persisted.get("process_id") or payload.get("processo")})


class DashboardProvenance:
    def __init__(self, root: Path, read_json: Callable[[Path], dict], normalize_process: Callable[[str], str],
                 pt_previews: dict):
        self.root = root.resolve()
        self.read_json = read_json
        self.normalize_process = normalize_process
        self.pt_previews = pt_previews
        self.sidecars: dict = {}
        self.snapshots: dict = {}

    def _reference(self, raw_path: str | None) -> str | None:
        if raw_path:
            try:
                ref = artifact_reference(raw_path, self.root)
                if ref.resolve(self.root).is_file():
                    return ref.relative_path
            except PortablePathError:
                return None
        return None

    def _records(self, family: str, process: str, path: str) -> list[dict]:
        if family not in self.sidecars:
            index: dict[tuple[str, str], list[dict]] = {}
            records = self.read_json(self.root / "v2" / _ARTIFACTS[family][1]).get("records", [])
            for record in records if isinstance(records, list) else []:
                if not isinstance(record, dict):
                    continue
                identity = _identity(record.get("identity", {}))
                if identity is None:
                    continue
                paths = {record.get("legacy_json_name")}
                for field in record.get("fields", []):
                    for evidence in field.get("evidences", []):
                        if _identity(evidence.get("source_document")) == identity:
                            paths.add((evidence.get("location") or {}).get("source_path"))
                for ref in {self._reference(raw) for raw in paths} - {None}:
                    key = (self.normalize_process(identity["process_id"]), ref)
                    index.setdefault(key, []).append(record)
            self.sidecars[family] = index
        return self.sidecars[family].get((process, path), [])

    def _snapshot(self, family: str, path: str, process: str, rebuild: bool) -> tuple[dict, dict | None]:
        key = (family, path)
        if key not in self.snapshots:
            self.snapshots[key] = (self.read_json(self.root / path), None)
        payload, detailed = self.snapshots[key]
        snapshot = payload.get("snapshot")
        identity = _snapshot_identity(payload)
        payload_process = identity.process_id
        if payload_process and self.normalize_process(payload_process) != process:
            return {}, None
        if rebuild and detailed is None and isinstance(snapshot, dict) and snapshot:
            known_identity = identity if identity.canonical_identity else None
            try:
                if family == "act":
                    record = act_normalizer.build_normalized_record(payload, self.root / path)
                    detailed = act_normalizer.build_act_v2_record(record, payload, source_path=path, identity=known_identity)
                elif family == "pt":
                    preview = self.pt_previews.get(_text(payload.get("processo")), {})
                    record = pt_normalizer.build_normalized_record(payload, preview, self.root / path)
                    detailed = pt_normalizer.build_pt_v2_record(record, payload, preview, source_path=path, identity=known_identity)
            except (AttributeError, KeyError, TypeError, ValueError):
                # Historical snapshots can lack the shape required by the current extractor.
                # Keep the published value and report the unavailable material evidence.
                detailed = {}
            self.snapshots[key] = payload, detailed
        return payload, detailed

    def _observations(self, field: dict, process: str) -> list[dict]:
        observations = []
        for item in field.get("evidences", []):
            observation = dict(item)
            document = item.get("source_document") or {}
            if document and self.normalize_process(document.get("process_id", "")) != process:
                continue
            observation["source_document"] = _identity(document)
            if item.get("location"):
                observation["location"] = {
                    **item["location"], "source_path": self._reference(item["location"].get("source_path")),
                }
            location = observation.get("location") or {}
            kind = item.get("source_kind")
            rule = item.get("rule_id") or ""
            observation["origin"] = (
                "table" if location.get("table_index") is not None else
                "text" if (location.get("position") is not None or ".text." in rule or rule.endswith("_textual")
                           or rule.startswith(("act.numero.header.", "clausula_objeto"))) else kind
            )
            if rule.endswith(".preview_enrichment"):
                observation["role"] = "alternative"
            observations.append(observation)
        return observations

    def candidate(self, candidate: FieldCandidate) -> dict:
        row = candidate.evidence["row"]
        inputs = candidate.evidence["inputs"]
        transformations = candidate.evidence["transformations"]
        process = self.normalize_process(row.get("processo", ""))
        family = candidate.function.split(".", 1)[0]
        result = {
            "value": candidate.value, "source": candidate.source, "function": candidate.function,
            "relation": candidate.relation, "inputs": inputs, "transformations": transformations,
            "source_record": None, "fields": {}, "provenance_status": "unverifiable", "diagnostics": [],
        }
        if candidate.evidence["components"]:
            result["input_components"] = candidate.evidence["components"]
        preview_via_pt = family == "pt" and candidate.source == "preview_fallback" and candidate.field_name in {"parceiro", "objeto"}
        if family == "preview" or preview_via_pt:
            path = self._reference(PREVIEW_CSV)
            if preview_via_pt:
                # PT can carry a preview scalar. Its material source stays the same
                # even when equally ranked PT rows appear in a different order.
                result["selection_input"] = {"source_path": self._reference(_ARTIFACTS["pt"][0]), "layer": "normalized_csv"}
                preview = self.pt_previews.get(row.get("processo", ""), {})
                if any(_text(preview.get(column)) != _text(value) for column, value in inputs.items()):
                    path = None
            evidence = FieldEvidence(candidate.field_name, source_kind=SourceKind.PREVIEW,
                                     location=EvidenceLocation(source_path=path),
                                     raw_evidence=next(iter(inputs.values()), None))
            result["source_record"] = {"process_id": process, "source_path": path, "layer": "preview"}
            result["fields"] = {column: {"evidences": self._observations({"evidences": [evidence.to_dict()]}, process)}
                                for column in inputs}
            result["provenance_status"] = "verified" if path else "unverifiable"
            if not path:
                result["diagnostics"].append("preview_input_not_recoverable")
            return result

        csv_name = _ARTIFACTS[family][0]
        path = self._reference(row.get("candidate_json_path") or row.get("json_path"))
        result["source_record"] = {
            "process_id": process, "source_path": self._reference(csv_name), "layer": "normalized_csv",
            "validation_status": row.get("validation_status") or None,
            "publication_status": row.get("publication_status") or None,
            "canonical_state": row.get("canonical_state") or None,
            "source_document": None, "source_artifact": path,
        }
        if path is None:
            result["diagnostics"].append("source_artifact_not_resolved")
            return result
        records = self._records(family, process, path)
        legacy_act_period = family == "act" and candidate.field_name in {
            "vigencia", "act_data_inicio_vigencia", "act_data_fim_vigencia",
        }
        payload, detailed = self._snapshot(family, path, process, legacy_act_period or not records)
        if not payload:
            result["source_record"]["source_artifact"] = None
            result["diagnostics"].append("source_artifact_unreadable_or_outside_process")
            return result
        identity = _identity(_snapshot_identity(payload).to_dict()) or _identity((detailed or {}).get("identity"))
        if identity:
            records = [record for record in records if _identity(record.get("identity")) == identity]
        if len(records) > 1:
            result["provenance_status"] = "ambiguous"
            result["diagnostics"].append("multiple_sidecar_records_for_source_artifact")
            return result
        record = records[0] if records else detailed or {}
        result["source_record"]["source_document"] = identity or _identity(record.get("identity"))
        semantic = record.get("semantic_state") or {}
        if records:
            result["source_record"]["semantic_state"] = semantic
            if record.get("document_gold_decision"):
                result["source_record"]["document_publication"] = record["document_gold_decision"]["semantic_state"]["publication"]

        if candidate.source == "ted_api_payload":
            result["fields"] = {column: {"evidences": self._observations({"evidences": [FieldEvidence(
                column, source_kind=SourceKind.EXTERNAL, rule_id="dashboard.ted.snapshot_api_payload",
                location=EvidenceLocation(source_path=path, section="snapshot.api_payload"), raw_evidence=_text(value),
            ).to_dict()]}, process)} for column, value in inputs.items()}
            result["provenance_status"] = "verified"
            return result

        fields = {field["field_name"]: field for field in record.get("fields", [])}
        # An ACT sidecar can use a related publication. The dashboard reads the legacy row.
        if legacy_act_period:
            related = {}
            for name, field in fields.items():
                if name in _ACT_ENDPOINTS.values() and any(
                    item.get("source_kind") == "related_document" for item in field.get("evidences", [])
                ):
                    related[name] = {
                        "value": field.get("value"), "state": field["state"],
                        "evidences": self._observations(field, process),
                    }
            if related:
                result["related_v2_fields"] = related
            fields = {field["field_name"]: field for field in (detailed or {}).get("fields", [])}
        for column, value in inputs.items():
            name = _ACT_ENDPOINTS.get(column, column) if family == "act" else column
            field = fields.get(name, {})
            if not field or _text(field.get("value")) != _text(value):
                continue
            observations = self._observations(field, process)
            if family == "act" and name in _ACT_ENDPOINTS.values() and any(
                evidence["source_kind"] == "derived" for evidence in observations
            ):
                anchor = {"assinatura": "datas_assinatura", "publicacao": "data_publicacao"}.get(row.get("vigencia_rule_anchor"))
                observations += self._observations(fields.get(anchor, {}), process)
            if family == "pt" and detailed:
                preview = self.pt_previews.get(_text(payload.get("processo")), {})
                preview_field = "vigencia" if name in {"vigencia_inicio", "vigencia_fim"} else name
                for observation in observations:
                    if observation["source_kind"] == "preview" and preview.get(preview_field) and (
                        _text(observation.get("raw_evidence")) == _text(preview[preview_field])
                    ):
                        observation["location"] = EvidenceLocation(source_path=self._reference(PREVIEW_CSV)).to_dict()
            result["fields"][column] = {"state": field["state"], "evidences": observations}

        unverified = [column for column in inputs if not any(
            observation.get("role") != "alternative"
            for observation in result["fields"].get(column, {}).get("evidences", [])
        )]
        if inputs and not unverified:
            result["provenance_status"] = "verified"
        elif inputs:
            result["provenance_status"] = "incomplete"
            result["diagnostics"].extend(f"material_evidence_not_reproduced:{column}" for column in unverified)
        return result

    def projection(self, candidate: FieldCandidate) -> dict:
        audit = self.candidate(candidate) if candidate.value else {"source": "missing", "provenance_status": "absent"}
        return {**audit, "consolidation_rule": f"dashboard.projection.{candidate.field_name}"}

    def resolution(self, resolution: FieldResolution) -> dict:
        if resolution.winner is None:
            return {"state": resolution.state, "provenance_status": "absent", "selected": None, "alternatives": []}
        selected = self.candidate(resolution.winner)
        return {
            "state": resolution.state, "provenance_status": selected["provenance_status"], "selected": selected,
            "alternatives": [self.candidate(candidate) for candidate in resolution.considered[1:]],
        }
