from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional

from app.documents.common import (
    acquisition_recovery_payload,
    acquisition_state_payload,
    build_basic_tracking_record,
    derive_search_outcome_status,
    sanitize_snapshot,
    sanitize_text_payload,
    save_snapshot_json,
)
from app.documents.types import DocumentTypeSpec
from app.output import csv_writer
from app.services.act_normalizer import (
    PUBLICATION_STATUS_GOLD,
    PUBLICATION_STATUS_SILVER,
    classify_cooperation_snapshot,
    export_normalized_csv,
)
from app.services.dashboard_exporter import export_dashboard_ready_csv
from app.services.normalization_contract import (
    CONFIDENCE_HIGH,
    CONFIDENCE_MEDIUM,
    SOURCE_DERIVED,
    SOURCE_DOCUMENT_TEXT,
    SOURCE_MISSING,
    build_document_contract,
    make_field,
    make_missing_field,
)


class CooperationDocumentHandler:
    def __init__(self, *, status_filename: str, export_act_normalized: bool = False) -> None:
        self._tracking_records: List[Dict[str, Any]] = []
        self._candidate_discoveries: List[Dict[str, Any]] = []
        self._status_filename = status_filename
        self._export_act_normalized = export_act_normalized

    def reset_run(self) -> None:
        self._tracking_records = []
        self._candidate_discoveries = []

    def record_candidate_discovery(
        self,
        *,
        processo: str,
        title: str,
        source: str,
        tree_score: int = 0,
        matched_terms: Optional[List[str]] = None,
        disposition: str = "discovered",
    ) -> None:
        normalized_key = (processo.strip(), source.strip(), " ".join(title.lower().split()))
        if any(
            (str(item.get("processo", "")).strip(), str(item.get("source", "")).strip(), " ".join(str(item.get("title", "")).lower().split()))
            == normalized_key
            for item in self._candidate_discoveries
        ):
            return
        self._candidate_discoveries.append(
            {
                "processo": processo,
                "title": title,
                "source": source,
                "tree_score": tree_score,
                "matched_terms": "|".join(matched_terms or []),
                "disposition": disposition,
            }
        )

    def process_snapshot(
        self,
        *,
        spec: DocumentTypeSpec,
        processo: str,
        protocolo_documento: str,
        snapshot: dict[str, Any],
        collection_context: Optional[dict[str, Any]] = None,
        analysis: Optional[dict[str, Any]] = None,
        output_dir: Path,
        logger: Any,
        settings: Any,
    ) -> Optional[Path]:
        csv_writer.ensure_output_dir(output_dir)
        snapshot = sanitize_snapshot(snapshot)
        classification_request = "administrativo" if spec.key == "memorando" else spec.key
        analysis = analysis or classify_cooperation_snapshot(
            snapshot, classification_request, collection_context, processo=processo
        )
        resolved_document_type = analysis.get("resolved_document_type", "")
        requested_type = (
            resolved_document_type
            if spec.key == "memorando" and analysis.get("doc_class") in spec.accepted_doc_classes
            else classification_request
        )
        snapshot_prefix = analysis.get("requested_snapshot_prefix", spec.snapshot_prefix)
        snapshot_output_dir = output_dir
        filename_suffix = None
        if spec.key == "act":
            snapshot_output_dir = output_dir / "candidates"
            filename_suffix = self._build_act_candidate_filename_suffix(
                snapshot=snapshot,
                collection_context=collection_context,
                analysis=analysis,
            )
        output_path = save_snapshot_json(
            spec=spec,
            processo=processo,
            protocolo_documento=protocolo_documento,
            snapshot=snapshot,
            output_dir=snapshot_output_dir,
            logger=logger,
            snapshot_prefix_override=snapshot_prefix,
            filename_suffix=filename_suffix,
            extra_payload={
                "document_family": "cooperacao",
                "resolved_document_type": resolved_document_type,
                "snapshot_prefix": snapshot_prefix,
                "requested_type": requested_type,
                "collection": collection_context or {},
                "analysis": analysis,
            },
        )
        record = build_basic_tracking_record(
            spec=spec,
            processo=processo,
            protocolo_documento=protocolo_documento,
            snapshot=snapshot,
            output_path=output_path,
            collection_context=collection_context,
        )
        record.update(
            {
                "requested_type": requested_type,
                "doc_class": analysis.get("doc_class", ""),
                "resolved_document_type": resolved_document_type,
                "snapshot_prefix": snapshot_prefix,
                "is_canonical_candidate": bool(analysis.get("is_canonical_candidate")),
                "validation_status": analysis.get("validation_status", ""),
                "publication_status": analysis.get("publication_status", ""),
                "normalization_status": analysis.get("normalization_status", ""),
                "discard_reason": analysis.get("discard_reason", ""),
                "classification_reason": analysis.get("classification_reason", ""),
            }
        )
        self._tracking_records.append(record)
        logger.info(
            "Processo %s: snapshot %s extraido (texto_chars=%d, tabelas=%d, doc_class=%s).",
            processo,
            spec.log_label,
            len(snapshot.get("text", "") or ""),
            len(snapshot.get("tables", []) or []),
            analysis.get("doc_class", ""),
        )
        return output_path

    def _build_act_candidate_filename_suffix(
        self,
        *,
        snapshot: Dict[str, Any],
        collection_context: Optional[Dict[str, Any]],
        analysis: Dict[str, Any],
    ) -> str:
        context = collection_context or {}
        found_in = str(context.get("found_in", "") or "unknown")
        selection_detail = str(context.get("selection_detail", "") or "")
        rank = ""
        for pattern in (r"\bposition=(\d+)", r"\brank=(\d+)"):
            match = re.search(pattern, selection_detail)
            if match:
                rank = match.group(1).zfill(3)
                break
        if not rank:
            rank = "000"

        url = str(snapshot.get("url", "") or "")
        document_id = ""
        for key in ("id_documento", "id_anexo", "id_procedimento"):
            match = re.search(rf"[?&]{key}=([^&]+)", url)
            if match and match.group(1):
                document_id = f"{key}_{match.group(1)}"
                break
        if not document_id:
            digest_source = "|".join(
                str(part or "")
                for part in (
                    found_in,
                    selection_detail,
                    context.get("chosen_documento", ""),
                    snapshot.get("title", ""),
                    url,
                )
            )
            document_id = hashlib.sha1(digest_source.encode("utf-8", errors="ignore")).hexdigest()[:10]

        doc_class = str(analysis.get("doc_class", "") or "unknown")
        return f"{found_in}_rank_{rank}_{document_id}_{doc_class}"

    def record_search_outcome(
        self,
        *,
        spec: DocumentTypeSpec,
        processo: str,
        collection_context: dict[str, Any],
    ) -> None:
        sanitized_context = sanitize_text_payload(collection_context)
        context = sanitized_context if isinstance(sanitized_context, dict) else collection_context
        outcome_status = derive_search_outcome_status(context)
        acquisition_state = acquisition_state_payload(context)
        recovery = acquisition_recovery_payload(acquisition_state, {
            "code": context.get("acquisition_diagnostic_code", ""),
            "stage": context.get("acquisition_diagnostic_stage", ""),
        })
        self._tracking_records.append(
            {
                "captured_at": context.get("captured_at", ""),
                "document_type": spec.key,
                "requested_type": spec.key,
                "processo": processo,
                "documento": context.get("chosen_documento", ""),
                "process_id": context.get("process_id", processo),
                "document_id": context.get("document_id"),
                "candidate_id": context.get("candidate_id"),
                "source_url": context.get("source_url"),
                "found": bool(context.get("found")),
                "found_in": context.get("found_in", ""),
                "search_term": context.get("search_term", ""),
                "results_count": context.get("results_count", 0),
                "chosen_documento": context.get("chosen_documento", ""),
                "selection_reason": context.get("selection_reason", ""),
                "selection_detail": context.get("selection_detail", ""),
                "snapshot_mode": "",
                "text_chars": 0,
                "tables_count": 0,
                "extraction_error": context.get("extraction_error", ""),
                "json_path": "",
                "rejected_snapshot_path": context.get("rejected_snapshot_path", ""),
                "doc_class": "",
                "resolved_document_type": "",
                "snapshot_prefix": "",
                "is_canonical_candidate": False,
                "validation_status": outcome_status["validation_status"],
                "publication_status": PUBLICATION_STATUS_SILVER,
                "normalization_status": outcome_status["normalization_status"],
                "discard_reason": outcome_status["discard_reason"],
                "classification_reason": "",
                "acquisition_state": acquisition_state,
                "acquisition_state_v2": json.dumps(acquisition_state, sort_keys=True),
                "acquisition_diagnostic_code": context.get("acquisition_diagnostic_code", ""),
                "acquisition_diagnostic_stage": context.get("acquisition_diagnostic_stage", ""),
                "acquisition_issue_code": recovery["issue_code"],
                "acquisition_root_cause": recovery["root_cause"],
                "acquisition_recoverable": recovery["recoverable"],
            }
        )

    def record_extraction_failure(
        self,
        *,
        spec: DocumentTypeSpec,
        processo: str,
        protocolo_documento: str,
        collection_context: dict[str, Any],
    ) -> None:
        sanitized_context = sanitize_text_payload(collection_context)
        context = sanitized_context if isinstance(sanitized_context, dict) else collection_context
        acquisition_state = acquisition_state_payload(context)
        recovery = acquisition_recovery_payload(acquisition_state, {
            "code": context.get("acquisition_diagnostic_code", ""),
            "stage": context.get("acquisition_diagnostic_stage", ""),
        })
        self._tracking_records.append(
            {
                "captured_at": context.get("captured_at", ""),
                "document_type": spec.key,
                "requested_type": spec.key,
                "processo": processo,
                "documento": protocolo_documento,
                "process_id": context.get("process_id", processo),
                "document_id": context.get("document_id"),
                "candidate_id": context.get("candidate_id"),
                "source_url": context.get("source_url"),
                "found": bool(context.get("found")),
                "found_in": context.get("found_in", ""),
                "search_term": context.get("search_term", ""),
                "results_count": context.get("results_count", 0),
                "chosen_documento": context.get("chosen_documento", protocolo_documento),
                "selection_reason": context.get("selection_reason", ""),
                "selection_detail": context.get("selection_detail", ""),
                "snapshot_mode": "",
                "text_chars": 0,
                "tables_count": 0,
                "extraction_error": context.get("extraction_error", ""),
                "json_path": "",
                "rejected_snapshot_path": context.get("rejected_snapshot_path", ""),
                "doc_class": "",
                "resolved_document_type": "",
                "snapshot_prefix": "",
                "is_canonical_candidate": False,
                "validation_status": "extraction_failure",
                "publication_status": PUBLICATION_STATUS_SILVER,
                "normalization_status": "extraction_failure",
                "discard_reason": "extraction_failure",
                "classification_reason": "",
                "acquisition_state": acquisition_state,
                "acquisition_state_v2": json.dumps(acquisition_state, sort_keys=True),
                "acquisition_diagnostic_code": context.get("acquisition_diagnostic_code", ""),
                "acquisition_diagnostic_stage": context.get("acquisition_diagnostic_stage", ""),
                "acquisition_issue_code": recovery["issue_code"],
                "acquisition_root_cause": recovery["root_cause"],
                "acquisition_recoverable": recovery["recoverable"],
            }
        )

    def finalize_run(
        self,
        *,
        spec: DocumentTypeSpec,
        output_dir: Path,
        logger: Any,
        settings: Any,
    ) -> None:
        if not self._tracking_records:
            return

        csv_writer.ensure_output_dir(output_dir)
        export_result: Dict[str, Any] = {}
        if self._export_act_normalized:
            try:
                export_result = export_normalized_csv(
                    output_dir,
                    logger=logger,
                    tracking_records=self._tracking_records,
                )
            except Exception as exc:
                logger.warning("Falha ao gerar CSV %s normalizado (%s).", spec.log_label, exc)
        # `*_status_execucao_latest.csv` e uma trilha operacional da coleta, nao a base final da dashboard.
        columns = [
            "captured_at",
            "document_type",
            "requested_type",
            "processo",
            "documento",
            "process_id",
            "document_id",
            "candidate_id",
            "source_url",
            "acquisition_state_v2",
            "acquisition_diagnostic_code",
            "acquisition_diagnostic_stage",
            "acquisition_issue_code",
            "acquisition_root_cause",
            "acquisition_recoverable",
            "found",
            "found_in",
            "search_term",
            "results_count",
            "chosen_documento",
            "selection_reason",
            "selection_detail",
            "snapshot_mode",
            "text_chars",
            "tables_count",
            "extraction_error",
            "doc_class",
            "resolved_document_type",
            "snapshot_prefix",
            "is_canonical_candidate",
            "validation_status",
            "publication_status",
            "normalization_status",
            "discard_reason",
            "canon_rejection_reason",
            "classification_reason",
            "canonical_state",
            "canonical_reason",
            "canonical_selection_reason",
            "json_path",
            "rejected_snapshot_path",
        ]
        status_path = output_dir / self._status_filename
        csv_writer.write_csv(self._tracking_records, status_path, columns=columns)
        if spec.key == "act":
            csv_writer.write_csv(
                self._candidate_discoveries,
                output_dir / "act_candidate_discoveries_latest.csv",
                columns=["processo", "title", "source", "tree_score", "matched_terms", "disposition"],
            )
        if spec.key == "memorando":
            # Compatibility alias: unlike the family status above, this legacy
            # filename contains only records whose resolved class is memorando.
            memorando_records = [
                record for record in self._tracking_records
                if record.get("doc_class") == "memorando"
            ]
            csv_writer.write_csv(
                memorando_records,
                output_dir / "memorando_status_execucao_latest.csv",
                columns=columns,
            )
        logger.info(
            "Relatorio %s gerado: total=%d arquivo=%s",
            spec.log_label,
            len(self._tracking_records),
            status_path,
        )
        if not self._export_act_normalized:
            if spec.key == "memorando":
                try:
                    from app.services.documento_administrativo_normalizer import export_normalized_csv as export_admin_normalized_csv

                    export_admin_normalized_csv(output_dir, records=self._tracking_records, logger=logger)
                except Exception as exc:
                    logger.warning("Falha ao gerar CSV %s normalizado (%s).", spec.log_label, exc)
                try:
                    export_dashboard_ready_csv(output_dir, logger=logger)
                except Exception as exc:
                    logger.warning("Falha ao gerar CSV dashboard_ready_latest.csv (%s).", exc)
                return
            if spec.key == "ted":
                try:
                    from app.services.ted_normalizer import export_normalized_csv as export_ted_normalized_csv

                    export_ted_normalized_csv(output_dir, records=self._tracking_records, logger=logger)
                except Exception as exc:
                    logger.warning("Falha ao gerar CSV %s normalizado (%s).", spec.log_label, exc)
                try:
                    export_dashboard_ready_csv(output_dir, logger=logger)
                except Exception as exc:
                    logger.warning("Falha ao gerar CSV dashboard_ready_latest.csv (%s).", exc)
                return
            self._export_published_manifest(spec=spec, output_dir=output_dir)
            try:
                export_dashboard_ready_csv(output_dir, logger=logger)
            except Exception as exc:
                logger.warning("Falha ao gerar CSV dashboard_ready_latest.csv (%s).", exc)
            return
        if export_result.get("latest_path"):
            logger.info(
                "Relatorio %s normalizado gerado: registros=%d latest=%s auditoria=%s",
                spec.log_label,
                int(export_result.get("records", 0) or 0),
                export_result["latest_path"],
                export_result.get("audit_path", ""),
            )
        try:
            from app.services.act_shadow_scoring import export_shadow_report

            export_shadow_report(output_dir, logger=logger)
        except Exception as exc:
            logger.warning("Falha ao gerar auditoria shadow de ACT (%s).", exc)
        try:
            export_dashboard_ready_csv(output_dir, logger=logger)
        except Exception as exc:
            logger.warning("Falha ao gerar CSV dashboard_ready_latest.csv (%s).", exc)

    def _export_published_manifest(self, *, spec: DocumentTypeSpec, output_dir: Path) -> None:
        # Manifesto gold enxuto para familias que nao possuem normalizacao rica nesta rodada.
        published_rows = [
            self._build_published_manifest_row(record=record, spec=spec)
            for record in self._tracking_records
            if record.get("publication_status") == PUBLICATION_STATUS_GOLD and record.get("json_path")
        ]
        filename = f"{spec.key}_normalizado_latest.csv"
        csv_writer.write_csv(
            published_rows,
            output_dir / filename,
            columns=[
                "captured_at",
                "requested_type",
                "processo",
                "documento",
                "process_id",
                "document_id",
                "candidate_id",
                "source_url",
                "resolved_document_type",
                "selection_reason",
                "classification_reason",
                "validation_status",
                "publication_status",
                "snapshot_mode",
                "json_path",
            ],
        )

    def _build_published_manifest_row(self, *, record: Dict[str, Any], spec: DocumentTypeSpec) -> Dict[str, Any]:
        row = {
            "captured_at": record.get("captured_at", ""),
            "requested_type": record.get("requested_type", spec.key),
            "processo": record.get("processo", ""),
            "documento": record.get("documento", ""),
            "process_id": record.get("process_id", ""),
            "document_id": record.get("document_id"),
            "candidate_id": record.get("candidate_id"),
            "source_url": record.get("source_url"),
            "resolved_document_type": record.get("resolved_document_type", ""),
            "selection_reason": record.get("selection_reason", ""),
            "classification_reason": record.get("classification_reason", ""),
            "validation_status": record.get("validation_status", ""),
            "publication_status": record.get("publication_status", ""),
            "snapshot_mode": record.get("snapshot_mode", ""),
            "json_path": record.get("json_path", ""),
        }
        primary_field_name = "documento_administrativo" if spec.key not in {"memorando", "ted"} else spec.key
        documento = str(record.get("documento", "") or "")
        fields = {
            primary_field_name: make_field(
                value=documento,
                raw_value=documento,
                source_type=SOURCE_DOCUMENT_TEXT if documento else SOURCE_MISSING,
                confidence=CONFIDENCE_HIGH,
                rule_id=f"{spec.key}.manifest.documento",
            )
            if documento
            else make_missing_field(rule_id=f"{spec.key}.manifest.documento"),
            "json_path": make_field(
                value=str(record.get("json_path", "") or ""),
                raw_value=str(record.get("json_path", "") or ""),
                source_type=SOURCE_DOCUMENT_TEXT,
                confidence=CONFIDENCE_HIGH,
                rule_id=f"{spec.key}.manifest.json_path",
            ),
        }
        if spec.key == "ted":
            fields.update(self._build_ted_manifest_fields(record))
        row["normalization_contract"] = build_document_contract(
            processo=str(row.get("processo", "") or ""),
            requested_type=str(row.get("requested_type", "") or spec.key),
            resolved_document_type=str(row.get("resolved_document_type", "") or ""),
            documento=str(row.get("documento", "") or "") or None,
            found=True,
            is_canonical_candidate=True,
            validation_status=str(row.get("validation_status", "") or ""),
            publication_status=str(row.get("publication_status", "") or ""),
            normalization_status="publicado_canonico",
            fields=fields,
        )
        return row

    def _build_ted_manifest_fields(self, record: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
        payload = self._read_manifest_json(record.get("json_path", ""))
        snapshot = payload.get("snapshot", {}) if isinstance(payload, dict) else {}
        api_payload = snapshot.get("api_payload", {}) if isinstance(snapshot, dict) else {}
        if not isinstance(api_payload, dict):
            api_payload = {}

        fields: Dict[str, Dict[str, Any]] = {}
        for field_name in ("objeto", "valor_global", "situacao", "uf"):
            value = api_payload.get(field_name)
            fields[field_name] = (
                make_field(
                    value=value,
                    raw_value=value,
                    source_type=SOURCE_DERIVED,
                    confidence=CONFIDENCE_MEDIUM,
                    rule_id=f"ted.api_payload.{field_name}",
                )
                if value not in (None, "")
                else make_missing_field(rule_id=f"ted.api_payload.{field_name}")
            )
        return fields

    def _read_manifest_json(self, raw_path: Any) -> Dict[str, Any]:
        path_text = str(raw_path or "").strip()
        if not path_text:
            return {}
        path = Path(path_text)
        if not path.exists():
            return {}
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return {}
