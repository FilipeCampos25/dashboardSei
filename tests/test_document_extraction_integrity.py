from __future__ import annotations

import csv
import io
import json
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from selenium.common.exceptions import WebDriverException
from pypdf import PdfWriter
from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject

from app.documents import resolve_document_types
from app.documents.common import acquisition_diagnostic_payload, acquisition_state_payload
from app.rpa import scraping
from app.rpa.sei import document_text_extractor as extractor
from app.services import act_normalizer, pt_normalizer, ted_normalizer
from app.services import documento_administrativo_normalizer as administrative_normalizer
from app.services.artifact_references import normalize_references
from app.services.contract_adapters import adapt_legacy_record
from app.services.documento_administrativo_normalizer import export_normalized_csv
from app.services.offline_reprocessor import determine_family, reprocess_snapshot


OPENED = {
    "found": True,
    "found_in": "tree",
    "document_id": "17",
    "candidate_id": "23",
    "chosen_documento": "Despacho 1",
    "acquisition_state": {
        "discovery": "FOUND", "opening": "OPENED", "access": "UNKNOWN", "extraction": "NOT_ATTEMPTED",
    },
}
DOCUMENT_URL = "https://synthetic.invalid/controlador.php?acao=documento_visualizar"
NAVIGATION_URL = "https://synthetic.invalid/controlador.php?acao=arvore_processar_html"
ATTACHMENT_PLACEHOLDER = "Clique aqui para visualizar o conteúdo deste documento em uma nova janela."


class DocumentExtractionIntegrityTests(unittest.TestCase):
    def capture(self, text, *, url=DOCUMENT_URL, tables=(), anchor=None, managed=None):
        with (
            patch.object(extractor, "_switch_to_visualizacao_iframe", return_value=True),
            patch.object(extractor, "_read_visualizacao_state", return_value={"text": text, "title": "SEI", "url": url}),
            patch.object(extractor, "_detect_immediate_file_fallback_reason", return_value=""),
            patch.object(extractor, "profiler_sleep"),
            patch.object(extractor, "_extract_pdf_text_via_anchor_fallback", return_value=anchor or {}),
            patch.object(extractor, "_extract_text_via_managed_download_fallback", return_value=managed or {}),
            patch.object(extractor, "_extract_tables_in_current_context", **(
                {"side_effect": tables} if isinstance(tables, Exception) else {"return_value": list(tables)}
            )),
        ):
            return extractor.extract_document_snapshot(Mock())

    def assert_outcome(self, snapshot, state, diagnostic=""):
        self.assertEqual(acquisition_state_payload(OPENED, snapshot)["extraction"], state)
        self.assertEqual(acquisition_diagnostic_payload(OPENED, snapshot)["code"], diagnostic)

    def test_inadequate_pages_and_empty_cells_are_distinct(self):
        cases = (
            ("Tipos de Documentos Disponíveis neste Processo", NAVIGATION_URL, (), "EXTRACTION_FAILED", "SEARCH_PAGE"),
            ("Processo aberto somente na unidade XYZ.", NAVIGATION_URL, (), "EXTRACTION_FAILED", "NAVIGATION_PAGE"),
            ("Carregando…", NAVIGATION_URL, (), "EXTRACTION_FAILED", "LOADING_PLACEHOLDER"),
            (ATTACHMENT_PLACEHOLDER, NAVIGATION_URL, (), "EXTRACTION_FAILED", "LOADING_PLACEHOLDER"),
            ("", DOCUMENT_URL, ({"rows": [[" ", ""]]},), "EMPTY_CONTENT", "EMPTY_CONTENT"),
        )
        for body, url, tables, state, code in cases:
            with self.subTest(code=code, body=body):
                self.assert_outcome(self.capture(body, url=url, tables=tables), state, code)

    def test_valid_html_short_administrative_and_tabular_contents(self):
        for body, tables in (
            ("Despacho. De acordo.", ()),
            ("A pesquisa seguirá o manual: ‘Pesquisar no processo’.", ()),
            ("", ({"rows": [["Meta", "Prazo"], ["Oficinas", "Janeiro"]]},)),
        ):
            with self.subTest(body=body):
                self.assert_outcome(self.capture(body, tables=tables), "EXTRACTED")

    def test_valid_html_body_with_failed_table_capture_is_partial(self):
        snapshot = self.capture("Despacho. De acordo.", tables=WebDriverException("tabelas indisponíveis"))
        self.assert_outcome(snapshot, "CONTENT_PARTIAL")

    def test_attachment_formats_and_pdf_native_text(self):
        for native, ocr, expected_text, expected_mode in (
            ("Termo de acordo. " * 10, "", "Termo de acordo. " * 10, "pdf_native"),
            ("De acordo.", "", "De acordo.", "pdf_native"),
            ("", "Documento recuperado pelo OCR", "Documento recuperado pelo OCR", "pdf_ocr"),
        ):
            with (
                self.subTest(mode=expected_mode, native=native[:15]),
                patch.object(extractor, "_extract_text_from_pdf_native", return_value=native),
                patch.object(extractor, "_extract_text_from_pdf_ocr", return_value=ocr),
            ):
                result = extractor._extract_text_from_downloaded_content(Mock(), b"%PDF-test")
                self.assertEqual((result["text"], result["mode"]), (expected_text.strip(), expected_mode))
        with (
            patch.object(extractor, "_extract_text_from_pdf_native", return_value=""),
            patch.object(extractor, "_extract_text_from_pdf_ocr", return_value=""),
        ):
            failure = extractor._extract_text_from_downloaded_content(Mock(), b"%PDF-test")
        self.assert_outcome(self.capture(ATTACHMENT_PLACEHOLDER, anchor=failure), "EXTRACTION_FAILED", "ATTACHMENT_TEXT_UNAVAILABLE")
        for raw, mime in ((b"file", "application/rar"), (b"Rar!\x1a\x07\x01\x00test", "application/octet-stream")):
            failure = extractor._extract_text_from_downloaded_content(Mock(), raw, content_type=mime)
            self.assert_outcome(self.capture(ATTACHMENT_PLACEHOLDER, anchor=failure), "EXTRACTION_FAILED", "UNSUPPORTED_ATTACHMENT_FORMAT")

    def test_failed_anchor_with_successful_managed_download_is_recovered(self):
        snapshot = self.capture(
            ATTACHMENT_PLACEHOLDER, url=NAVIGATION_URL,
            anchor={"diagnostic_code": "ATTACHMENT_TEXT_UNAVAILABLE"},
            managed={"text": "De acordo.", "mode": "pdf_native"},
        )
        self.assert_outcome(snapshot, "EXTRACTED")
        self.assertEqual(snapshot["text"], "De acordo.")

    def test_native_reader_keeps_text_from_a_small_pdf_when_ocr_has_no_text(self):
        writer = PdfWriter()
        page = writer.add_blank_page(width=200, height=200)
        page[NameObject("/Resources")] = DictionaryObject({
            NameObject("/Font"): DictionaryObject({
                NameObject("/F1"): DictionaryObject({
                    NameObject("/Type"): NameObject("/Font"),
                    NameObject("/Subtype"): NameObject("/Type1"),
                    NameObject("/BaseFont"): NameObject("/Helvetica"),
                }),
            }),
        })
        content = DecodedStreamObject()
        content.set_data(b"BT /F1 12 Tf 20 100 Td (De acordo.) Tj ET")
        page[NameObject("/Contents")] = writer._add_object(content)
        stream = io.BytesIO()
        writer.write(stream)

        with patch.object(extractor, "_extract_text_from_pdf_ocr", return_value="") as ocr:
            result = extractor._extract_text_from_downloaded_content(Mock(), stream.getvalue())
        ocr.assert_called_once()
        self.assertEqual((result["text"], result["mode"]), ("De acordo.", "pdf_native"))

    def test_attachment_read_failure_is_distinct_from_unsupported_format(self):
        with (
            patch.object(extractor, "_find_download_anchor_url", return_value="/attachment"),
            patch.object(extractor, "_download_pdf_with_session", return_value={
                "status_code": 404, "content_type": "text/html", "content": b"unavailable",
            }),
        ):
            failure = extractor._extract_pdf_text_via_anchor_fallback(Mock(current_url=DOCUMENT_URL))
        self.assert_outcome(
            self.capture(ATTACHMENT_PLACEHOLDER, anchor=failure), "EXTRACTION_FAILED", "ATTACHMENT_READ_FAILED"
        )

    def test_rejected_evidence_and_final_search_outcome_keep_candidate_identity(self):
        scraper = object.__new__(scraping.SEIScraper)
        scraper.driver = Mock(current_url=DOCUMENT_URL, title="SEI")
        scraper.logger = Mock()
        scraper.performance_profiler = Mock()
        spec = resolve_document_types("pt")[0]
        fake_snapshot = self.capture("Pesquisar no Processo", url=NAVIGATION_URL, tables=[{"rows": [["Resultado"]]}])
        with (
            TemporaryDirectory(dir=Path.cwd()) as directory,
            patch.object(scraper, "_resolve_preview_output_dir", return_value=Path(directory)),
            patch.object(scraping, "get_iframes_info", return_value=[]),
            patch.object(extractor, "extract_document_snapshot", return_value=fake_snapshot),
            patch.object(spec.handler, "process_snapshot") as publish,
        ):
            self.assertFalse(scraper._extract_and_process_document_snapshot("P1", "legacy", spec, dict(OPENED)))
            publish.assert_not_called()
            failure = spec.handler._tracking_records[-1]
            reference = Path(failure["rejected_snapshot_path"])
            payload = json.loads(reference.read_text(encoding="utf-8"))
            self.assertEqual(payload["snapshot"]["tables"], [{"rows": [["Resultado"]]}])
            self.assertEqual((payload["document_id"], payload["candidate_id"]), ("17", "23"))
            with self.assertRaises(ValueError):
                determine_family(payload)
            with self.assertRaises(ValueError):
                determine_family(payload, explicit="pt")
            portable = normalize_references(failure, Path(directory))
            self.assertEqual(portable["rejected_snapshot_path"], reference.name)
            self.assertEqual(adapt_legacy_record(failure)["acquisition_diagnostic"], {"code": "SEARCH_PAGE", "stage": "extraction"})

            scraper._record_document_search_outcome("P1", spec, {"found": False, "selection_reason": "not_found_after_tree"})
            final = spec.handler._tracking_records[-1]
            self.assertEqual(final["validation_status"], "extraction_failure")
            self.assertEqual(final["acquisition_state"]["discovery"], "FOUND")
            self.assertEqual(final["rejected_snapshot_path"], str(reference))

    def test_later_valid_candidate_keeps_its_own_state_and_identity(self):
        scraper = object.__new__(scraping.SEIScraper)
        scraper.driver = Mock(current_url=DOCUMENT_URL, title="SEI", window_handles=[])
        scraper.logger = Mock()
        scraper.performance_profiler = Mock()
        scraper.settings = Mock()
        spec = resolve_document_types("memorando")[0]
        failure = self.capture(ATTACHMENT_PLACEHOLDER, anchor={"diagnostic_code": "ATTACHMENT_TEXT_UNAVAILABLE"})
        valid = self.capture("Nota Técnica 1\nAssunto: Aprovação.\nDe acordo.")
        second = {**OPENED, "document_id": "19", "candidate_id": None, "chosen_documento": "Nota Técnica 1"}

        def attempt_existing_candidates(processo, document_type, *, process_url):
            self.assertFalse(scraper._extract_and_process_document_snapshot(processo, "first", document_type, dict(OPENED)))
            return scraper._extract_and_process_document_snapshot(processo, "second", document_type, dict(second))

        with (
            TemporaryDirectory(dir=Path.cwd()) as directory,
            patch.object(scraper, "_resolve_preview_output_dir", return_value=Path(directory)),
            patch.object(scraper, "_open_document_via_tree", side_effect=attempt_existing_candidates),
            patch.object(scraping, "get_iframes_info", return_value=[]),
            patch.object(extractor, "extract_document_snapshot", side_effect=(failure, valid)),
            patch.object(spec.handler, "process_snapshot", return_value=None) as publish,
        ):
            self.assertTrue(scraper._buscar_e_abrir_documento_pela_arvore("P1", spec))
            context = publish.call_args.kwargs["collection_context"]
            self.assertEqual(context["document_id"], "19")
            self.assertEqual(context["acquisition_state"]["extraction"], "EXTRACTED")
            self.assertEqual(context["acquisition_diagnostic_code"], "")
            self.assertEqual(len(spec.handler._tracking_records), 1)
            self.assertEqual(spec.handler._tracking_records[0]["document_id"], "17")

    def test_legacy_admin_publication_and_offline_v2_block_interface_content(self):
        with TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            input_dir = root / "input"
            input_dir.mkdir()
            rows = []
            for name, url, body in (
                ("rejected", NAVIGATION_URL, "Processo aberto somente na unidade XYZ."),
                ("valid", DOCUMENT_URL, "Nota Técnica 1\nDe acordo."),
            ):
                target = input_dir / f"{name}.json"
                payload = {
                    "processo": name,
                    "document_type": "memorando",
                    "collection": {**OPENED, "chosen_documento": "Nota Técnica 1"},
                    "acquisition_state": {**OPENED["acquisition_state"], "access": "ACCESSIBLE", "extraction": "EXTRACTED"},
                    "snapshot": {"extraction_mode": "html_dom", "text": body, "url": url, "tables": []},
                }
                target.write_text(json.dumps(payload), encoding="utf-8")
                rows.append({"publication_status": "published_gold", "json_path": target.name})
            output = export_normalized_csv(input_dir, rows)
            with Path(output["latest_path"]).open(encoding="utf-8-sig", newline="") as stream:
                self.assertEqual([row["processo"] for row in csv.DictReader(stream)], ["valid"])
            with patch("app.services.offline_reprocessor.get_settings", return_value=Mock(offline_only=True)):
                result = reprocess_snapshot(input_dir / "rejected.json", root / "replay")
            self.assertEqual(result.status, "processed")
            record = json.loads(result.output.read_text(encoding="utf-8"))["record"]
            self.assertEqual(record["identity"]["candidate_id"], "23")
            self.assertEqual(record["semantic_state"]["publication"], "BLOCKED")
            self.assertEqual(record["semantic_state"]["classification"], "NOT_CLASSIFIED")
            self.assertEqual(record["acquisition_state"]["extraction"], "EXTRACTION_FAILED")
            self.assertEqual(record["acquisition_diagnostic"]["code"], "NAVIGATION_PAGE")

    def test_exporters_recheck_persisted_extraction_before_publishing(self):
        process = "60090.000001/2026-00"
        families = (
            (pt_normalizer, "pt", "plano_trabalho", (
                "PLANO DE TRABALHO\nParticipe 2: UNIVERSIDADE FEDERAL DE TESTE CNPJ 00.000.000/0001-00.\n"
                "OBJETO: cooperacao tecnica para pesquisa aplicada.\n"
                "Periodo de Execucao 1 de janeiro de 2026 a 31 de dezembro de 2026.\n"
                "Meta 1 - Implantar rotina de acompanhamento.\nAcao 1 - Realizar reunioes tecnicas."
            )),
            (act_normalizer, "act", "acordo_cooperacao_tecnica", (
                f"PROCESSO No {process}. ACORDO DE COOPERACAO TECNICA QUE ENTRE SI CELEBRAM O CENSIPAM "
                "E O PARCEIRO. CLAUSULA PRIMEIRA - DO OBJETO. O objeto do presente acordo e a cooperacao."
            )),
            (ted_normalizer, "ted", "termo_execucao_descentralizada", (
                "TERMO DE EXECUÇÃO DESCENTRALIZADA Nº 01/2026\nOBJETO: cooperação técnica."
            )),
            (administrative_normalizer, "memorando", "memorando_entendimentos", (
                "Memorando 1/2026\nAssunto: Acompanhamento técnico.\nSolicito atualização dos dados."
            )),
        )
        cases = (
            ("valid", {}, "EXTRACTED"),
            ("navigation", {"url": NAVIGATION_URL}, "EXTRACTED"),
            ("empty", {"text": "", "tables": [{"rows": [[" "]]}]}, "EXTRACTED"),
            ("failed", {}, "EXTRACTION_FAILED"),
        )
        with TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            for module, family, prefix, body in families:
                for case, snapshot_overrides, extraction in cases:
                    with self.subTest(family=family, case=case):
                        output = root / family / case
                        output.mkdir(parents=True)
                        path = output / f"{prefix}_test.json"
                        payload = {
                            "processo": process,
                            "requested_type": family,
                            "collection": {"found": True, "document_id": "111"},
                            "acquisition_state": {
                                "discovery": "FOUND", "opening": "OPENED", "access": "ACCESSIBLE",
                                "extraction": extraction,
                            },
                            "snapshot": {"text": body, "url": DOCUMENT_URL, **snapshot_overrides},
                        }
                        path.write_text(json.dumps(payload), encoding="utf-8")
                        options = {}
                        if family in {"memorando", "ted"}:
                            options["records"] = [{"publication_status": "published_gold", "json_path": path.name}]
                        with patch.object(module, "get_settings", return_value=SimpleNamespace(
                            v2_dual_write=True, pt_canonical_minimum_score=0, pt_canonical_minimum_margin=1,
                            act_canonical_minimum_score=0, act_canonical_minimum_margin=1,
                            ted_canonical_minimum_score=2, ted_canonical_minimum_margin=1,
                        )):
                            result = module.export_normalized_csv(output, **options)
                        self.assertEqual(int(case == "valid"), result["records"])
                        sidecar = json.loads(result["v2_path"].read_text(encoding="utf-8"))["records"]
                        if case == "valid":
                            self.assertEqual("111", sidecar[0]["identity"]["document_id"])
                            self.assertEqual("EXTRACTED", sidecar[0]["acquisition_state"]["extraction"])
                            if family in {"pt", "act"}:
                                self.assertEqual("SELECTED", sidecar[0]["semantic_state"]["canonical"])
                                self.assertEqual("PUBLISHED", sidecar[0]["semantic_state"]["publication"])
                        elif family == "ted":
                            self.assertFalse(sidecar[0]["ted_canonical_candidate"]["eligible"])
                            self.assertEqual("BLOCKED", sidecar[0]["document_gold_decision"]["semantic_state"]["publication"])
                        self.assertEqual(payload, json.loads(path.read_text(encoding="utf-8")))

    def test_administrative_replay_uses_backfilled_identity_in_gold_and_evidence(self):
        with TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            path = root / "memo.json"
            payload = {
                "processo": "60090.000001/2026-00", "document_type": "memorando",
                "collection": {"document_id": "111", "source_url": f"{DOCUMENT_URL}&id_documento=111"},
                "acquisition_state": {
                    "discovery": "FOUND", "opening": "OPENED", "access": "ACCESSIBLE", "extraction": "EXTRACTED",
                },
                "snapshot": {
                    "url": f"{DOCUMENT_URL}&preview=1", "text": "Memorando 1/2026\nAssunto: Acompanhamento técnico.",
                },
            }
            path.write_text(json.dumps(payload), encoding="utf-8")
            with patch("app.services.offline_reprocessor.get_settings", return_value=Mock(offline_only=True)):
                result = reprocess_snapshot(path, root / "replay")
            self.assertEqual("processed", result.status)
            record = json.loads(result.output.read_text(encoding="utf-8"))["record"]
            identity = record["identity"]
            self.assertEqual("111", identity["document_id"])
            self.assertIsNone(identity["source_url"])
            self.assertIn("identity.source_url", record["backfill_metadata"]["conflicts"])
            self.assertEqual(identity, record["document_gold_decision"]["identity"])
            evidence_sources = [evidence["source_document"] for field in record["fields"]
                                for evidence in field["evidences"] if evidence["source_document"]]
            self.assertTrue(evidence_sources)
            self.assertTrue(all(source == identity for source in evidence_sources))
            self.assertEqual("memo.json", record["artifact_ref"]["relative_path"])


if __name__ == "__main__":
    unittest.main()
