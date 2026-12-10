from pathlib import Path
import unittest

from app.services import act_normalizer as act
from app.services import documento_administrativo_normalizer as admin
from app.services import pt_normalizer as pt
from app.services import ted_normalizer as ted
from app.services.temporal_date import parse_document_date
from app.services.temporal_duration import add_inclusive_duration


class DocumentTemporalNormalizationTests(unittest.TestCase):
    def test_date_precision_and_calendar_validation(self):
        cases = {
            "15/03/2024": ("2024-03-15", "dia"),
            "15 de março de 2024": ("2024-03-15", "dia"),
            "Março de 2024": ("2024-03", "mes"),
            "03/2024": ("2024-03", "mes"),
            "Jul/23": ("2023-07", "mes"),
            "2024": ("2024", "ano"),
            "29/02/2024": ("2024-02-29", "dia"),
            "29/02/2023": ("", "invalida"),
        }
        for raw, expected in cases.items():
            with self.subTest(raw=raw):
                self.assertEqual(expected, parse_document_date(raw))

    def test_calendar_duration_includes_both_endpoints(self):
        self.assertEqual("2024-03-01", add_inclusive_duration("2024-02-29", 2, "dias"))
        self.assertEqual("2024-02-28", add_inclusive_duration("2024-01-31", 1, "mês"))
        self.assertEqual("2025-02-27", add_inclusive_duration("2024-02-29", 1, "ano"))
        self.assertEqual("", add_inclusive_duration("2024-02", 12, "meses"))

    def test_act_duration_without_anchor_or_with_related_anchor(self):
        for raw in (
            "Vigência de 60 meses.",
            "Vigência de 12 meses a contar da assinatura do aditivo.",
            "Prazo de execução de 180 dias a contar da assinatura do aditivo.",
        ):
            with self.subTest(raw=raw):
                period = act.resolve_act_vigencia(raw, "2024-03-15", outras_datas=["2024-03-15"])
                self.assertEqual(("", ""), (period["vigencia_inicio"], period["vigencia_fim"]))

    def test_act_explicit_end_and_incompatible_calculation(self):
        period = act.resolve_act_vigencia(
            "Vigência de 24 meses de 15/03/2024 até 31/03/2026. Prazo de execução de 180 dias."
        )
        self.assertEqual("2024-03-15", period["vigencia_inicio"])
        self.assertEqual("2026-03-31", period["vigencia_fim"])
        self.assertIn("calculada=2026-03-14", period["warning"])
        self.assertEqual("2026-03-31", act.resolve_act_vigencia("Vigência até 31/03/2026.")["vigencia_fim"])
        reversed_period = act.resolve_act_vigencia("Vigência de 15/03/2024 a 14/03/2024.")
        self.assertEqual("vigencia_fim_anterior_ao_inicio", reversed_period["warning"])
        self.assertEqual(("", ""), (reversed_period["vigencia_inicio"], reversed_period["vigencia_fim"]))

    def test_act_publication_precedes_execution_duration_and_is_distinct_from_signature(self):
        clause = "Vigência de 2 dias a contar da publicação. Prazo de execução de 180 dias."
        period = act.resolve_act_vigencia(clause, "2024-02-20", "2024-02-29")
        self.assertEqual(("2024-02-29", "2024-03-01"), (period["vigencia_inicio"], period["vigencia_fim"]))
        incomplete = act.resolve_act_vigencia(clause, "2024-02-20")
        self.assertEqual("vigencia_dependente_publicacao_sem_data", incomplete["warning"])

    def test_pt_reads_partial_cells_without_promoting_to_calendar_dates(self):
        payload = {"snapshot": {"text": "Plano de Trabalho", "tables": [{"rows": [
            ["Início da vigência", "Março de 2024"], ["Término da vigência", "2026"],
        ]}]}}
        path = Path("pt.json")
        row = pt.build_normalized_record(payload, {}, path)
        record = pt.build_pt_v2_record(row, payload, {}, source_path=path)
        fields = {field["field_name"]: field for field in record["fields"]}
        self.assertEqual(("", ""), (row["vigencia_inicio"], row["vigencia_fim"]))
        self.assertEqual("UNRESOLVED", fields["vigencia_inicio"]["state"])
        evidence = fields["vigencia_inicio"]["evidences"][0]
        self.assertEqual((1, 1, 2), tuple(evidence["location"][key] for key in ("table_index", "row_index", "column_index")))
        self.assertEqual("Março de 2024", evidence["raw_evidence"])

    def test_ted_signature_conflict_and_partial_table_period_stay_visible_in_v2(self):
        payload = {"snapshot": {
            "text": "Documento assinado eletronicamente por Pessoa A, em 15/03/2024.\n"
                    "Documento assinado eletronicamente por Pessoa B, em 16/03/2024.",
            "tables": [{"rows": [["VIGÊNCIA"], ["Vigência de 12 meses a contar da assinatura."],
                                 ["Início:", "Março de 2024"], ["Fim", "02/2025"]]}],
        }}
        row, diagnostics = ted.build_normalized_record(payload, "ted.json")
        record = ted.build_ted_v2_record(row, payload, diagnostics, source_path="ted.json")
        fields = {field["field_name"]: field for field in record["fields"]}
        self.assertEqual("", row["data_assinatura"])
        self.assertEqual("CONFLICT", fields["data_assinatura"]["state"])
        self.assertEqual(["15/03/2024", "16/03/2024"], [e["raw_evidence"] for e in fields["data_assinatura"]["evidences"]])
        self.assertEqual("UNRESOLVED", fields["vigencia_inicio"]["state"])
        self.assertEqual("02/2025", fields["vigencia_fim"]["evidences"][0]["raw_evidence"])

    def test_ted_retains_declared_month_and_calendar_result_with_duration_unit_inside_parentheses(self):
        payload = {"snapshot": {
            "text": "Assinado em 15/03/2024.",
            "tables": [{"rows": [["VIGÊNCIA"], ["Prazo de vigência de 12 (doze meses) a contar da assinatura."],
                                 ["Fim", "03/2025"]]}],
        }}
        row, diagnostics = ted.build_normalized_record(payload, "ted.json")
        self.assertEqual("12", row["vigencia_prazo_quantidade"])
        self.assertEqual("meses", row["vigencia_prazo_unidade"])
        self.assertEqual("", row["vigencia_fim"])
        end = next(item for item in diagnostics if item["field_name"] == "vigencia_fim")
        explicit, derived = end["candidate_evidences"]
        self.assertEqual("03/2025", explicit["raw_value"])
        self.assertEqual("2025-03-14", derived["value"])

    def test_administrative_signature_evidence_excludes_quoted_date_and_capture(self):
        payload = {"snapshot": {"title": "Ofício 1/2024", "text": (
            "Data de elaboração: 15 de março de 2024\n"
            "O aditivo foi assinado eletronicamente por terceiro, em 11/03/2024.\n"
            "Documento assinado eletronicamente por Pessoa A, em 16/03/2024.\n"
            "Documento assinado eletronicamente por Pessoa B, em 17/03/2024."
        )}, "collection": {"captured_at": "2024-03-18"}}
        path = Path("oficio.json")
        row = admin.build_normalized_record(payload, path)
        record = admin.build_administrativo_v2_record(row, payload, source_path=path)
        fields = {field["field_name"]: field for field in record["fields"]}
        self.assertEqual("2024-03-15", fields["data"]["value"])
        self.assertEqual("CONFLICT", fields["data_assinatura"]["state"])
        self.assertEqual("2024-03-16 | 2024-03-17", row["datas_assinatura"])
