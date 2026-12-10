from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from app.services.ted_normalizer import build_normalized_record, build_ted_v2_record


class TEDTabularSectionsTests(unittest.TestCase):
    def _replay(self, rows, text="TERMO DE EXECUÇÃO DESCENTRALIZADA Nº 1/2026"):
        path = Path("ted_tabular.json")
        payload = {
            "processo": "60090.000001/2026-00",
            "collection": {"document_id": "456"},
            "snapshot": {"text": text, "tables": [{"rows": []}, {"rows": rows}]},
        }
        record, diagnostics = build_normalized_record(payload, path)
        v2 = build_ted_v2_record(record, payload, diagnostics, source_path=path)
        return record, {field["field_name"]: field for field in v2["fields"]}

    def test_capital_and_operating_schedule_retains_both_headers_and_observed_columns(self):
        rows = [
            ["PERÍODO", "VALOR CAPITAL (R$)", "VALOR CUSTEIO (R$)", "TOTAL DESEMBOLSO (R$)"],
            ["ND", "VALOR (ND)", "ND", "VALOR (ND)", "TOTAL (R$)"],
            ["NOV 2026", "44.90.52", "100,00", "33.90.18", "200,00", "200,00", "300,00"],
            ["TOTAL (R$)", "100,00", "", "200,00", "200,00", "300,00"],
        ]

        record, fields = self._replay(rows)

        self.assertEqual("snapshot.tables[2]", record["cronograma_desembolso_source"])
        self.assertEqual("\n".join(" | ".join(row) for row in rows), record["cronograma_desembolso_raw"])
        self.assertIn(" || ND | VALOR (ND) | ND | VALOR (ND) | TOTAL (R$) || NOV 2026", record["cronograma_desembolso"])
        self.assertEqual("", record["valor_global"])
        self.assertEqual("", record["plano_aplicacao"])
        field = fields["cronograma_desembolso"]
        self.assertEqual("PRESENT", field["state"])
        evidence, = field["evidences"]
        self.assertEqual(record["cronograma_desembolso_raw"], evidence["raw_evidence"])
        self.assertEqual("456", evidence["source_document"]["document_id"])
        self.assertEqual("ted_tabular.json", evidence["location"]["source_path"])
        self.assertEqual(2, evidence["location"]["table_index"])
        self.assertIsNone(evidence["location"]["column_index"])

    def test_classification_amounts_do_not_become_an_application_plan(self):
        record, _ = self._replay([
            ["Natureza da Despesa", "ANO 1", "Total por Natureza"],
            ["Serviços de terceiros", "100,00", "100,00"],
        ])

        self.assertEqual("", record["plano_aplicacao"])
        self.assertEqual("", record["cronograma_desembolso"])
        self.assertEqual("", record["valor_global"])

    def test_financial_table_retains_location_when_it_has_legacy_headers(self):
        record, fields = self._replay([
            ["Data", "Natureza da Despesa", "Valor"],
            ["Dezembro/2026", "Serviços de terceiros", "100,00"],
        ])

        self.assertIn("Dezembro/2026", record["cronograma_desembolso"])
        self.assertEqual("snapshot.tables[2]", record["cronograma_desembolso_source"])
        self.assertEqual(2, fields["cronograma_desembolso"]["evidences"][0]["location"]["table_index"])
        self.assertEqual("", record["vigencia_inicio"])

    def test_incomplete_multiline_table_uses_explicit_text_section(self):
        record, _ = self._replay([
            ["PERÍODO", "VALOR CAPITAL (R$)", "VALOR CUSTEIO (R$)", "TOTAL DESEMBOLSO (R$)"],
            ["ND", "VALOR (ND)", "ND", "VALOR (ND)", "TOTAL (R$)"],
            ["TOTAL (R$)", "100,00"],
        ], text="8. Cronograma de desembolso\nNovembro/2026: 100,00\n9. Plano de aplicação")

        self.assertEqual("Novembro/2026: 100,00", record["cronograma_desembolso"])
        self.assertEqual("snapshot.text", record["cronograma_desembolso_source"])
