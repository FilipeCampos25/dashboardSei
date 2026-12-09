from __future__ import annotations

import csv
import json
import shutil
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from app.services.dashboard_exporter import export_dashboard_ready_csv
from app.services.ted_normalizer import (
    RICH_COLUMNS,
    UnitCandidate,
    _select_unit_candidate,
    build_normalized_record,
    build_ted_v2_record,
    export_normalized_csv,
    parse_brl_money,
)
from tests.fixture_loader import load_fixture


class TEDNormalizerTests(unittest.TestCase):
    def _normalize_tables(self, tables: list[dict], *, text: str = "") -> tuple[dict, list[dict]]:
        payload = {
            "processo": "00000.000000/2026-00",
            "snapshot": {"text": text, "tables": tables},
            "analysis": {"validation_status": "valid_for_requested_type", "publication_status": "published_gold"},
        }
        return build_normalized_record(payload, "fixture_ted.json")

    def test_parse_brl_money_converts_brazilian_values_to_decimal(self) -> None:
        self.assertEqual(parse_brl_money("R$ 1.255.800,00"), "1255800.00")
        self.assertEqual(parse_brl_money("valor total de R$ 2.500.000,00"), "2500000.00")
        self.assertEqual(parse_brl_money("130.000,00"), "130000.00")

    def test_legacy_form_uses_the_budget_and_labeled_schedule_total(self) -> None:
        text = (
            "PREVISÃO ORÇAMENTÁRIA\nVALOR (EM R*\n2.578.900,50\nTOTAL\n"
            "CRONOGRAMA DE DESEMBOLSO (EM R$ 1,00)\nPARCELA 1\nPARCELA 2\n"
            "1. TOTAL\n2. VALOR\n247.250,00\n2.331.650.50\n2.578.900,50\n"
            "3. PRAZO PARA O CUMPRIMENTO DO OBJETO"
        )
        row, diagnostics = self._normalize_tables([], text=text)
        self.assertEqual(row["valor_global"], "2578900.50")
        diagnostic = next(item for item in diagnostics if item["field_name"] == "valor_global")
        self.assertEqual(
            {item["rule_id"] for item in diagnostic["candidate_evidences"]},
            {"ted.money.budget_total", "ted.money.schedule_total"},
        )
        conflicting_schedule = text.replace("2.578.900,50\n3.", "2.578.901,50\n3.")
        row, diagnostics = self._normalize_tables([], text=conflicting_schedule)
        self.assertEqual(row["valor_global"], "")
        self.assertEqual(next(d["status"] for d in diagnostics if d["field_name"] == "valor_global"), "conflict")
        incomplete_schedule = text.replace("PARCELA 2\n", "")
        row, diagnostics = self._normalize_tables([], text=incomplete_schedule)
        self.assertEqual(row["valor_global"], "")
        self.assertEqual(next(d["status"] for d in diagnostics if d["field_name"] == "valor_global"), "ambiguous")

    def _monetary_result(self, body: str, tables: list[dict] | None = None) -> tuple[dict, dict, dict]:
        payload = {
            "processo": "00000.000000/2026-00",
            "collection": {"document_id": "100", "candidate_id": "200"},
            "snapshot": {
                "text": "TERMO DE EXECUÇÃO DESCENTRALIZADA 1/2026\nOBJETO: execução do projeto de teste.\n" + body,
                "tables": tables or [],
            },
        }
        path = "candidates/fixture_ted.json"
        row, diagnostics = build_normalized_record(payload, path)
        v2 = build_ted_v2_record(row, payload, diagnostics, source_path=path)
        diagnostic = next(d for d in diagnostics if d["field_name"] == "valor_global")
        field = next(f for f in v2["fields"] if f["field_name"] == "valor_global")
        return row, diagnostic, field

    def test_monetary_amounts_preserve_zero_and_exact_cents_in_both_contracts(self) -> None:
        for raw, expected in (
            ("R$ 3.587.600,00", "3587600.00"),
            ("3.587.600,00", "3587600.00"),
            ("R$ 1.250,50", "1250.50"),
            ("1250,50", "1250.50"),
            ("R$ 0,00", "0.00"),
            ("R$ 9.007.199.254.740.993,01", "9007199254740993.01"),
        ):
            with self.subTest(raw=raw):
                row, diagnostic, field = self._monetary_result("Valor global: " + raw)
                self.assertEqual((row["valor_global"], diagnostic["status"]), (expected, "extracted"))
                self.assertEqual((field["state"], field["value"]), ("PRESENT", expected))

    def test_absence_and_nonmonetary_numbers_do_not_create_a_global_value(self) -> None:
        for body, expected in (
            ("", ("missing", "ABSENT")),
            ("Cláusula 6.1. Registra-se o exercício de 2026.", ("missing", "ABSENT")),
            ("Valor global: 6.1. Conforme estipulado em cláusula.", ("invalid", "UNRESOLVED")),
            ("Valor global: 2026", ("ambiguous", "UNRESOLVED")),
            ("Valor global: 00000.001250/2026-01", ("invalid", "UNRESOLVED")),
            ("Valor global: 12,30 %", ("invalid", "UNRESOLVED")),
            ("Valor global: 100 unidades", ("invalid", "UNRESOLVED")),
            ("Cronograma (EM R$ 1,00). Parcela 1: R$ 100,00. Parcela 2: R$ 200,00.", ("missing", "ABSENT")),
        ):
            with self.subTest(body=body):
                row, diagnostic, field = self._monetary_result(body)
                self.assertEqual((diagnostic["status"], field["state"]), expected)
                self.assertEqual((row["valor_global"], field["value"]), ("", None))

    def test_only_the_global_concept_competes_with_the_global_amount(self) -> None:
        text = (
            "Contrapartida: R$ 9.900,00.\nValor unitário: R$ 19,00.\n"
            "Valor da primeira parcela: R$ 324,00.\nValor global do TED: R$ 987,65.\n"
            "Custo indireto: R$ 34,00.\nValor total de R$ 73,00 na tabela de insumos."
        )
        row, diagnostic, field = self._monetary_result(text)
        self.assertEqual((row["valor_global"], field["value"]), ("987.65", "987.65"))
        self.assertEqual(len(diagnostic["candidate_evidences"]), 1)

        row, _, field = self._monetary_result("O valor global do TED é de\n987,65 reais.")
        self.assertEqual((row["valor_global"], field["value"]), ("987.65", "987.65"))

    def test_global_table_cell_keeps_its_coordinates_and_document_reference(self) -> None:
        for rows, row_index, column_index in (
            ([["Valor global", "1234,97"], ["Custo indireto", "50,00"]], 1, 2),
            ([["Parcela", "Valor do TED"], ["100,00", "1234,97"]], 2, 2),
            ([["6. VALOR DO TED"], ["6.1. R$ 1234,97"], ["Parcela R$ 100,00"]], 2, 1),
        ):
            with self.subTest(rows=rows):
                row, diagnostic, field = self._monetary_result("", [{"rows": rows}])
                self.assertEqual((row["valor_global"], field["value"]), ("1234.97", "1234.97"))
                self.assertEqual(diagnostic["source"], "snapshot.tables[1]")
                evidence, = field["evidences"]
                location = evidence["location"]
                self.assertEqual((location["table_index"], location["row_index"], location["column_index"]),
                                 (1, row_index, column_index))
                self.assertEqual(location["source_path"], "candidates/fixture_ted.json")
                self.assertEqual(evidence["source_document"]["document_id"], "100")
                self.assertEqual(evidence["source_document"]["candidate_id"], "200")

    def test_text_and_table_agree_or_preserve_a_conflict_with_both_sources(self) -> None:
        for cell, status, state, value in (
            ("1.200,00", "extracted", "PRESENT", "1200.00"),
            ("2.400,00", "conflict", "CONFLICT", None),
        ):
            with self.subTest(cell=cell):
                row, diagnostic, field = self._monetary_result(
                    "O valor global do TED é de R$ 1.200,00.",
                    [{"rows": [["Valor global", cell]]}],
                )
                self.assertEqual(row["valor_global"], value or "")
                self.assertEqual((diagnostic["status"], field["state"], field["value"]), (status, state, value))
                self.assertEqual(
                    {evidence["location"]["table_index"] for evidence in field["evidences"]}, {None, 1},
                )

    def test_indeterminate_and_malformed_amounts_keep_distinct_diagnostics(self) -> None:
        for body, status in (
            ("Valor global: R$ 1.234", "ambiguous"),
            ("Valor global: R$ 1.234,56 ou R$ 2.345,67", "ambiguous"),
            ("Valor global: R$ 2 milhões", "ambiguous"),
            ("Valor do TED\nR$ 1.234,56\nou R$ 2.345,67", "ambiguous"),
            ("Valor global: quinhentos reais", "ambiguous"),
            ("Valor global: R$ 1.234,567", "invalid"),
            ("Valor global: R$ 1.234,,56", "invalid"),
            ("Valor global: R$ 1 234,56", "invalid"),
            ("Valor global: R$ -1234,56", "invalid"),
        ):
            with self.subTest(body=body):
                row, diagnostic, field = self._monetary_result(body)
                self.assertEqual(row["valor_global"], "")
                self.assertEqual(diagnostic["status"], status)
                self.assertEqual((field["state"], field["value"]), ("UNRESOLVED", None))
                self.assertTrue(field["evidences"])

    def test_document_heading_extracts_number_and_year_before_referenced_ted(self) -> None:
        row, diagnostics = self._normalize_tables([], text=(
            "TERMO DE EXECUCAO DESCENTRALIZADA (TED) nº 1/2026 - ORGAO A/ORGAO B\n"
            "Historico: o TED nº 8/2024 foi encerrado."
        ))

        self.assertEqual((row["numero_ted"], row["ano_ted"]), ("1", "2026"))
        identity = {
            item["field_name"]: item for item in diagnostics
            if item["field_name"] in {"numero_ted", "ano_ted"}
        }
        self.assertEqual(identity["numero_ted"]["source"], "snapshot.text")
        self.assertIn("1/2026", identity["numero_ted"]["raw_value"])

    def test_confirmed_title_identity_is_used_but_title_only_does_not_create_gold(self) -> None:
        payload = {
            "processo": "test-only:title-identity",
            "snapshot": {
                "title": "TED nº 1/2026",
                "text": "TERMO DE EXECUCAO DESCENTRALIZADA. OBJETO: entrega verificavel.",
                "tables": [],
            },
        }
        row, diagnostics = build_normalized_record(payload, "title-identity.json")
        self.assertEqual((row["numero_ted"], row["ano_ted"]), ("1", "2026"))
        numero = next(item for item in diagnostics if item["field_name"] == "numero_ted")
        self.assertEqual(numero["source"], "snapshot.title")

        title_only, _ = build_normalized_record({
            "snapshot": {"title": "TED nº 1/2026", "text": "", "tables": []},
        }, "title-only-identity.json")
        self.assertEqual((title_only["numero_ted"], title_only["ano_ted"]), ("1", "2026"))
        self.assertEqual(title_only["publication_status"], "retained_silver")

    def test_explicit_ted_number_formats_and_independent_absence(self) -> None:
        for heading, expected in (
            ("TED Nº 005/2024", ("005", "2024")),
            ("Termo de Execução Descentralizada nº 05 de 2024", ("05", "2024")),
            ("Termo de Execução Descentralizada nº 12/ORG/2024", ("12", "2024")),
            ("TED nº 005", ("005", "")),
            ("TED nº", ("", "")),
            ("TED nº 12345.000678/2020-90", ("", "")),
            ("Ofício nº 8/2020 menciona o TED nº 1/2020", ("", "")),
            ("Portaria nº 77/2019", ("", "")),
        ):
            with self.subTest(heading=heading):
                row, diagnostics = build_normalized_record({
                    "processo": "12345.000678/2020-90",
                    "snapshot": {"text": heading + "\nOBJETO:\nTED nº 99/2023\nPortaria nº 45/2019"},
                }, "synthetic_ted.json")
                self.assertEqual((row["numero_ted"], row["ano_ted"]), expected)
                if expected[0]:
                    diagnostic = next(field for field in diagnostics if field["field_name"] == "numero_ted")
                    self.assertEqual(diagnostic["raw_value"], heading)

    def test_ted_number_and_year_from_separate_cells_keep_their_own_locations(self) -> None:
        payload = {"snapshot": {"tables": [{"rows": [["Número do TED", "Ano"], ["005", "2024"]]}]}}
        row, diagnostics = build_normalized_record(payload, "synthetic_ted.json")
        v2 = build_ted_v2_record(row, payload, diagnostics, source_path="synthetic_ted.json")
        fields = {field["field_name"]: field for field in v2["fields"]}
        for number, name, value in ((1, "numero_ted", "005"), (2, "ano_ted", "2024")):
            self.assertEqual(fields[name]["value"], value)
            location = fields[name]["evidences"][0]["location"]
            self.assertEqual((location["table_index"], location["row_index"], location["column_index"]), (1, 2, number))

        payload["snapshot"]["tables"][0]["rows"][1][0] = ""
        row, _ = build_normalized_record(payload, "synthetic_ted.json")
        self.assertEqual((row["numero_ted"], row["ano_ted"]), ("", "2024"))

    def test_document_number_overrides_conflicting_title_and_preserves_evidence(self) -> None:
        row, diagnostics = build_normalized_record({"snapshot": {
            "title": "TED nº 009/2025", "text": "TED nº 005/2024\nOBJETO: Entrega institucional.",
        }}, "synthetic_ted.json")
        self.assertEqual((row["numero_ted"], row["ano_ted"]), ("005", "2024"))
        field = next(item for item in diagnostics if item["field_name"] == "numero_ted")
        self.assertEqual(field["warning"], "ted_title_disagrees")
        self.assertEqual({item["source"] for item in field["candidate_evidences"]}, {"snapshot.text", "snapshot.title"})

    def test_equally_plausible_identity_pairs_abstain_and_partial_pair_is_not_fabricated(self) -> None:
        ambiguous, diagnostics = self._normalize_tables([], text=(
            "TED nº 1/2026\nTERMO DE EXECUCAO DESCENTRALIZADA nº 2/2025\nOBJETO: entrega."
        ))
        self.assertEqual((ambiguous["numero_ted"], ambiguous["ano_ted"]), ("", ""))
        self.assertTrue(all(
            item["warning"] == "ambiguous_ted_identity_candidates"
            for item in diagnostics if item["field_name"] in {"numero_ted", "ano_ted"}
        ))
        v2 = build_ted_v2_record(ambiguous, {
            "snapshot": {"text": "TED nº 1/2026\nTERMO DE EXECUCAO DESCENTRALIZADA nº 2/2025"}
        }, diagnostics)
        numero = next(item for item in v2["fields"] if item["field_name"] == "numero_ted")
        self.assertEqual(numero["state"], "CONFLICT")
        self.assertEqual(len(numero["evidences"]), 2)

        partial, _ = self._normalize_tables([], text="TED nº 4. Exercicio financeiro de 2023.")
        self.assertEqual((partial["numero_ted"], partial["ano_ted"]), ("", ""))

    def test_versioned_rich_ted_extracts_both_units_with_table_provenance(self) -> None:
        payload = load_fixture("ted_normalizer_rich.json")["payload"]
        row, diagnostics = build_normalized_record(payload, "ted_normalizer_rich.json")
        self.assertEqual(row["unidade_descentralizadora"], "CENSIPAM")
        self.assertEqual(row["unidade_descentralizada"], "UNIVERSIDADE FEDERAL SINTETICA")
        unit_diagnostics = {item["field_name"]: item for item in diagnostics if item["field_name"].startswith("unidade_")}
        self.assertEqual(unit_diagnostics["unidade_descentralizadora"]["table_index"], 1)
        self.assertEqual(unit_diagnostics["unidade_descentralizadora"]["row_index"], 2)
        self.assertEqual(unit_diagnostics["unidade_descentralizadora"]["column_index"], 2)
        self.assertEqual(unit_diagnostics["unidade_descentralizadora"]["confidence"], "high")
        self.assertIn("descentralizador", unit_diagnostics["unidade_descentralizadora"]["matched_key"].lower())
        self.assertEqual(unit_diagnostics["unidade_descentralizada"]["row_index"], 2)
        self.assertEqual(unit_diagnostics["unidade_descentralizada"]["confidence"], "high")
        self.assertNotIn("DANIEL DIAS PEREIRA", row["unidade_descentralizadora"])
        self.assertNotIn("MÁRCIA ABRAHÃO", row["unidade_descentralizada"])

        self.assertEqual(row["datas_assinatura"], "2020-12-01")
        self.assertEqual(row["data_assinatura"], "2020-12-01")
        self.assertEqual(row["vigencia_prazo_quantidade"], "25")
        self.assertEqual(row["vigencia_prazo_unidade"], "meses")
        self.assertEqual(row["vigencia_regra_inicio"], "assinatura")
        self.assertEqual(row["vigencia_inicio"], "2020-12-01")
        self.assertEqual(row["vigencia_fim"], "2022-12-31")
        self.assertEqual(row["vigencia_inicio_origem"], "calculada")
        self.assertEqual(row["vigencia_fim_origem"], "calculada")

    def test_relative_duration_without_anchor_is_preserved_without_dates(self) -> None:
        row, _ = self._normalize_tables([{"rows": [
            ["5. VIGÊNCIA"],
            ["O prazo de vigência será de 24 (vinte e quatro) meses."],
        ]}])
        self.assertEqual(row["vigencia_prazo_quantidade"], "24")
        self.assertEqual(row["vigencia_prazo_unidade"], "meses")
        self.assertEqual(row["vigencia_regra_inicio"], "indeterminada")
        self.assertEqual(row["vigencia_inicio"], "")
        self.assertEqual(row["vigencia_fim"], "")
        self.assertEqual(row["vigencia_warning"], "vigencia_prazo_sem_data_base")

    def test_signature_anchor_uses_latest_unique_signature_and_handles_end_of_month(self) -> None:
        text = "\n".join([
            "Documento assinado eletronicamente por Pessoa B, em 31/01/2024, às 10:00.",
            "Documento assinado eletronicamente por Pessoa A, em 30/01/2024, às 09:00.",
            "Documento assinado eletronicamente por Pessoa B, em 31/01/2024, às 10:00.",
        ])
        row, _ = self._normalize_tables([{"rows": [
            ["5. VIGÊNCIA"], ["Vigência de 1 mês a partir da assinatura do TED."],
        ]}], text=text)
        self.assertEqual(row["datas_assinatura"], "2024-01-30;2024-01-31")
        self.assertEqual(row["vigencia_inicio"], "2024-01-31")
        self.assertEqual(row["vigencia_fim"], "2024-02-28")

    def test_explicit_date_and_publication_anchors_are_resolved_only_from_clause(self) -> None:
        explicit, _ = self._normalize_tables([{"rows": [
            ["5. VIGÊNCIA"], ["Vigência de 2 anos a partir de 01/09/2023."],
        ]}])
        self.assertEqual(explicit["vigencia_regra_inicio"], "data_explicita")
        self.assertEqual(explicit["vigencia_inicio"], "2023-09-01")
        self.assertEqual(explicit["vigencia_fim"], "2025-08-31")

        publication, _ = self._normalize_tables([{"rows": [
            ["5. VIGÊNCIA"], ["Vigência de 12 meses a partir da publicação, ocorrida em 15/09/2023."],
        ]}], text="Portaria de nomeação publicada em 20/11/2020.")
        self.assertEqual(publication["vigencia_regra_inicio"], "publicacao")
        self.assertEqual(publication["vigencia_inicio"], "2023-09-15")
        self.assertEqual(publication["vigencia_fim"], "2024-09-14")

        missing_publication, _ = self._normalize_tables([{"rows": [
            ["5. VIGÊNCIA"], ["Vigência de 12 meses a partir da publicação."],
        ]}], text="Portaria de recondução publicada em 20/11/2020.")
        self.assertEqual(missing_publication["vigencia_inicio"], "")
        self.assertEqual(missing_publication["vigencia_warning"], "vigencia_dependente_publicacao_sem_data")

    def test_explicit_period_wins_and_reports_relative_calculation_conflict(self) -> None:
        row, _ = self._normalize_tables([{"rows": [
            ["5. VIGÊNCIA"],
            ["Prazo de 12 meses a partir de 01/01/2024. Início: 02/01/2024 Fim: 31/12/2024"],
        ]}])
        self.assertEqual(row["vigencia_inicio"], "2024-01-02")
        self.assertEqual(row["vigencia_fim"], "2024-12-31")
        self.assertEqual(row["vigencia_inicio_origem"], "explicita")
        self.assertIn("vigencia_inicio_divergente", row["vigencia_warning"])

    def test_year_duration_handles_leap_day_inclusively(self) -> None:
        row, _ = self._normalize_tables([{"rows": [
            ["5. VIGÊNCIA"], ["Vigência de 1 ano a partir de 29/02/2024."],
        ]}])
        self.assertEqual(row["vigencia_inicio"], "2024-02-29")
        self.assertEqual(row["vigencia_fim"], "2025-02-27")

    def test_invalid_duration_and_ambiguous_anchor_do_not_calculate(self) -> None:
        invalid, _ = self._normalize_tables([{"rows": [
            ["5. VIGÊNCIA"], ["Vigência de 0 meses a partir de 01/01/2024."],
        ]}])
        self.assertEqual(invalid["vigencia_fim"], "")
        self.assertEqual(invalid["vigencia_warning"], "vigencia_prazo_invalido")

        ambiguous, _ = self._normalize_tables([{"rows": [
            ["5. VIGÊNCIA"], ["Vigência de 12 meses, com início a partir da assinatura ou da publicação."],
        ]}], text="Documento assinado eletronicamente por Pessoa, em 01/01/2024, às 10:00.")
        self.assertEqual(ambiguous["vigencia_regra_inicio"], "indeterminada")
        self.assertEqual(ambiguous["vigencia_inicio"], "")
        self.assertEqual(ambiguous["vigencia_fim"], "")
        self.assertEqual(ambiguous["vigencia_warning"], "vigencia_data_base_ambigua")

    def test_act_and_pt_payload_dates_are_not_ted_signature_sources(self) -> None:
        payload = {
            "snapshot": {"text": "", "tables": [{"rows": [
                ["5. VIGÊNCIA"], ["Vigência de 24 meses a partir da assinatura do TED."],
            ]}]},
            "act": {"data_assinatura": "2024-01-01"},
            "pt": {"data_assinatura": "2024-02-01"},
        }
        row, _ = build_normalized_record(payload, "negative_ted.json")
        self.assertEqual(row["data_assinatura"], "")
        self.assertEqual(row["vigencia_inicio"], "")
        self.assertEqual(row["vigencia_fim"], "")

    def test_units_support_horizontal_vertical_and_irregular_rows(self) -> None:
        row, diagnostics = self._normalize_tables([{"rows": [
            ["1. DADOS CADASTRAIS DA UNIDADE DESCENTRALIZADORA"],
            ["Órgão descentralizador", "Ministério Alfa"],
            ["2. DADOS CADASTRAIS DA UNIDADE DESCENTRALIZADA"],
            ["Nome do órgão ou entidade descentralizada"],
            ["Universidade Beta - UB", ""],
        ]}])
        self.assertEqual(row["unidade_descentralizadora"], "Ministério Alfa")
        self.assertEqual(row["unidade_descentralizada"], "Universidade Beta - UB")
        unit_diagnostics = {item["field_name"]: item for item in diagnostics if item["field_name"].startswith("unidade_")}
        self.assertEqual(unit_diagnostics["unidade_descentralizadora"]["rule_id"], "ted.unit.entity_name.horizontal")
        self.assertEqual(unit_diagnostics["unidade_descentralizada"]["rule_id"], "ted.unit.entity_name.vertical")

    def test_ted_unit_roles_survive_inverted_blocks_and_distinct_ug_codes(self) -> None:
        rows = [
            ["DADOS CADASTRAIS DA UNIDADE DESCENTRALIZADA"],
            ["a) Unidade Descentralizada e Responsável Departamento Beta - DB/Órgão X Nome da autoridade: Pessoa A"],
            ["UG recebedora: 123456/00001 - Coordenação Geral de Apoio/Órgão X"],
            ["DADOS CADASTRAIS DA UNIDADE DESCENTRALIZADORA"],
            ["a) Unidade Descentralizadora e Responsável Coordenação Alfa - CA/Órgão X Nome da autoridade: Pessoa B"],
            ["UG descentralizadora: 123457/00002"],
        ]
        row, _ = self._normalize_tables([{"rows": rows}])
        self.assertEqual(row["unidade_descentralizada"], "Departamento Beta - DB/Órgão X")
        self.assertEqual(row["unidade_descentralizadora"], "Coordenação Alfa - CA/Órgão X")
        del rows[1]
        del rows[3]
        row, diagnostics = self._normalize_tables([{"rows": rows}])
        self.assertEqual(row["unidade_descentralizada"], "Coordenação Geral de Apoio/Órgão X")
        self.assertEqual(row["unidade_descentralizadora"], "")
        unit = next(item for item in diagnostics if item["field_name"] == "unidade_descentralizada")
        self.assertIn("123456/00001", unit["raw_value"])

    def test_legacy_form_uses_razao_social_for_the_explicit_roles(self) -> None:
        row, diagnostics = self._normalize_tables([], text=(
            "TERMO DE EXECUÇÃO DESCENTRALIZADA N°\nDADOS DA UNIDADE RECEBEDORA\n"
            "1. CÓD. UNID. GESTORA 2. CÓD. GESTÃO\n123456 00001\n3. CNP J 4. RAZÃO SOCIAL\n"
            "00.000.000/0001-01 Instituto Beta - IB\nNome do representante: Pessoa A\n"
            "DADOS DA UNIDADE REPASSADORA\n32. CNPJ 33. RAZÃO SOCIAL\n"
            "00000000/0001-02 Ministério Alfa - MA\nNome do representante: Pessoa B"
        ))
        self.assertEqual((row["unidade_descentralizadora"], row["unidade_descentralizada"]),
                         ("Ministério Alfa - MA", "Instituto Beta - IB"))
        unit = next(item for item in diagnostics if item["field_name"] == "unidade_descentralizada")
        self.assertEqual(unit["raw_value"], "00.000.000/0001-01 Instituto Beta - IB")
        self.assertEqual((row["numero_ted"], row["ano_ted"]), ("", ""))

    def test_concatenated_units_and_ug_aliases_stop_before_people_and_admin_units(self) -> None:
        row, _ = self._normalize_tables([{"rows": [
            ["DADOS CADASTRAIS DA UNIDADE DESCENTRALIZADORA"],
            ["UNIDADE DESCENTRALIZADORA Nome da Autoridade Competente: Pessoa Um UG/SIAFI Número e Nome da Unidade Gestora - UG que descentralizará o crédito: 110511/0001 - Órgão Alfa"],
            ["DADOS CADASTRAIS DA UNIDADE DESCENTRALIZADA"],
            ["UNIDADE DESCENTRALIZADA Nome do órgão ou entidade descentralizada: Instituto Beta Nome da autoridade competente: Pessoa Dois Nome da Secretaria/Departamento/Unidade Responsável: Unidade Administrativa"],
        ]}])
        self.assertEqual(row["unidade_descentralizadora"], "Órgão Alfa")
        self.assertEqual(row["unidade_descentralizada"], "Instituto Beta")

    def test_conflicting_same_confidence_candidates_return_partial_with_warning(self) -> None:
        row, diagnostics = self._normalize_tables([{"rows": [
            ["DADOS CADASTRAIS DA UNIDADE DESCENTRALIZADORA"],
            ["Órgão descentralizador: Órgão Alfa"],
            ["Nome do órgão ou entidade descentralizador(a): Órgão Beta"],
            ["DADOS CADASTRAIS DA UNIDADE DESCENTRALIZADA"],
            ["Nome do órgão ou entidade descentralizada: Universidade Gama"],
        ]}])
        self.assertEqual(row["unidade_descentralizadora"], "")
        self.assertEqual(row["unidade_descentralizada"], "Universidade Gama")
        self.assertIn("unidade_descentralizadora:ambiguous_unit_candidates", row["quality_notes"])
        diagnostic = next(item for item in diagnostics if item["field_name"] == "unidade_descentralizadora")
        self.assertEqual(diagnostic["warning"], "ambiguous_unit_candidates")

    def test_incidental_unit_mentions_do_not_compete_with_labeled_entity(self) -> None:
        row, _ = self._normalize_tables([{"rows": [
            ["2. DADOS CADASTRAIS DA UNIDADE DESCENTRALIZADA"],
            ["Nome do orgao ou entidade descentralizada: Universidade Alfa (UA)"],
            ["4. OBRIGACOES"],
            ["A Unidade Descentralizada apresentara relatorio a Unidade Descentralizadora."],
        ]}])
        self.assertEqual(row["unidade_descentralizada"], "Universidade Alfa (UA)")

    def test_unit_selection_is_order_independent_for_agreement_and_conflict(self) -> None:
        def candidate(value: str, row: int) -> UnitCandidate:
            return UnitCandidate(
                field_name="unidade_descentralizada", value=value, raw_value=value,
                matched_key="Nome do orgao ou entidade descentralizada", table_index=1,
                row_index=row, column_index=1, confidence="high",
                rule_id="ted.unit.entity_name.inline", source="snapshot.tables[1]",
            )

        agreeing = [candidate("Universidade Alfa", 3), candidate("Universidade Alfa", 2)]
        forward = _select_unit_candidate("unidade_descentralizada", agreeing)
        reverse = _select_unit_candidate("unidade_descentralizada", list(reversed(agreeing)))
        self.assertEqual(vars(forward), vars(reverse))

        conflicting = [candidate("Universidade Alfa", 2), candidate("Universidade Beta", 3)]
        forward = _select_unit_candidate("unidade_descentralizada", conflicting)
        reverse = _select_unit_candidate("unidade_descentralizada", list(reversed(conflicting)))
        self.assertEqual(vars(forward), vars(reverse))
        self.assertEqual(forward.warning, "ambiguous_unit_candidates")
        self.assertEqual(len(forward.candidate_evidences), 2)

    def test_signature_schedule_censipam_and_act_pt_payload_are_not_unit_sources(self) -> None:
        payload = {
            "snapshot": {"text": "CENSIPAM", "tables": [
                {"rows": [["CRONOGRAMA"], ["Órgão executor", "Órgão do Cronograma"]]},
                {"rows": [["14. ASSINATURA"], ["Unidade Descentralizadora"], ["DANIEL DIAS PEREIRA"]]},
            ]},
            "act": {"unidade_descentralizadora": "ACT Alfa"},
            "pt": {"unidade_descentralizada": "PT Beta"},
        }
        row, _ = build_normalized_record(payload, "negative_ted.json")
        self.assertEqual(row["unidade_descentralizadora"], "")
        self.assertEqual(row["unidade_descentralizada"], "")

    def test_export_uses_versioned_ted_fixture_and_writes_diagnostics(self) -> None:
        fixture = load_fixture("ted_normalizer_rich.json")
        output_dir = Path(__file__).resolve().parent / "_tmp_ted_normalizer"
        output_dir.mkdir(parents=True, exist_ok=True)
        try:
            target = output_dir / "ted_normalizer_rich.json"
            target.write_text(json.dumps(fixture["payload"]), encoding="utf-8")
            records = [{"publication_status": "published_gold", "json_path": str(target)}]
            result = export_normalized_csv(output_dir, records=records)
            self.assertEqual(result["records"], 1)

            with (output_dir / "ted_normalizado_latest.csv").open("r", encoding="utf-8-sig", newline="") as file_obj:
                rows = list(csv.DictReader(file_obj))
            self.assertEqual(len(rows), 1)
            for column in RICH_COLUMNS:
                self.assertIn(column, rows[0])

            row_2020 = rows[0]
            self.assertEqual(row_2020["numero_ted"], "12")
            self.assertEqual(row_2020["ano_ted"], "2020")
            self.assertEqual(row_2020["valor_global"], "1255800.00")
            self.assertEqual(row_2020["vigencia_inicio"], "2020-12-01")
            self.assertEqual(row_2020["vigencia_fim"], "2022-12-31")
            self.assertIn("UNIVERSIDADE FEDERAL", row_2020["unidade_descentralizada"].upper())
            self.assertIn("Natureza da Despesa", row_2020["cronograma_desembolso"])

            self.assertIn("META 1", row_2020["metas"])

            with (output_dir / "ted_field_diagnostics_latest.csv").open("r", encoding="utf-8-sig", newline="") as file_obj:
                diagnostics = list(csv.DictReader(file_obj))
            self.assertGreaterEqual(len(diagnostics), 12)
            self.assertTrue(any(row["field_name"] == "valor_global" and row["status"] == "extracted" for row in diagnostics))
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)

    def test_missing_publication_status_fails_closed(self) -> None:
        payload = {"processo": "test-only:ted-missing-status", "snapshot": {"text": "", "tables": []}}

        row, _ = build_normalized_record(payload, "missing_status.json")

        self.assertEqual(row["publication_status"], "retained_silver")

    def test_records_none_does_not_promote_discovered_snapshots(self) -> None:
        output_dir = Path(__file__).resolve().parent / "_tmp_ted_records_none"
        output_dir.mkdir(parents=True, exist_ok=True)
        try:
            target = output_dir / "termo_execucao_descentralizada_test_only.json"
            target.write_text(json.dumps({
                "processo": "test-only:ted-records-none",
                "snapshot": {"title": "Termo de Execucao Descentralizada", "text": "", "tables": []},
            }), encoding="utf-8")

            result = export_normalized_csv(output_dir, records=None)

            self.assertEqual(result["records"], 0)
            with result["latest_path"].open("r", encoding="utf-8-sig", newline="") as file_obj:
                self.assertEqual(list(csv.DictReader(file_obj)), [])
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)

    def test_dashboard_ready_includes_ted_process_without_preview(self) -> None:
        fixture = load_fixture("ted_normalizer_rich.json")
        output_dir = Path(__file__).resolve().parent / "_tmp_ted_dashboard"
        output_dir.mkdir(parents=True, exist_ok=True)
        try:
            target = output_dir / "ted_normalizer_rich.json"
            target.write_text(json.dumps(fixture["payload"]), encoding="utf-8")
            export_normalized_csv(output_dir, records=[{"publication_status": "published_gold", "json_path": str(target)}])

            result = export_dashboard_ready_csv(output_dir)
            self.assertEqual(result["records"], 1)
            with (output_dir / "dashboard_ready_latest.csv").open("r", encoding="utf-8-sig", newline="") as file_obj:
                rows = list(csv.DictReader(file_obj))
            self.assertEqual(rows[0]["processo"], "60092.000266/2020-54")
            self.assertEqual(rows[0]["ted_gold"], "True")
            self.assertEqual(rows[0]["ted_valor_global"], "1255800.00")
            self.assertIn("Sistema SipamHidro", rows[0]["ted_objeto"])
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
