from __future__ import annotations

import ast
import csv
import json
import shutil
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from app.services.pt_normalizer import (
    CLASSIFICATION_REASON_MINUTA_DOCUMENTACAO,
    PERIOD_CLASS_CONTAMINATED_TEXT,
    PERIOD_CLASS_EXPLICIT_DATE,
    PERIOD_CLASS_NARRATIVE_NO_BASE,
    PERIOD_CLASS_RELATIVE_APPROVAL,
    PERIOD_CLASS_RELATIVE_PUBLICATION,
    PERIOD_CLASS_RELATIVE_SIGNATURE,
    PERIOD_SOURCE_DIRECT,
    PERIOD_SOURCE_NOISE,
    PERIOD_SOURCE_RELATIVE,
    PERIOD_SOURCE_SIGNATURE,
    PUBLICATION_STATUS_GOLD,
    PUBLICATION_STATUS_SILVER,
    VALIDATION_STATUS_VALID,
    VALIDATION_STATUS_NON_CANONICAL,
    apply_pt_canonical_selection,
    build_normalized_record,
    build_pt_v2_record,
    export_normalized_csv,
    normalize_pt_period,
)
from app.rpa.sei.document_text_extractor import parse_prazos


def _payload(
    processo: str,
    text: str,
    *,
    extraction_mode: str = "html_dom",
    tables: list[dict] | None = None,
    prazos: dict | None = None,
    collection: dict | None = None,
    analysis: dict | None = None,
) -> dict:
    return {
        "captured_at": "2026-03-13T12:00:00",
        "processo": processo,
        "documento": processo,
        "requested_type": "pt",
        "resolved_document_type": "plano_trabalho",
        "collection": collection or {"selection_reason": "primeiro_resultado_mais_recente"},
        "snapshot": {
            "text": text,
            "tables": tables or [],
            "extraction_mode": extraction_mode,
        },
        "prazos": prazos or {},
        "analysis": analysis or {},
    }


class PTNormalizerTests(unittest.TestCase):
    def test_parse_prazos_tem_uma_definicao_e_preserva_formatos_ativos(self) -> None:
        source_path = Path(__file__).resolve().parents[1] / "backend" / "app" / "rpa" / "sei" / "document_text_extractor.py"
        tree = ast.parse(source_path.read_text(encoding="utf-8"))
        definitions = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "parse_prazos"]
        self.assertEqual(len(definitions), 1)

        cases = (
            (
                "PREVISAO DE INICIO E TERMINO Inicio (mes/ano): JUN/2025 Termino (mes/ano): JUN/2030",
                ("encontrado", "2025-06-01", "2030-06-30"),
            ),
            ("PERIODO DE EXECUCAO 01/01/2025 a 31/12/2025", ("encontrado", "2025-01-01", "2025-12-31")),
            ("Inicio: 01/2025", ("parcial", "2025-01-01", "")),
            ("Plano de trabalho sem periodo informado.", ("nao_encontrado", "", "")),
        )
        for text, expected in cases:
            with self.subTest(text=text):
                result = parse_prazos(text)
                self.assertEqual((result["status"], result["inicio_data"], result["termino_data"]), expected)

    def test_atribuicoes_expoem_aplicabilidade_sem_adjudicar_vazio(self) -> None:
        cases = (
            (
                "RESPONSABILIDADES DOS PARTICIPES: Compete ao CENSIPAM coordenar as atividades. OBJETO: cooperacao.",
                "PRESENT",
            ),
            ("RESPONSABILIDADES DOS PARTICIPES: Nao se aplica. OBJETO: cooperacao.", "NOT_APPLICABLE"),
            ("PLANO DE TRABALHO. OBJETO: cooperacao.", "NOT_EVALUATED"),
        )
        for text, expected_state in cases:
            with self.subTest(expected_state=expected_state):
                payload = _payload("60090.000001/2026-00", text)
                record = build_normalized_record(payload, {}, Path("pt.json"))
                fields = {
                    field["field_name"]: field
                    for field in build_pt_v2_record(record, payload, {})["fields"]
                }
                self.assertEqual(record["atribuicoes_state"], expected_state)
                self.assertEqual(fields["atribuições_raw"]["state"], expected_state)
                if expected_state == "NOT_EVALUATED":
                    self.assertEqual(record["atribuições_raw"], "")

    @staticmethod
    def _canonical_record(processo: str, candidate_id: str, score: int, *, eligible: bool = True) -> tuple[dict, dict]:
        record = {
            "processo": processo,
            "documento": candidate_id,
            "canonical_score": str(score),
            "validation_status": VALIDATION_STATUS_VALID if eligible else VALIDATION_STATUS_NON_CANONICAL,
            "publication_status": PUBLICATION_STATUS_GOLD if eligible else PUBLICATION_STATUS_SILVER,
            "classification_reason": "candidate" if eligible else "ineligible",
        }
        payload = {
            "collection": {"candidate_id": candidate_id, "document_id": f"DOC-{candidate_id}"},
            "snapshot": {},
        }
        return record, payload

    def test_pt_canonical_selection_covers_winner_abstention_and_process_cardinality(self) -> None:
        cases = (
            ("clear", [("A", 9, True), ("B", 6, True)], 5, 2, "SELECTED", "A", "canonical.selected"),
            ("below", [("A", 4, True), ("B", 3, True)], 5, 1, "UNRESOLVED", None, "canonical.unresolved.below_threshold"),
            ("margin", [("A", 9, True), ("B", 8, True)], 5, 2, "UNRESOLVED", None, "canonical.unresolved.insufficient_margin"),
            ("tie", [("A", 9, True), ("B", 9, True)], 5, 1, "TIE", None, "canonical.unresolved.tie"),
            ("ineligible", [("A", 9, False)], 5, 1, "INELIGIBLE", None, "canonical.unresolved.no_candidate"),
            ("single", [("A", 9, True)], 5, 2, "SELECTED", "A", "canonical.selected"),
        )
        for name, candidates, threshold, margin, expected_state, winner, reason in cases:
            with self.subTest(name=name):
                pairs = [self._canonical_record("P1", candidate[0], candidate[1], eligible=candidate[2]) for candidate in candidates]
                records = [pair[0] for pair in pairs]
                payloads = {id(pair[0]): pair[1] for pair in pairs}
                apply_pt_canonical_selection(records, payloads, threshold=threshold, min_margin=margin)
                gold = [record for record in records if record["publication_status"] == PUBLICATION_STATUS_GOLD]
                self.assertLessEqual(len(gold), 1)
                self.assertEqual([record["documento"] for record in gold], [winner] if winner else [])
                self.assertEqual(records[0]["canonical_state"], expected_state)
                self.assertTrue(all(record["canonical_selection_reason"] == reason for record in records))

    def test_pt_canonical_selection_downgrades_residual_gold_and_is_process_local_and_deterministic(self) -> None:
        specs = [("P1", "A", 9), ("P1", "B", 6), ("P2", "C", 4), ("P2", "D", 3), ("P3", "E", 10)]
        pairs = [self._canonical_record(*spec) for spec in specs]
        records = [pair[0] for pair in pairs]
        payloads = {id(pair[0]): pair[1] for pair in pairs}
        apply_pt_canonical_selection(records, payloads, threshold=5, min_margin=2)

        by_process = {
            process_id: [record for record in records if record["processo"] == process_id]
            for process_id in ("P1", "P2", "P3")
        }
        self.assertEqual([[r["documento"] for r in rows if r["publication_status"] == PUBLICATION_STATUS_GOLD] for rows in by_process.values()], [["A"], [], ["E"]])
        loser = next(record for record in records if record["documento"] == "B")
        self.assertEqual(loser["publication_status"], PUBLICATION_STATUS_SILVER)
        self.assertEqual(loser["canonical_state"], "UNRESOLVED")
        self.assertIn(loser, records)

        reversed_pairs = [self._canonical_record(*spec) for spec in reversed(specs)]
        reversed_records = [pair[0] for pair in reversed_pairs]
        apply_pt_canonical_selection(
            reversed_records,
            {id(pair[0]): pair[1] for pair in reversed_pairs},
            threshold=5,
            min_margin=2,
        )
        decisions = sorted((r["processo"], r["documento"], r["canonical_state"], r["publication_status"]) for r in records)
        reversed_decisions = sorted((r["processo"], r["documento"], r["canonical_state"], r["publication_status"]) for r in reversed_records)
        self.assertEqual(decisions, reversed_decisions)

    def test_vigencia_relativa_em_anos_usa_termino_inclusivo(self) -> None:
        period = normalize_pt_period(
            "a partir da assinatura",
            "2 anos a partir da assinatura",
            {"signature_date": "2024-02-29"},
        )
        self.assertEqual(period.prazo_inicio, "2024-02-29")
        self.assertEqual(period.prazo_fim, "2026-02-27")
        self.assertEqual((period.rule_amount, period.rule_unit, period.rule_anchor), ("2", "anos", "assinatura"))

    def test_vigencia_relativa_em_meses_respeita_calendario_e_termino_inclusivo(self) -> None:
        period = normalize_pt_period(
            "a partir da assinatura",
            "18 meses a partir da assinatura",
            {"signature_date": "2024-08-31"},
        )
        self.assertEqual(period.prazo_inicio, "2024-08-31")
        self.assertEqual(period.prazo_fim, "2026-02-27")

    def test_periodo_explicito_prevalece_sobre_regra_relativa_e_assinatura(self) -> None:
        payload = _payload(
            "60090.000001/2025-00",
            """
            Vigencia de 01/01/2025 a 31/12/2025.
            Prazo de 12 meses a partir da assinatura.
            Documento assinado eletronicamente por Pessoa Um, em 10/06/2024.
            """,
        )
        record = build_normalized_record(payload, {}, Path("pt.json"))
        self.assertEqual(record["vigencia_inicio"], "2025-01-01")
        self.assertEqual(record["vigencia_fim"], "2025-12-31")
        self.assertEqual(record["period_source"], PERIOD_SOURCE_DIRECT)

    def test_vigencia_raw_documental_prevalece_sobre_preview_divergente(self) -> None:
        payload = _payload(
            "60090.000001/2025-00",
            """
            Inicio: imediatamente apos a assinatura.
            Termino: 18 meses apos a assinatura.
            Documento assinado eletronicamente por Pessoa Um, em 31/08/2024.
            """,
            prazos={
                "inicio_raw": "imediatamente apos a assinatura",
                "termino_raw": "18 meses apos a assinatura",
            },
        )
        record = build_normalized_record(payload, {"vigencia": "12 meses"}, Path("pt.json"))
        self.assertEqual(record["vigencia_raw"], "imediatamente apos a assinatura a 18 meses apos a assinatura")
        self.assertEqual(record["vigencia_raw_source"], "document_text")
        self.assertEqual(record["vigencia_preview_raw"], "12 meses")

    def test_fragmentos_de_prazos_nao_apagam_regra_documental_completa(self) -> None:
        payload = _payload(
            "60090.000001/2025-00",
            """
            O presente plano de trabalho vigorara pelo prazo de 60 meses,
            a partir da data de sua assinatura.
            Documento assinado eletronicamente por Pessoa Um, em 20/12/2021.
            """,
            prazos={
                "inicio_raw": "imediatamente apos a",
                "termino_raw": "cinco anos apos a",
            },
        )

        record = build_normalized_record(payload, {}, Path("pt.json"))

        self.assertEqual(record["rule_anchor"], "assinatura")
        self.assertEqual(record["vigencia_inicio"], "2021-12-20")
        self.assertEqual(record["vigencia_fim"], "2026-12-19")
        self.assertIn("60 meses", record["vigencia_raw"])

    def test_regra_da_preview_sem_regra_documental_fica_estruturada_e_nao_resolvida(self) -> None:
        payload = _payload("60090.000001/2025-00", "PLANO DE TRABALHO sem periodo observado.")
        record = build_normalized_record(
            payload,
            {"vigencia": "12 meses a partir da assinatura"},
            Path("pt.json"),
        )
        self.assertEqual(record["vigencia_raw"], "12 meses a partir da assinatura")
        self.assertEqual(record["vigencia_raw_source"], "preview")
        self.assertEqual((record["rule_amount"], record["rule_unit"], record["rule_anchor"]), ("12", "meses", "assinatura"))
        self.assertEqual(record["vigencia_inicio"], "")
        self.assertEqual(record["vigencia_fim"], "")
        self.assertEqual(record["field_source_vigencia"], "preview")
        self.assertEqual(record["field_evidence_vigencia"], "12 meses a partir da assinatura")
        self.assertEqual(record["vigencia_textual_state"], "PRESENT")
        self.assertEqual(record["vigencia_period_state"], "UNRESOLVED")

    def test_pdf_native_periodo_explicito_e_metas(self) -> None:
        payload = _payload(
            "60090.001292/2025-24",
            """
            Participe 2: MB-EMA CNPJ 00.000.000/0001-00.
            2.2. Periodo de Execucao 5 de novembro de 2025 a 5 de novembro de 2030.
            2.3. Identificacao do Objeto O objeto do presente Plano de Trabalho e a execucao colaborativa de atividades.
            5. METODOLOGIA E INTERVENCAO
            5.1. Meta 1 - Deteccao de embarcacoes nao colaborativas.
            5.1.1. Acao 1 - Reunioes tecnicas.
            5.1.2. Acao 2 - Compartilhamento de dados.
            6. UNIDADE RESPONSAVEL
            """,
            extraction_mode="pdf_native",
        )
        preview = {"parceiro": "MB-EMA", "vigencia": "60 meses", "objeto": "execucao colaborativa de atividades"}
        record = build_normalized_record(payload, preview, Path("plano_trabalho_60090.001292_2025-24.json"))
        self.assertEqual(record["vigencia_inicio"], "")
        self.assertEqual(record["vigencia_fim"], "")
        self.assertEqual(record["prazo_inicio"], "2025-11-05")
        self.assertEqual(record["prazo_fim"], "2030-11-05")
        self.assertEqual(record["period_source"], PERIOD_SOURCE_DIRECT)
        self.assertTrue(record["metas_raw"])
        self.assertTrue(record["acoes_raw"])
        self.assertEqual(record["normalization_status"], "completo_padronizado")
        self.assertEqual(record["publication_status"], PUBLICATION_STATUS_GOLD)

    def test_pdf_ocr_duracao_relativa_com_assinatura(self) -> None:
        payload = _payload(
            "60090.000692/2021-99",
            """
            PLANO DE TRABALHO ENTRE CENSIPAM E IFB.
            Participe 2: IFB Instituto Federal de Brasilia CNPJ 00.000.000/0001-00.
            OBJETO: concessao de estagio obrigatorio.
            4. ETAPAS, EXECUCAO E CRONOGRAMA:
            Meta 1 - Realizacao do estagio curricular obrigatorio.
            Acao: apresentacao do Plano de Atividades semestral.
            Produto: Plano de Atividades de estagio.
            Meta 2 - Consolidacao do conhecimento teorico e pratico.
            Acao: Organizacao do relatorio e acervo documental.
            Produto: Relatorio de Estagio.
            8. PREVISAO DE INICIO E TERMINO:
            O presente plano de trabalho vigorara pelo prazo de 60 (sessenta) meses,
            a partir da data de sua assinatura.
            Documento assinado eletronicamente por Pessoa Um, em 5 de fevereiro de 2022.
            """,
            extraction_mode="pdf_ocr",
        )
        preview = {
            "parceiro": "IFB Instituto Federal de Brasilia",
            "vigencia": "60 meses",
            "objeto": "concessao de estagio obrigatorio",
        }
        record = build_normalized_record(payload, preview, Path("plano_trabalho_60090.000692_2021-99.json"))
        self.assertEqual(record["vigencia_inicio"], "2022-02-05")
        self.assertEqual(record["vigencia_fim"], "2027-02-04")
        self.assertEqual(record["period_source"], PERIOD_SOURCE_SIGNATURE)
        self.assertEqual(record["data_assinatura"], "2022-02-05")
        self.assertEqual(record["rule_anchor"], "assinatura")
        self.assertTrue(record["metas_raw"])
        self.assertTrue(record["acoes_raw"])
        self.assertEqual(record["normalization_status"], "completo_padronizado")
        self.assertEqual(record["publication_status"], PUBLICATION_STATUS_GOLD)

    def test_pdf_ocr_dateline_degradada_nao_comprova_assinatura(self) -> None:
        payload = _payload(
            "60090.000692/2021-99",
            """
            PLANO DE TRABALHO ENTRE CENSIPAM E IFB.
            Participe 2: IFB Instituto Federal de Brasilia CNPJ 00.000.000/0001-00.
            OBJETO: concessao de estagio obrigatorio.
            8. PREVISAO DE INICIO E TERMINO:
            O presente plano de trabalho vigorara pelo prazo de 60 (sessenta) meses,
            a partir da data de sua assinatura.
            Brasilia, Ł5 de fevereiro de 2022.
            7. METAS A SEREM ATINGIDAS:
            Meta 1 - Supervisao do estagio curricular.
            Acao: Organizacao do ensino aplicado aos discentes.
            """,
            extraction_mode="pdf_ocr",
        )
        preview = {
            "parceiro": "IFB Instituto Federal de Brasilia",
            "vigencia": "60 meses",
            "objeto": "concessao de estagio obrigatorio",
        }
        record = build_normalized_record(payload, preview, Path("plano_trabalho_60090.000692_2021-99.json"))
        self.assertEqual(record["data_assinatura"], "")
        self.assertEqual(record["vigencia_inicio"], "")
        self.assertEqual(record["vigencia_fim"], "")
        self.assertEqual(record["publication_status"], PUBLICATION_STATUS_SILVER)

    def test_html_dom_assinatura_eletronica(self) -> None:
        payload = _payload(
            "60092.000220/2021-16",
            """
            PLANO DE TRABALHO ENTRE CENSIPAM E IFPA.
            Participe 2: IFPA INSTITUTO FEDERAL DE EDUCACAO, CIENCIA E TECNOLOGIA DO PARA CNPJ 00.000.000/0001-00.
            OBJETO: oportunidade de vivencia interdisciplinar.
            4. ETAPAS E EXECUCAO E CRONOGRAMA:
            Meta 1 - Realizacao do estagio curricular supervisionado obrigatorio.
            Acao: apresentacao do Plano de Atividades.
            Produto: Plano de Atividades de estagio.
            Meta 2 - Consolidacao do conhecimento teorico e pratico.
            Acao: organizacao do relatorio e acervo documental.
            Produto: Relatorio de Estagio.
            8. PREVISAO DE INICIO E TERMINO:
            O presente plano de trabalho vigorara pelo prazo de 60 (sessenta) meses,
            a partir da data de sua assinatura.
            Documento assinado eletronicamente por Rafael Pinto Costa, Diretor-Geral, em 04/08/2022.
            """,
        )
        preview = {
            "parceiro": "IFPA INSTITUTO FEDERAL DE EDUCACAO, CIENCIA E TECNOLOGIA DO PARA",
            "vigencia": "60 meses",
            "objeto": "oportunidade de vivencia interdisciplinar",
        }
        record = build_normalized_record(payload, preview, Path("plano_trabalho_60092.000220_2021-16.json"))
        self.assertEqual(record["data_assinatura"], "2022-08-04")
        self.assertEqual(record["datas_assinatura"], "2022-08-04")
        self.assertEqual(record["vigencia_inicio"], "2022-08-04")
        self.assertEqual(record["vigencia_fim"], "2027-08-03")
        self.assertEqual(record["period_source"], PERIOD_SOURCE_SIGNATURE)
        self.assertTrue(record["metas_raw"])
        self.assertTrue(record["acoes_raw"])
        self.assertEqual(record["normalization_status"], "completo_padronizado")

    def test_pt_partner_uses_named_unit_in_the_participant_table(self) -> None:
        path = Path("synthetic_pt.json")
        rows = [["PARTÍCIPE 2"], ["Unidade:", "Universidade Alfa (UA)", "CNPJ:", "00.000.000/0001-01"],
                ["Representante", "Pessoa A"], ["PARTÍCIPE 1"], ["Unidade:", "Instituto Beta (IB)"]]
        payload = {"snapshot": {"text": "PLANO DE TRABALHO\nObjeto: entrega institucional.", "tables": [{"rows": rows}]}}
        preview = {"parceiro": "Universidade Citada"}
        legacy = build_normalized_record(payload, preview, path)
        self.assertEqual(legacy["parceiro"], "Universidade Alfa (UA)")
        v2 = build_pt_v2_record(legacy, payload, preview, source_path=path)
        field = next(item for item in v2["fields"] if item["field_name"] == "parceiro")
        self.assertEqual(field["value"], legacy["parceiro"])
        location = field["evidences"][0]["location"]
        self.assertEqual((location["table_index"], location["row_index"], location["column_index"]), (1, 2, 2))

        payload["snapshot"]["tables"].append({"rows": [["PARTÍCIPE 2"], ["Unidade", "Universidade Gama"]]})
        legacy = build_normalized_record(payload, preview, path)
        self.assertEqual(legacy["parceiro"], "")
        v2 = build_pt_v2_record(legacy, payload, preview, source_path=path)
        field = next(item for item in v2["fields"] if item["field_name"] == "parceiro")
        self.assertEqual((field["state"], field["value"]), ("CONFLICT", None))
        self.assertEqual({item["raw_evidence"] for item in field["evidences"]}, {"Universidade Alfa (UA)", "Universidade Gama"})

        for heading, expected in (("1.2. PARTÍCIPE", "Unidade de Pesquisa Alfa"),
                                  ("1.2. PARTÍCIPE 2 - UALFA", "UALFA"),
                                  ("1.2. PARTÍCIPE 2 - EXECUTOR", "Unidade de Pesquisa Alfa")):
            with self.subTest(heading=heading):
                payload["snapshot"]["tables"] = [{"rows": [[heading], ["Unidade:", "Unidade de Pesquisa Alfa"]]}]
                legacy = build_normalized_record(payload, preview, path)
                self.assertEqual(legacy["parceiro"], expected)

        payload["snapshot"] = {"text": (
            "PLANO DE TRABALHO\nPARTÍCIPE 1\nUnidade: Instituto Alfa (IA) CNPJ: 00.000.000/0001-01\n"
            "PARTÍCIPE 2\nUnidade: Centro Gestor do Projeto (CENSIPAM)\n"
            "OBJETO: cooperação institucional\nPartícipe 3\nUnidade: Universidade citada"
        )}
        legacy = build_normalized_record(payload, preview, path)
        self.assertEqual(legacy["parceiro"], "Instituto Alfa (IA)")
        v2 = build_pt_v2_record(legacy, payload, preview, source_path=path)
        field = next(item for item in v2["fields"] if item["field_name"] == "parceiro")
        self.assertEqual(field["evidences"][0]["rule_id"], "pt.parceiro.qualificacao_textual")

    def test_parceiro_executor_e_acoes_por_tabela(self) -> None:
        payload = _payload(
            "61074.007095/2020-75",
            """
            b. Outros Participes - Executor Orgao / Entidade Estado-Maior da Armada - EMA CNPJ 00.394.502/0074-08.
            IDENTIFICACAO DO OBJETO Construcao de agenda de capacitacao nos temas objeto deste Plano de Trabalho.
            2. DESCRICAO DO PROJETO.
            Periodo de Execucao OUT2020 a OUT2025.
            """,
            tables=[
                {
                    "rows": [
                        ["METAS", "ACAO", "RESPONSAVEL", "PERIODO", "SITUACAO"],
                        ["1", "Nivelamento de Procedimentos", "1 - Reuniao tecnica de alinhamento.", "DGMM/Censipam", "OUT2020"],
                        ["2 - Construcao de agenda de capacitacao.", "DGMM/Censipam", "NOV2020", ""],
                    ]
                }
            ],
        )
        preview = {
            "vigencia": "out2020 a out2025",
            "objeto": "Construcao de agenda de capacitacao nos temas objeto deste Plano de Trabalho",
        }
        record = build_normalized_record(payload, preview, Path("plano_trabalho_61074.007095_2020-75.json"))
        self.assertIn("Estado-Maior da Armada", record["parceiro"])
        self.assertEqual(record["vigencia_inicio"], "")
        self.assertEqual(record["vigencia_fim"], "")
        self.assertEqual(record["prazo_inicio_raw"], "out 2020")
        self.assertEqual(record["prazo_fim_raw"], "out 2025")
        self.assertTrue(record["acoes_raw"])
        self.assertEqual(record["normalization_status"], "parcial_padronizado")

    def test_tabela_execucao_com_titulo_antes_do_cabecalho(self) -> None:
        payload = _payload(
            "60090.000445/2023-54",
            """
            PLANO DE TRABALHO - PT.
            Participe 2: Visiona Tecnologia Espacial S/A CNPJ 00.000.000/0001-00.
            OBJETO: execucao da cooperacao tecnica e operacional entre as participes.
            Periodo de Execucao 01/08/2023 a 31/08/2026.
            """,
            tables=[
                {
                    "rows": [
                        ["10. PLANO DE ACAO E CRONOGRAMA DE EXECUCAO"],
                        ["METAS", "ACAO", "RESPONSAVEL", "2023", "2024-2027", "SITUACAO"],
                        ["1", "Alinhamento entre as equipes do Censipam e Visiona.", "Reuniao", "CENSIPAM/Visiona", "", "X", "", "X", "Ja realizada"],
                        ["2", "Desenvolvimento de metodologia para recebimento de imagens.", "-", "CENSIPAM/Visiona", "", "X", "", "", ""],
                        ["6", "Difusao de conhecimentos e geracao conjunta de produtos.", "-", "CENSIPAM/Visiona", "", "X", "X", "X", ""],
                    ]
                }
            ],
            prazos={"inicio_raw": "01/08/2023", "termino_raw": "31/08/2026"},
        )
        preview = {
            "parceiro": "Visiona Tecnologia Espacial S/A",
            "vigencia": "60 meses.",
            "objeto": "execucao da cooperacao tecnica e operacional entre as participes",
        }
        record = build_normalized_record(payload, preview, Path("plano_trabalho_60090.000445_2023-54.json"))
        self.assertIn("1 | Alinhamento entre as equipes", record["metas_raw"])
        self.assertIn("6 | Difusao de conhecimentos", record["metas_raw"])
        self.assertIn("Reuniao | CENSIPAM/Visiona", record["acoes_raw"])
        self.assertEqual(record["normalization_status"], "completo_padronizado")
        self.assertEqual(record["publication_status"], PUBLICATION_STATUS_GOLD)

    def test_tabela_execucao_com_cabecalho_dividido_em_duas_linhas(self) -> None:
        payload = _payload(
            "60093.000183/2021-36",
            """
            PLANO DE TRABALHO.
            Participe 2: CPRM CNPJ 00.000.000/0001-00.
            OBJETO: intercambio de informacoes para monitoramento hidrometeorologico.
            Periodo de Execucao 01/03/2023 a 31/03/2028.
            """,
            tables=[
                {
                    "rows": [
                        ["ACAO E CRONOGRAMA", "INDICADOR FISICO", "CRONOGRAMA DE EXECUCAO", "RESPONSAVEL"],
                        ["METAS", "ETAPA", "ESPECIFICACAO", "UNID", "QUANT", "Inicio", "Termino"],
                        ["1 NIVELAMENTO DE PROCEDIMENTOS", "1.1", "Reuniao tecnica para definicao dos cenarios.", "Reuniao", "2", "MAR/23", "MAR/27", "COHIDRO/CPRM"],
                        ["1.2", "Construcao de agenda de capacitacao.", "Agenda", "1", "ABR/23", "ABR/26", "COHIDRO/CPRM"],
                        ["2 PRODUTOS HIDROMETEOROLOGICOS", "2.1", "Analise espaco temporal dos niveis.", "Relatorio", "1", "MAR/23", "ABR/26", "COHIDRO/CPRM"],
                    ]
                }
            ],
            prazos={"inicio_raw": "01/03/2023", "termino_raw": "31/03/2028"},
        )
        preview = {
            "parceiro": "CPRM",
            "vigencia": "60 meses.",
            "objeto": "intercambio de informacoes para monitoramento hidrometeorologico",
        }
        record = build_normalized_record(payload, preview, Path("plano_trabalho_60093.000183_2021-36.json"))
        self.assertIn("1 NIVELAMENTO DE PROCEDIMENTOS", record["metas_raw"])
        self.assertIn("2 PRODUTOS HIDROMETEOROLOGICOS", record["metas_raw"])
        self.assertIn("1.2 | Construcao de agenda de capacitacao", record["acoes_raw"])
        self.assertEqual(record["normalization_status"], "completo_padronizado")
        self.assertEqual(record["publication_status"], PUBLICATION_STATUS_GOLD)

    def test_tabela_generica_nao_vira_execucao_sem_cabecalho_forte(self) -> None:
        payload = _payload(
            "60090.000033/2021-52",
            """
            PLANO DE TRABALHO.
            Periodo de Execucao OUT/2021 a OUT/2025.
            """,
            tables=[
                {
                    "rows": [
                        ["Responsavel", "Acoes previstas"],
                        ["CENSIPAM", "Apoiar as atividades administrativas do acordo."],
                    ]
                }
            ],
        )
        preview = {
            "parceiro": "COMAE",
            "vigencia": "48 meses",
            "objeto": "cooperacao entre Censipam e COMAE",
        }
        record = build_normalized_record(payload, preview, Path("plano_trabalho_60090.000033_2021-52.json"))
        self.assertEqual(record["metas_raw"], "")
        self.assertEqual(record["acoes_raw"], "")
        self.assertNotEqual(record["normalization_status"], "completo_padronizado")
        self.assertEqual(record["publication_status"], PUBLICATION_STATUS_SILVER)

    def test_pdf_native_sem_vigencia_global_permanece_parcial(self) -> None:
        payload = _payload(
            "60090.000702/2025-10",
            """
            Participe 2: INSTITUTO NACIONAL DE PESQUISAS ESPACIAIS (INPE) CNPJ 00.000.000/0001-00.
            OBJETO: execucao de atividades entre o INPE e CENSIPAM.
            Fase A: Assinatura do Acordo de Parceria. Meta1: Assinatura do Acordo.
            Atividade A.1. Definir as missoes que serao rastreadas.
            Fase B: Definicao da Interface - Meta 2: Documento de interface INPE-CENSIPAM.
            Atividade B.1. Definir protocolo de comunicacao.
            Fase F: Rotina - Meta 6: Operacao de Rotina.
            Atividade F.1. Criar um plano de voo definindo quais satelites serao rastreados.
            Atividade F.4. Gerar relatorio mensal da disponibilidade do sistema.
            """,
            extraction_mode="pdf_native",
        )
        preview = {
            "parceiro": "INSTITUTO NACIONAL DE PESQUISAS ESPACIAIS (INPE)",
            "vigencia": "60 meses.",
            "objeto": "execucao de atividades entre o INPE e CENSIPAM",
        }
        record = build_normalized_record(payload, preview, Path("plano_trabalho_60090.000702_2025-10.json"))
        self.assertEqual(record["vigencia_inicio"], "")
        self.assertEqual(record["vigencia_fim"], "")
        self.assertTrue(record["metas_raw"])
        self.assertTrue(record["acoes_raw"])
        self.assertEqual(record["normalization_status"], "parcial_padronizado")
        self.assertEqual(record["publication_status"], PUBLICATION_STATUS_SILVER)

    def test_pdf_native_inicio_termino_inline_ignora_cabecalho_de_impressao(self) -> None:
        text = """
            PLANO DE TRABALHO
            Participe 2: INSTITUTO NACIONAL DE PESQUISAS ESPACIAIS (INPE) CNPJ 00.000.000/0001-00.
            2. IDENTIFICACAO DO OBJETO
            INICIO(MES/ANO) JUNHO/2025
            TERMINO(MES/ANO) JUNHO/2030
            11/11/2025, 09:59 SEI/MCTI - 13091424 - Anexo
            https://sei.mcti.gov.br/sei/controlador.php?acao=documento_imprimir_web&id_documento=14176805 1/9
            OBJETO: execucao de atividades entre o INPE e CENSIPAM.
            10. PLANO DE ACAO E CRONOGRAMA FISICO DE EXECUCAO
            Meta 1 - Desenvolver novos procedimentos.
            Atividade F.4. Gerar relatorio mensal da disponibilidade do sistema.
        """
        prazos = parse_prazos(text)
        self.assertEqual(prazos["inicio_data"], "2025-06-01")
        self.assertEqual(prazos["termino_data"], "2030-06-30")

        payload = _payload(
            "60090.000702/2025-10",
            text,
            extraction_mode="pdf_native",
            prazos=prazos,
        )
        preview = {
            "parceiro": "INSTITUTO NACIONAL DE PESQUISAS ESPACIAIS (INPE)",
            "vigencia": "60 meses.",
            "objeto": "execucao de atividades entre o INPE e CENSIPAM",
        }
        record = build_normalized_record(payload, preview, Path("plano_trabalho_60090.000702_2025-10.json"))
        self.assertEqual(record["vigencia_inicio"], "")
        self.assertEqual(record["vigencia_fim"], "")
        self.assertEqual(record["prazo_inicio_raw"], "junho/2025")
        self.assertEqual(record["prazo_fim_raw"], "junho/2030")
        self.assertEqual(record["period_source"], PERIOD_SOURCE_DIRECT)
        self.assertEqual(record["publication_status"], PUBLICATION_STATUS_SILVER)

    def test_placeholder_nao_conta_como_periodo_valido(self) -> None:
        payload = _payload(
            "60090.000033/2021-52",
            """
            Plano de Trabalho.
            Acao: operacao das antenas.
            8. PREVISAO DE INICIO E TERMINO: inserir previsao de inicio e termino.
            """,
            extraction_mode="zip_docx",
        )
        preview = {"parceiro": "COMAE", "vigencia": "48 meses", "objeto": "cooperacao entre Censipam e COMAE"}
        record = build_normalized_record(payload, preview, Path("plano_trabalho_60090.000033_2021-52.json"))
        self.assertNotEqual(record["normalization_status"], "completo_padronizado")
        self.assertEqual(record["publication_status"], PUBLICATION_STATUS_SILVER)

    def test_periodo_incompleto_rebaixa_falso_positivo(self) -> None:
        payload = _payload(
            "60093.000125/2020-21",
            """
            ACAO E CRONOGRAMA.
            Meta 1 - Apoio tecnico para monitoramento.
            O presente plano de trabalho tem por objetivo apoiar acoes do monitoramento estadual.
            """,
            extraction_mode="zip_docx",
            prazos={"termino_raw": "o presente plano de trabalho tem por"},
        )
        preview = {"parceiro": "SEDAM/RO", "vigencia": "60 meses.", "objeto": "apoio tecnico no monitoramento"}
        record = build_normalized_record(payload, preview, Path("plano_trabalho_60093.000125_2020-21.json"))
        self.assertEqual(record["prazo_fim"], "")
        self.assertEqual(record["period_source"], PERIOD_SOURCE_NOISE)
        self.assertNotEqual(record["normalization_status"], "completo_padronizado")
        self.assertEqual(record["publication_status"], PUBLICATION_STATUS_SILVER)

    def test_pt_minuta_documentacao_fica_na_silver_mesmo_com_conteudo_extraivel(self) -> None:
        payload = _payload(
            "60093.000125/2020-21",
            """
            MINUTA DE PLANO DE TRABALHO PARA ACORDO DE COOPERACAO TECNICA
            PLANO DE TRABALHO
            IDENTIFICACAO DO OBJETO
            Inicio: JUN/2020
            Termino: JUN/2025
            Objeto: apoio tecnico entre o Censipam e a SEDAM.
            8 - PLANO DE ACAO E CRONOGRAMA DE EXECUCAO
            Meta 1 - Nivelamento de procedimentos.
            Acao 1: Reuniao tecnica.
            """,
            extraction_mode="zip_docx",
            prazos={"inicio_raw": "JUN/2020", "termino_raw": "JUN/2025"},
            collection={
                "selection_reason": "highest_tree_match_score",
                "chosen_documento": "Documentação - Minutas ACT e Plano de Trabalho (2358804)",
            },
            analysis={
                "doc_class": "pt_minuta_documentacao",
                "resolved_document_type": "plano_trabalho",
                "is_canonical_candidate": False,
                "validation_status": VALIDATION_STATUS_NON_CANONICAL,
                "classification_reason": CLASSIFICATION_REASON_MINUTA_DOCUMENTACAO,
            },
        )
        preview = {"parceiro": "SEDAM/RO", "vigencia": "60 meses.", "objeto": "apoio tecnico no monitoramento"}
        record = build_normalized_record(payload, preview, Path("plano_trabalho_60093.000125_2020-21.json"))
        self.assertEqual(record["validation_status"], VALIDATION_STATUS_NON_CANONICAL)
        self.assertEqual(record["classification_reason"], CLASSIFICATION_REASON_MINUTA_DOCUMENTACAO)
        self.assertEqual(record["publication_status"], PUBLICATION_STATUS_SILVER)

    def test_periodo_relativo_se_abstem_com_assinaturas_em_dias_distintos(self) -> None:
        payload = _payload(
            "60090.000269/2020-16",
            """
            PLANO DE TRABALHO - PT 2
            Inicio: imediatamente apos a assinatura.
            Termino: cinco anos apos a assinatura.
            Documento assinado eletronicamente por Sergio Nathan Marinho Goldstein, em 14/12/2021.
            Documento assinado eletronicamente por Evaristo Eduardo de Miranda, em 20/12/2021.
            Documento assinado eletronicamente por Jose Gilberto Jardine, em 20/12/2021.
            """,
            prazos={
                "inicio_raw": "imediatamente apos a assinatura",
                "termino_raw": "cinco anos apos a assinatura",
            },
        )
        preview = {
            "parceiro": "EMBRAPA",
            "vigencia": "5 anos",
            "objeto": "integracao de esforcos",
        }
        record = build_normalized_record(payload, preview, Path("plano_trabalho_60090.000269_2020-16.json"))
        self.assertEqual(record["data_assinatura"], "")
        self.assertEqual(record["datas_assinatura"], "2021-12-14 | 2021-12-20")
        self.assertEqual(record["prazo_inicio"], "")
        self.assertEqual(record["prazo_fim"], "")
        self.assertEqual(record["period_source"], PERIOD_SOURCE_RELATIVE)
        self.assertEqual(record["period_class"], PERIOD_CLASS_RELATIVE_SIGNATURE)
        self.assertEqual(record["rule_amount"], "5")
        self.assertEqual(record["rule_unit"], "anos")
        self.assertEqual(record["rule_anchor"], "assinatura")

    def test_assinaturas_duplicadas_nao_criam_ambiguidade_artificial(self) -> None:
        payload = _payload(
            "60090.000269/2020-16",
            """
            Inicio: imediatamente apos a assinatura.
            Termino: cinco anos apos a assinatura.
            Documento assinado eletronicamente por Pessoa Um, em 14/12/2021.
            Documento assinado eletronicamente por Pessoa Dois, em 14/12/2021.
            """,
            prazos={
                "inicio_raw": "imediatamente apos a assinatura",
                "termino_raw": "cinco anos apos a assinatura",
            },
        )

        record = build_normalized_record(payload, {}, Path("pt.json"))

        self.assertEqual(record["datas_assinatura"], "2021-12-14")
        self.assertEqual(record["data_assinatura"], "2021-12-14")
        self.assertEqual(record["vigencia_inicio"], "2021-12-14")

    def test_data_nao_relacionada_nao_vira_ancora_de_assinatura(self) -> None:
        payload = _payload(
            "60090.000269/2020-16",
            """
            Cronograma historico: 14/12/2021.
            Inicio: imediatamente apos a assinatura.
            Termino: cinco anos apos a assinatura.
            Documento assinado eletronicamente por Pessoa Um, em 20/12/2021.
            """,
            prazos={
                "inicio_raw": "imediatamente apos a assinatura",
                "termino_raw": "cinco anos apos a assinatura",
            },
        )

        record = build_normalized_record(payload, {}, Path("pt.json"))

        self.assertEqual(record["datas_assinatura"], "2021-12-20")
        self.assertEqual(record["data_assinatura"], "2021-12-20")
        self.assertEqual(record["vigencia_inicio"], "2021-12-20")

    def test_regra_relativa_sem_assinatura_observavel_permanece_nao_resolvida(self) -> None:
        payload = _payload(
            "60090.000269/2020-16",
            """
            Inicio: imediatamente apos a assinatura.
            Termino: doze meses apos a assinatura.
            """,
            prazos={
                "inicio_raw": "imediatamente apos a assinatura",
                "termino_raw": "doze meses apos a assinatura",
                "inicio_data": "2021-12-14",
            },
        )

        record = build_normalized_record(payload, {}, Path("pt.json"))

        self.assertEqual(record["data_assinatura"], "")
        self.assertEqual(record["vigencia_inicio"], "")
        self.assertEqual(record["vigencia_fim"], "")
        self.assertEqual(record["rule_anchor"], "assinatura")
        self.assertEqual(record["missing_base_date"], "true")

    def test_export_normalized_csv_publica_apenas_melhor_pt_por_processo(self) -> None:
        processo = "60090.000100/2026-00"
        base_text = """
            PLANO DE TRABALHO
            Participe 2: UNIVERSIDADE FEDERAL DE TESTE CNPJ 00.000.000/0001-00.
            OBJETO: cooperacao tecnica para pesquisa aplicada.
            Vigencia de 1 de janeiro de 2026 a 31 de dezembro de 2026.
            Meta 1 - Implantar rotina de acompanhamento.
            Acao 1 - Realizar reunioes tecnicas.
        """
        stronger_text = base_text + """
            Meta 2 - Consolidar indicadores de desempenho.
            Acao 2 - Publicar relatorio tecnico de acompanhamento.
            8. PREVISAO DE INICIO E TERMINO.
        """
        output_dir = Path.cwd() / "tests" / "_tmp_pt_normalizer_export"
        if output_dir.exists():
            shutil.rmtree(output_dir, ignore_errors=True)
        output_dir.mkdir(parents=True, exist_ok=True)
        try:
            preview_path = output_dir / "parcerias_vigentes_latest.csv"
            with preview_path.open("w", encoding="utf-8-sig", newline="") as file_obj:
                writer = csv.DictWriter(
                    file_obj,
                    fieldnames=["processo", "parceiro", "vigencia", "objeto", "numero_act"],
                )
                writer.writeheader()
                writer.writerow(
                    {
                        "processo": processo,
                        "parceiro": "UNIVERSIDADE FEDERAL DE TESTE",
                        "vigencia": "12 meses",
                        "objeto": "cooperacao tecnica para pesquisa aplicada",
                        "numero_act": "01/2026",
                    }
                )

            weak_payload = _payload(
                processo,
                base_text,
                analysis={
                    "validation_status": VALIDATION_STATUS_VALID,
                    "is_canonical_candidate": True,
                    "internal_content_score": 3,
                },
            )
            weak_payload["collection"].update({"candidate_id": "PT-FRACO", "document_id": "DOC-FRACO"})
            weak_payload["documento"] = "PT-FRACO"
            strong_payload = _payload(
                processo,
                stronger_text,
                analysis={
                    "validation_status": VALIDATION_STATUS_VALID,
                    "is_canonical_candidate": True,
                    "internal_content_score": 7,
                },
            )
            strong_payload["collection"].update({"candidate_id": "PT-FORTE", "document_id": "DOC-FORTE"})
            strong_payload["documento"] = "PT-FORTE"

            (output_dir / "plano_trabalho_60090.000100_2026-00_tree_rank_001.json").write_text(
                json.dumps(weak_payload, ensure_ascii=False),
                encoding="utf-8",
            )
            (output_dir / "plano_trabalho_60090.000100_2026-00_tree_rank_002.json").write_text(
                json.dumps(strong_payload, ensure_ascii=False),
                encoding="utf-8",
            )

            result = export_normalized_csv(output_dir)

            self.assertEqual(result["records"], 1)
            with (output_dir / "pt_auditoria_latest.csv").open("r", encoding="utf-8-sig", newline="") as file_obj:
                audit_rows = list(csv.DictReader(file_obj))
            with (output_dir / "pt_normalizado_latest.csv").open("r", encoding="utf-8-sig", newline="") as file_obj:
                published_rows = list(csv.DictReader(file_obj))
            canonical_bytes = (output_dir / "pt_normalizado_latest.csv").read_bytes()
            compatibility_bytes = (output_dir / "pt_normalizado_completo_latest.csv").read_bytes()
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)

        self.assertEqual(len(audit_rows), 2)
        self.assertEqual(len(published_rows), 1)
        self.assertEqual(compatibility_bytes, canonical_bytes)
        self.assertEqual(published_rows[0]["documento"], "PT-FORTE")
        self.assertEqual(sum(row["publication_status"] == PUBLICATION_STATUS_GOLD for row in audit_rows), 1)
        strong_audit = next(row for row in audit_rows if row["documento"] == "PT-FORTE")
        self.assertEqual(strong_audit["field_source_parceiro"], "document_text")
        self.assertIn("UNIVERSIDADE FEDERAL DE TESTE", strong_audit["field_evidence_parceiro"])
        self.assertEqual(strong_audit["field_source_objeto"], "document_text")
        self.assertEqual(strong_audit["vigencia_textual_state"], "PRESENT")
        self.assertEqual(strong_audit["vigencia_period_state"], "RESOLVED")
        self.assertNotIn("field_source_parceiro", published_rows[0])
        self.assertEqual(next(row for row in audit_rows if row["documento"] == "PT-FRACO")["canonical_state"], "UNRESOLVED")
        self.assertGreater(
            int(published_rows[0]["canonical_score"]),
            int(next(row["canonical_score"] for row in audit_rows if row["documento"] == "PT-FRACO")),
        )

    def test_normalize_pt_period_classifica_60_meses_sem_data_base(self) -> None:
        period = normalize_pt_period("", "60 meses", {})
        self.assertEqual(period.period_class, PERIOD_CLASS_NARRATIVE_NO_BASE)
        self.assertEqual(period.rule_amount, "60")
        self.assertEqual(period.rule_unit, "meses")
        self.assertEqual(period.missing_base_date, "true")
        self.assertEqual(period.prazo_fim, "")

    def test_normalize_pt_period_calcula_cinco_anos_apos_assinatura(self) -> None:
        period = normalize_pt_period(
            "imediatamente apos a assinatura",
            "cinco anos apos a assinatura",
            {"signature_date": "2021-12-14"},
        )
        self.assertEqual(period.period_class, PERIOD_CLASS_RELATIVE_SIGNATURE)
        self.assertEqual(period.prazo_inicio, "2021-12-14")
        self.assertEqual(period.prazo_fim, "2026-12-13")
        self.assertEqual(period.rule_amount, "5")
        self.assertEqual(period.rule_anchor, "assinatura")

    def test_normalize_pt_period_classifica_imediatamente_apos_publicacao(self) -> None:
        period = normalize_pt_period("imediatamente apos a publicacao", "", {"publication_date": "2024-06-10"})
        self.assertEqual(period.period_class, PERIOD_CLASS_RELATIVE_PUBLICATION)
        self.assertEqual(period.prazo_inicio, "2024-06-10")
        self.assertEqual(period.rule_anchor, "publicacao")
        self.assertEqual(period.period_warning, "periodo_relativo_sem_regra_completa")

    def test_normalize_pt_period_classifica_relativo_aprovacao_sem_base(self) -> None:
        period = normalize_pt_period("apos aprovacao", "12 meses apos aprovacao", {})
        self.assertEqual(period.period_class, PERIOD_CLASS_RELATIVE_APPROVAL)
        self.assertEqual(period.rule_anchor, "aprovacao")
        self.assertEqual(period.rule_amount, "12")
        self.assertEqual(period.missing_base_date, "true")

    def test_normalize_pt_period_data_explicita(self) -> None:
        period = normalize_pt_period("01/06/2025", "30/06/2030", {})
        self.assertEqual(period.period_class, PERIOD_CLASS_EXPLICIT_DATE)
        self.assertEqual(period.prazo_inicio, "2025-06-01")
        self.assertEqual(period.prazo_fim, "2030-06-30")
        self.assertEqual(period.period_source, PERIOD_SOURCE_DIRECT)

    def test_normalize_pt_period_narrativo_impossivel_de_calcular(self) -> None:
        period = normalize_pt_period("", "ate a conclusao das atividades pactuadas", {})
        self.assertEqual(period.period_class, PERIOD_CLASS_NARRATIVE_NO_BASE)
        self.assertEqual(period.prazo_fim, "")
        self.assertEqual(period.period_warning, "periodo_narrativo_sem_data_base")

    def test_normalize_pt_period_texto_contaminado(self) -> None:
        period = normalize_pt_period("", "codigo verificador 123456 documento assinado eletronicamente", {})
        self.assertEqual(period.period_class, PERIOD_CLASS_CONTAMINATED_TEXT)
        self.assertEqual(period.period_warning, "periodo_bruto_contaminado_ou_narrativo")


if __name__ == "__main__":
    unittest.main()
