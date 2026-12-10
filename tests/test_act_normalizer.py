from __future__ import annotations

import csv
import json
import shutil
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from app.services.act_normalizer import (
    DOC_CLASS_ACT_FINAL,
    DOC_CLASS_EXTRATO,
    DOC_CLASS_MEMORANDO,
    DOC_CLASS_TERMO_ADESAO,
    DOC_CLASS_TERMO_ADITIVO,
    PUBLICATION_STATUS_GOLD,
    PUBLICATION_STATUS_SILVER,
    RESOLVED_TYPE_ACT,
    RESOLVED_TYPE_MEMORANDO,
    VALIDATION_STATUS_RELATED,
    VALIDATION_STATUS_VALID,
    build_act_v2_record,
    build_normalized_record,
    canonical_score_breakdown,
    classify_act_snapshot,
    classify_cooperation_snapshot,
    export_normalized_csv,
    resolve_act_vigencia,
)
from app.services.field_states import FieldResult, FieldState
from tests.fixture_loader import load_fixture


class ACTNormalizerTests(unittest.TestCase):
    process_id = "99999.000001/2099-00"
    act_title = "Acordo de Cooperação Técnica nº 1/2099"

    def _act_payload(self, *, preamble: str = "", cover: str = "", stamp: str = "") -> dict:
        return {
            "processo": self.process_id,
            "requested_type": "act",
            "snapshot": {
                "title": self.act_title,
                "text": (
                    f"{cover}\n{self.act_title}\n{stamp}\nProcesso nº {self.process_id}\n"
                    "Acordo de Cooperação Técnica que entre si celebram o CENSIPAM e a instituição parceira.\n"
                    f"{preamble}\n"
                    "CLÁUSULA PRIMEIRA - DO OBJETO\nExecutar atividades conjuntas.\n"
                    "CLÁUSULA SEGUNDA - DA VIGÊNCIA\nO presente acordo vigorará por 24 meses.\n"
                    "Documento assinado eletronicamente em 01/02/2099."
                ),
            },
            "collection": {"document_id": "synthetic-document"},
        }

    def test_contract_references_are_neutral_in_the_official_score(self) -> None:
        clean = self._act_payload()
        clean_score = build_normalized_record(clean, Path("clean.json"))["canonical_score"]
        for rule, description in (
            ("portaria", "Portaria própria designará os gestores do acordo."),
            ("plano_de_trabalho", "Plano de Trabalho anexo integra as obrigações deste acordo."),
            ("publicacao", "Os gestores atuarão a partir da publicação deste instrumento."),
            ("reuniao", "A reunião de acompanhamento ocorrerá no início da execução."),
            ("termo_aditivo", "A revisão das obrigações exige termo aditivo."),
            ("termo_de_adesao", "A participação de entidades convidadas exigirá termo de adesão."),
        ):
            with self.subTest(rule=rule):
                payload = self._act_payload(preamble=description)
                record = build_normalized_record(payload, Path("act.json"))
                breakdown = canonical_score_breakdown(payload, record)
                self.assertEqual(VALIDATION_STATUS_VALID, record["validation_status"])
                self.assertEqual(clean_score, record["canonical_score"])
                self.assertEqual(clean_score, breakdown["score"])
                self.assertIn(
                    (f"opening_reference_{rule}", 0),
                    [(entry["rule"], entry["points"]) for entry in breakdown["contributions"]],
                )

    def test_competing_document_headings_veto_even_with_complete_agreement_text(self) -> None:
        for cover, expected in (
            ("Portaria de designação dos gestores do ACT", "email_outro"),
            ("Plano de Trabalho do Acordo de Cooperação Técnica", "plano_trabalho"),
            ("Minuta de Acordo de Cooperação Técnica", "minuta"),
            ("Extrato do Acordo de Cooperação Técnica", "extrato"),
            ("Primeiro Termo Aditivo ao Acordo de Cooperação Técnica", "termo_aditivo"),
            ("Termo de Adesão ao Acordo de Cooperação Técnica", "termo_adesao"),
            ("Nota Técnica sobre o Acordo de Cooperação Técnica", "nota_tecnica"),
            ("Assunto: Encaminhamento de acordo", "documento_administrativo_relacionado"),
        ):
            with self.subTest(expected=expected):
                payload = self._act_payload(cover=cover)
                record = build_normalized_record(payload, Path("related.json"))
                self.assertEqual(expected, record["doc_class"])
                self.assertFalse(record["is_canonical_candidate"])
                self.assertEqual(PUBLICATION_STATUS_SILVER, record["publication_status"])
                self.assertEqual(-1000, record["canonical_score"])

    def test_draft_stamp_and_conflicting_tree_label_are_ineligible(self) -> None:
        stamped = self._act_payload(stamp="MINUTA")
        cases = [(stamped, "minuta")]
        for label, expected in (
            (f"{self.act_title} — Termo Aditivo", "termo_aditivo"),
            (f"{self.act_title} [MINUTA]", "minuta"),
            (f"{self.act_title} MINUTA", "minuta"),
            (f"Anexo: Minuta do {self.act_title}", "minuta"),
        ):
            payload = self._act_payload()
            payload["collection"]["chosen_documento"] = label
            cases.append((payload, expected))
        for payload, expected in cases:
            with self.subTest(expected=expected):
                record = build_normalized_record(payload, Path("conflict.json"))
                self.assertEqual(expected, record["doc_class"])
                self.assertFalse(record["is_canonical_candidate"])

    def test_contextual_review_preserves_the_acquisition_classification(self) -> None:
        payload = self._act_payload()
        # This mention falls in the shared acquisition classifier's short lead.
        payload["snapshot"]["text"] = payload["snapshot"]["text"].replace(
            "CLÁUSULA PRIMEIRA", "O Plano de Trabalho integra o instrumento.\nCLÁUSULA PRIMEIRA"
        )
        acquisition = classify_cooperation_snapshot(
            payload["snapshot"], "act", payload["collection"], processo=self.process_id,
        )
        normalized = build_normalized_record(payload, Path("act.json"))
        self.assertEqual("plano_trabalho", acquisition["doc_class"])
        self.assertEqual(DOC_CLASS_ACT_FINAL, normalized["doc_class"])
        self.assertTrue(normalized["is_canonical_candidate"])

    def test_ambiguous_opening_retains_the_existing_penalties(self) -> None:
        payload = self._act_payload()
        payload["snapshot"]["text"] = (
            f"Processo nº {self.process_id}\n"
            "O expediente menciona o acordo de cooperação técnica que entre si celebram as partes.\n"
            + "Texto auxiliar. " * 30
            + "O CENSIPAM poderá editar portaria e aprovar o plano de trabalho."
        )
        record = build_normalized_record(payload, Path("ambiguous.json"))
        rules = {entry["rule"]: entry["points"] for entry in canonical_score_breakdown(payload, record)["contributions"]}
        self.assertEqual(-180, rules["opening_penalty_portaria"])
        self.assertEqual(-180, rules["opening_penalty_plano_de_trabalho"])
        self.assertLess(record["canonical_score"], 0)

    def _gestao_record(self, labeled_text: str):
        payload = {
            "processo": "60090.000001/2026-00",
            "snapshot": {
                "title": "Acordo de Cooperacao Tecnica 1/2026",
                "text": (
                    "ACORDO DE COOPERACAO TECNICA No 1/2026 QUE ENTRE SI CELEBRAM O CENSIPAM E O PARCEIRO.\n"
                    "CLAUSULA PRIMEIRA - DO OBJETO: cooperacao institucional.\n"
                    f"{labeled_text}"
                ),
            },
            "collection": {"document_id": "doc-1", "candidate_id": "candidate-1"},
        }
        record = build_normalized_record(payload, Path("act-gestao.json"))
        fields = {
            item.field_name: item
            for item in (
                FieldResult.from_dict(field)
                for field in build_act_v2_record(record, payload, source_path="act-gestao.json")["fields"]
            )
        }
        return record, fields

    def test_gestao_single_candidates_are_resolved_without_labels(self) -> None:
        record, fields = self._gestao_record(
            "Gestor: Joao da Silva\nUnidade responsavel: COGEST"
        )

        self.assertEqual("Joao da Silva", record["gestor_titular"])
        self.assertEqual("COGEST", record["unidade_responsavel"])
        self.assertIs(FieldState.PRESENT, fields["gestor_titular"].state)
        self.assertIs(FieldState.PRESENT, fields["unidade_responsavel"].state)
        self.assertEqual("Joao da Silva", fields["gestor_titular"].evidences[0].raw_evidence)

    def test_gestao_multiple_candidates_are_conflicts_not_concatenated_values(self) -> None:
        record, fields = self._gestao_record(
            "Gestores: Joao da Silva; Maria Souza\nUnidade responsavel: COGEST / Diretoria X"
        )

        self.assertEqual("", record["gestor_titular"])
        self.assertEqual("", record["unidade_responsavel"])
        self.assertIs(FieldState.CONFLICT, fields["gestor_titular"].state)
        self.assertIs(FieldState.CONFLICT, fields["unidade_responsavel"].state)
        self.assertEqual(
            "act.gestor_titular.explicit_label.multiple_candidates",
            record["normalization_contract"]["fields"]["gestor_titular"]["rule_id"],
        )
        self.assertEqual(
            {"Joao da Silva", "Maria Souza"},
            set(record["normalization_contract"]["fields"]["gestor_titular"]["candidates"]),
        )
        self.assertEqual(2, len(fields["gestor_titular"].evidences))
        self.assertEqual(2, len(fields["unidade_responsavel"].evidences))

    def test_gestao_adjacent_labels_do_not_cross_contaminate_fields(self) -> None:
        record, fields = self._gestao_record(
            "Gestor responsavel: Joao da Silva Unidade: COGEST"
        )

        self.assertEqual("Joao da Silva", record["gestor_titular"])
        self.assertEqual("COGEST", record["unidade_responsavel"])
        self.assertNotIn("Unidade", record["gestor_titular"])
        self.assertIs(FieldState.PRESENT, fields["unidade_responsavel"].state)
        self.assertEqual(DOC_CLASS_ACT_FINAL, record["doc_class"])
        self.assertIn("cooperacao institucional", record["objeto"])

    def test_gestao_without_candidates_is_explicitly_absent(self) -> None:
        record, fields = self._gestao_record("Sem designacao de gestao neste instrumento.")

        self.assertEqual("", record["gestor_titular"])
        self.assertEqual("", record["unidade_responsavel"])
        self.assertIs(FieldState.ABSENT, fields["gestor_titular"].state)
        self.assertIs(FieldState.ABSENT, fields["unidade_responsavel"].state)
        self.assertEqual((), fields["gestor_titular"].evidences)

    def test_closing_report_with_copied_contract_language_is_not_act_final(self) -> None:
        fixture = load_fixture("act_related.json")
        result = classify_cooperation_snapshot(
            fixture["payload"]["snapshot"],
            requested_type="act",
            collection_context={},
        )

        self.assertNotEqual(DOC_CLASS_ACT_FINAL, result["doc_class"])
        self.assertEqual("act.report", result["resolved_function"])
        self.assertFalse(result["is_canonical_candidate"])

    def test_act_function_taxonomy_keeps_only_instrument_eligible(self) -> None:
        cases = [
            (
                "instrument",
                {"title": "Acordo de Cooperacao Tecnica", "text": "PROCESSO No 60090.000001/2026-00. ACORDO DE COOPERACAO TECNICA que entre si celebram o CENSIPAM e o PARCEIRO. CLAUSULA PRIMEIRA - DO OBJETO."},
                "act.instrument",
                True,
            ),
            ("work_plan", {"title": "Plano de Trabalho do ACT", "text": "PLANO DE TRABALHO relacionado ao Acordo de Cooperacao Tecnica."}, "act.work_plan", False),
            ("extract", {"title": "Extrato do ACT", "text": "EXTRATO DO ACORDO DE COOPERACAO TECNICA No 2/2026."}, "act.extract", False),
            ("publication", {"title": "Publicacao do ACT", "text": "PUBLICACAO DO ACORDO DE COOPERACAO TECNICA No 2/2026."}, "act.extract", False),
            ("amendment", {"title": "Termo Aditivo", "text": "PRIMEIRO TERMO ADITIVO AO ACORDO DE COOPERACAO TECNICA No 2/2026."}, "act.amendment", False),
            ("ambiguous", {"title": "Documento sobre ACT", "text": "Documento que menciona o ACT 2/2026."}, None, False),
        ]

        for name, snapshot, expected_function, eligible in cases:
            with self.subTest(name=name):
                result = classify_cooperation_snapshot(
                    snapshot, "act", {}, processo="60090.000001/2026-00"
                )
                self.assertEqual(expected_function, result["resolved_function"])
                self.assertEqual(eligible, result["is_canonical_candidate"])
                self.assertEqual(eligible, result["doc_class"] == DOC_CLASS_ACT_FINAL)

    def test_act_v2_sidecar_reuses_common_semantic_function_contract(self) -> None:
        payload = {
            "processo": "test-only:act-report",
            "snapshot": {
                "title": "Relatorio de encerramento do ACT",
                "text": "RELATORIO DE ENCERRAMENTO DO ACORDO DE COOPERACAO TECNICA.",
            },
            "collection": {},
        }
        record = build_normalized_record(payload, Path("act-report.json"))
        v2 = build_act_v2_record(record, payload)

        self.assertEqual("RELATED", v2["semantic_state"]["classification"])
        self.assertEqual("RELATED", v2["semantic_state"]["function"])
        self.assertEqual("act.report", v2["semantic_state"]["resolved_function"])

    def test_resolve_act_vigencia_uses_signature_base_date(self) -> None:
        result = resolve_act_vigencia(
            "O prazo de vigencia sera de 5 anos a partir da data da ultima assinatura.",
            data_assinatura="2024-02-10",
            data_publicacao="2024-03-01",
            outras_datas=[],
        )
        self.assertEqual(result["vigencia_inicio"], "2024-02-10")
        self.assertEqual(result["vigencia_fim"], "2029-02-09")
        self.assertEqual(result["anchor"], "assinatura")
        self.assertEqual(result["warning"], "")

    def test_resolve_act_vigencia_uses_publication_base_date(self) -> None:
        result = resolve_act_vigencia(
            "A vigencia sera de 24 meses a partir da publicacao no Diario Oficial da Uniao.",
            data_assinatura="2024-02-10",
            data_publicacao="2024-03-05",
            outras_datas=[],
        )
        self.assertEqual(result["vigencia_inicio"], "2024-03-05")
        self.assertEqual(result["vigencia_fim"], "2026-03-04")
        self.assertEqual(result["anchor"], "publicacao")
        self.assertEqual(result["warning"], "")

    def test_resolve_act_vigencia_warns_when_base_date_is_missing(self) -> None:
        result = resolve_act_vigencia(
            "A vigencia sera de 12 meses a partir da publicacao no Diario Oficial da Uniao.",
            data_assinatura="",
            data_publicacao="",
            outras_datas=["2024-01-01"],
        )
        self.assertEqual(result["vigencia_inicio"], "")
        self.assertEqual(result["vigencia_fim"], "")
        self.assertEqual(result["warning"], "vigencia_dependente_publicacao_sem_data")

    def test_resolve_act_vigencia_uses_explicit_period_without_inventing_base_date(self) -> None:
        result = resolve_act_vigencia(
            "A vigencia sera de 01/02/2024 a 31/01/2025.",
            data_assinatura="",
            data_publicacao="",
            outras_datas=[],
        )
        self.assertEqual(result["vigencia_inicio"], "2024-02-01")
        self.assertEqual(result["vigencia_fim"], "2025-01-31")
        self.assertEqual(result["anchor"], "data_explicita")

    def test_build_normalized_record_accepts_requested_number_formats(self) -> None:
        cases = {
            "ACT nº 01/2024": "01/2024",
            "Acordo de Cooperação Técnica nº 01/2024": "01/2024",
            "Acordo de Cooperação Técnica 1/2021": "1/2021",
            "ACORDO DE COOPERAÇÃO TÉCNICA Nº 77/2026": "77/2026",
        }
        for title, expected in cases.items():
            with self.subTest(title=title):
                payload = {
                    "processo": "60090.000111/2024-10",
                    "snapshot": {
                        "title": title,
                        "extraction_mode": "html_dom",
                        "text": f"""
                            {title}
                            ACORDO DE COOPERAÇÃO TÉCNICA QUE ENTRE SI CELEBRAM O CENSIPAM E A UNIVERSIDADE FEDERAL DE TESTE.
                            CLÁUSULA PRIMEIRA - DO OBJETO
                            O objeto do presente Acordo de Cooperação Técnica é a cooperação institucional.
                        """,
                    },
                    "collection": {"chosen_documento": title},
                }
                record = build_normalized_record(payload, Path("act.json"))
                self.assertEqual(record["numero_acordo"], expected)

    def test_numero_acordo_uses_contextual_header_before_selected_title(self) -> None:
        payload = {
            "processo": "60093.000125/2020-21",
            "snapshot": {
                "title": "SEI/MD - Acordo de Cooperacao Tecnica",
                "text": """
                    Acordo de Cooperação Técnica / Centro Gestor e Operacional do Sistema de Proteção da Amazônia - Censipam nº 09/2020
                    PROCESSO Nº 60093.000125/2020-21
                    ACORDO DE COOPERAÇÃO TÉCNICA QUE ENTRE SI CELEBRAM O CENSIPAM E A SEDAM.
                    CLÁUSULA PRIMEIRA - DO OBJETO
                    O objeto do presente Acordo de Cooperação Técnica é a cooperação institucional.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperação Técnica 9/2020 (2966550)"},
        }
        record = build_normalized_record(payload, Path("act.json"))
        self.assertEqual(record["numero_acordo"], "09/2020")
        self.assertEqual(record["numero_acordo_source_type"], "document_text")
        self.assertEqual(record["field_source_numero_acordo"], "act.numero.header.contextual")
        self.assertNotIn("numero_acordo_conflict", record["validation_warning"])
        self.assertGreaterEqual(len(record["numero_acordo_evidences"]), 2)

    def test_act_number_excludes_other_acts_and_preserves_same_source_conflicts(self) -> None:
        def normalize(heading: str) -> dict:
            payload = {"processo": "00000.000001/2020-00", "snapshot": {
                "title": "Acordo de Cooperação Técnica",
                "text": heading + "\nProcesso nº 00000.000001/2020-00\n"
                "ACORDO DE COOPERAÇÃO TÉCNICA QUE ENTRE SI CELEBRAM O CENSIPAM E O INSTITUTO BETA.\n"
                "CLÁUSULA PRIMEIRA - DO OBJETO\nACT nº 008/2023\nPortaria nº 77/2022\nEntrega pactuada entre as instituições.",
            }}
            return build_normalized_record(payload, Path("act.json"))

        self.assertEqual(normalize("ACT nº 005/2024")["numero_acordo"], "005/2024")
        self.assertEqual(normalize("ACT (Processo nº 00000.000001/2020-00)")["numero_acordo"], "")
        self.assertEqual(normalize("Ofício menciona o ACT nº 006/2022")["numero_acordo"], "")
        record = normalize("ACT nº 005/2024\nAcordo de Cooperação Técnica nº 006/2024")
        self.assertEqual(record["numero_acordo"], "")
        field = record["normalization_contract"]["fields"]["numero_acordo"]
        self.assertEqual(field["field_state"], "CONFLICT")
        self.assertEqual({item["value"] for item in field["evidences"]}, {"005/2024", "006/2024"})

    def test_act_keeps_the_counterparty_and_intermediary_acronyms_attached_to_their_names(self) -> None:
        payload = {"snapshot": {"text": (
            "Acordo de Cooperação Técnica nº 001/2024\n\n"
            "Acordo de Cooperação Técnica que entre si celebram o Instituto Beta, por intermédio do Centro Gama, e o CENSIPAM.\n\n"
            "O Instituto Beta (IB), por intermédio do Centro Gama (CG), com sede na capital.\n\n"
            "O CENSIPAM, por intermédio da Diretoria Delta (DD), com sede na capital.\n\n"
            "CLÁUSULA PRIMEIRA - DO OBJETO\nEntrega pactuada entre as instituições."
        )}}
        record = build_normalized_record(payload, Path("act.json"))
        self.assertEqual((record["orgao_convenente_nome"], record["orgao_convenente_sigla"]), ("Instituto Beta", "IB"))
        self.assertEqual(record["orgao_intermediario"], "Centro Gama - CG")

    def test_numero_acordo_falls_back_to_selected_document_title(self) -> None:
        payload = {
            "processo": "60093.000183/2021-36",
            "snapshot": {
                "title": "SEI/MD - Acordo de Cooperação Técnica",
                "text": """
                    Acordo de Cooperação Técnica Censipam e CPRM/2023
                    PROCESSO Nº 60093.000183/2021-36
                    ACORDO DE COOPERAÇÃO TÉCNICA QUE ENTRE SI CELEBRAM O CENSIPAM E A CPRM.
                    CLÁUSULA PRIMEIRA - DO OBJETO
                    O objeto do presente Acordo de Cooperação Técnica é a cooperação institucional.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperação Técnica 1/2023 (6150021)"},
        }
        record = build_normalized_record(payload, Path("act.json"))
        self.assertEqual(record["numero_acordo"], "1/2023")
        self.assertEqual(record["numero_acordo_source_type"], "document_title")
        self.assertEqual(record["numero_acordo_confidence"], "medium")

    def test_numero_acordo_preserves_higher_priority_value_and_warns_on_conflict(self) -> None:
        payload = {
            "processo": "60090.000111/2024-10",
            "snapshot": {
                "title": "SEI - Acordo de Cooperação Técnica 8/2024",
                "text": """
                    ACORDO DE COOPERAÇÃO TÉCNICA Nº 7/2024 QUE ENTRE SI CELEBRAM O CENSIPAM E A UNIVERSIDADE.
                    CLÁUSULA PRIMEIRA - DO OBJETO
                    O objeto do presente Acordo de Cooperação Técnica é a cooperação institucional.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperação Técnica 8/2024"},
        }
        record = build_normalized_record(payload, Path("act.json"))
        self.assertEqual(record["numero_acordo"], "7/2024")
        self.assertIn("numero_acordo_conflict", record["validation_warning"])
        self.assertIn("document_title=8/2024", record["numero_acordo_warning"])

    def test_numero_acordo_does_not_use_unmarked_numbers_or_noncanonical_title(self) -> None:
        canonical_payload = {
            "processo": "60090.000111/2024-10",
            "snapshot": {
                "title": "SEI - Acordo de Cooperação Técnica",
                "text": """
                    ACORDO DE COOPERAÇÃO TÉCNICA QUE ENTRE SI CELEBRAM O CENSIPAM E A CPRM/2023.
                    PROCESSO Nº 60090.000111/2024-10. PORTARIA Nº 77/2024. CONTRATO Nº 8/2024.
                    Referência externa: ACT sem número formal, 109/2022.
                    CLÁUSULA PRIMEIRA - DO OBJETO
                    O objeto do presente Acordo de Cooperação Técnica é a cooperação institucional.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperação Técnica"},
        }
        record = build_normalized_record(canonical_payload, Path("act.json"))
        self.assertEqual(record["numero_acordo"], "")

        minuta_payload = {
            **canonical_payload,
            "snapshot": {
                "title": "Minuta de Acordo de Cooperação Técnica",
                "text": "Minuta de ACT nº 109/2022 para análise do CENSIPAM.",
            },
            "collection": {"chosen_documento": "Acordo de Cooperação Técnica 109/2022"},
        }
        minuta = build_normalized_record(minuta_payload, Path("minuta.json"))
        self.assertNotEqual(minuta["doc_class"], DOC_CLASS_ACT_FINAL)
        self.assertEqual(minuta["numero_acordo"], "")

    def test_classify_act_snapshot_identifies_known_classes(self) -> None:
        cases = [
            (
                {
                    "title": "SEI - Acordo de Cooperacao Tecnica",
                    "text": "Acordo de Cooperacao Tecnica no 1/2021 que entre si celebram a Uniao e a EMBRAPA.",
                },
                DOC_CLASS_ACT_FINAL,
            ),
            (
                {
                    "title": "SEI - Memorando de Entendimentos",
                    "text": "Memorando de Entendimentos no 1 que entre si celebram a Uniao e o Estado de Roraima.",
                },
                DOC_CLASS_MEMORANDO,
            ),
            (
                {
                    "title": "SEI",
                    "text": "TERMO DE ADESAO AO ACORDO DE COOPERACAO TECNICA No 109/2022.",
                },
                DOC_CLASS_TERMO_ADESAO,
            ),
            (
                {
                    "title": "SEI",
                    "text": "PRIMEIRO TERMO ADITIVO AO ACORDO DE COOPERACAO TECNICA No 2/2023.",
                },
                DOC_CLASS_TERMO_ADITIVO,
            ),
            (
                {
                    "title": "SEI",
                    "text": "EXTRATO ACORDO DE COOPERACAO TECNICA no 2/2023 firmado entre Censipam e PRF.",
                },
                DOC_CLASS_EXTRATO,
            ),
        ]

        for snapshot, expected in cases:
            with self.subTest(expected=expected):
                result = classify_act_snapshot(snapshot, {})
                self.assertEqual(result["doc_class"], expected)
                if expected == DOC_CLASS_ACT_FINAL:
                    self.assertEqual(result["resolved_document_type"], RESOLVED_TYPE_ACT)
                if expected == DOC_CLASS_MEMORANDO:
                    self.assertEqual(result["resolved_document_type"], RESOLVED_TYPE_MEMORANDO)

    def test_classify_cooperation_snapshot_respects_requested_family(self) -> None:
        snapshot = {
            "title": "SEI - Memorando de Entendimentos",
            "text": "Memorando de Entendimentos no 1 que entre si celebram a Uniao e o Estado de Roraima.",
        }

        result = classify_cooperation_snapshot(snapshot, requested_type="memorando", collection_context={})
        self.assertEqual(result["doc_class"], DOC_CLASS_MEMORANDO)
        self.assertTrue(result["is_canonical_candidate"])
        self.assertEqual(result["validation_status"], VALIDATION_STATUS_VALID)
        self.assertEqual(result["publication_status"], PUBLICATION_STATUS_GOLD)

    def test_classify_administrative_header_before_email_shape(self) -> None:
        result = classify_cooperation_snapshot(
            {
                "title": "SEI - Memorando",
                "text": "De: CENSIPAM\nPara: Diretoria\nAssunto: Encaminhamento\nMemorando que encaminha processo.",
            },
            requested_type="memorando",
            collection_context={},
        )
        self.assertEqual(result["doc_class"], DOC_CLASS_MEMORANDO)
        self.assertEqual(result["resolved_document_type"], RESOLVED_TYPE_MEMORANDO)
        self.assertEqual(result["publication_status"], PUBLICATION_STATUS_GOLD)

    def test_classify_cooperation_snapshot_accepts_related_administrative_documents(self) -> None:
        cases = [
            ("Oficio 12/2026", "Oficio que solicita manifestacao tecnica.", "oficio"),
            ("Despacho", "Despacho de encaminhamento para aprovacao superior.", "despacho"),
            ("Informacao Tecnica", "Informacao tecnica sobre a parceria.", "informacao_tecnica"),
            ("Nota Tecnica", "Nota tecnica para subsidiar a decisao.", "nota_tecnica"),
            ("Encaminhamento", "Encaminhamos o processo para ciencia.", "documento_administrativo_relacionado"),
        ]

        for title, text, expected_type in cases:
            with self.subTest(expected_type=expected_type):
                result = classify_cooperation_snapshot(
                    {"title": title, "text": text},
                    requested_type="memorando",
                    collection_context={},
                )
                self.assertEqual(result["resolved_document_type"], expected_type)
                self.assertTrue(result["is_canonical_candidate"])
                self.assertEqual(result["publication_status"], PUBLICATION_STATUS_GOLD)

    def test_classify_act_snapshot_rejeita_documentos_relacionados_no_cabecalho(self) -> None:
        cases = [
            (
                {
                    "title": "SEI - Portaria",
                    "text": "PORTARIA DE DESIGNACAO DE GESTORES DO ACORDO DE COOPERACAO TECNICA No 4/2020.",
                },
                "cabecalho_portaria",
            ),
            (
                {
                    "title": "SEI - Anexo Reuniao",
                    "text": "REUNIAO DE ACOMPANHAMENTO DO ACORDO DE COOPERACAO TECNICA No 1/2021.",
                },
                "cabecalho_reuniao",
            ),
            (
                {
                    "title": "SEI - Plano de Trabalho",
                    "text": "PLANO DE TRABALHO - PT No 1/2023 referente ao Acordo de Cooperacao Tecnica.",
                },
                "cabecalho_plano_trabalho",
            ),
        ]

        for snapshot, expected_reason in cases:
            with self.subTest(expected_reason=expected_reason):
                result = classify_act_snapshot(snapshot, {})
                self.assertNotEqual(result["doc_class"], DOC_CLASS_ACT_FINAL)
                self.assertEqual(result["classification_reason"], expected_reason)

    def test_build_normalized_record_extracts_contract_fields_from_act_final(self) -> None:
        payload = {
            "processo": "60090.000269/2020-16",
            "snapshot": {
                "title": "SEI - 4433322 - Acordo de Cooperacao Tecnica",
                "extraction_mode": "html_dom",
                "text": """
                    Acordo de Cooperacao Tecnica No 1/2021
                    PROCESSO No 60090.000269/2020-16
                    ACORDO DE COOPERACAO TECNICA No 1/2021 QUE ENTRE SI CELEBRAM, A UNIAO,
                    REPRESENTADA PELO MINISTERIO DA DEFESA, POR INTERMEDIO DO CENTRO GESTOR E
                    OPERACIONAL DO SISTEMA DE PROTECAO DA AMAZONIA - CENSIPAM E A EMPRESA
                    BRASILEIRA DE PESQUISA AGROPECUARIA - EMBRAPA, PARA OS FINS QUE ESPECIFICA.

                    CLAUSULA PRIMEIRA - DO OBJETO
                    O objeto do presente Acordo de Cooperacao Tecnica e a integracao de esforcos,
                    em regime de colaboracao, para ampliacao do uso da Inteligencia Territorial Estrategica.

                    CLAUSULA NONA - DO PRAZO E VIGENCIA
                    O prazo de vigencia deste Acordo de Cooperacao e de 5 (cinco) anos a partir da data da ultima assinatura.

                    CLAUSULA DECIMA QUINTA - DA AFERICAO DE RESULTADOS
                    Os Participes deverao aferir os beneficios e alcance do interesse publico obtidos
                    em decorrencia do ajuste, mediante a elaboracao de relatorio conjunto de execucao de atividades relativas a parceria,
                    no prazo de ate 30 (trinta) dias apos o encerramento.

                    Documento assinado eletronicamente por Sergio Nathan Marinho Goldstein, em 14/12/2021.
                    Documento assinado eletronicamente por Evaristo Eduardo de Miranda, em 20/12/2021.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica 1/2021 (4433322)"},
        }

        record = build_normalized_record(payload, Path("acordo_cooperacao_tecnica_60090.000269_2020-16.json"))
        self.assertEqual(record["doc_class"], DOC_CLASS_ACT_FINAL)
        self.assertEqual(record["numero_acordo"], "1/2021")
        self.assertEqual(record["processo"], "60090.000269/2020-16")
        self.assertEqual(record["data_assinatura"], "2021-12-20")
        self.assertEqual(record["datas_assinatura"], "2021-12-14 | 2021-12-20")
        self.assertEqual(record["data_publicacao"], "")
        self.assertIn("5 (cinco) anos", record["vigencia_raw"])
        self.assertEqual(record["vigencia_inicio"], "2021-12-20")
        self.assertEqual(record["vigencia_fim"], "2026-12-19")
        self.assertEqual(record["data_inicio_vigencia"], "2021-12-20")
        self.assertEqual(record["data_fim_vigencia"], "2026-12-19")
        self.assertIn("EMBRAPA", record["orgao_convenente"])
        self.assertIn("integracao de esforcos", record["objeto"].lower())
        self.assertEqual(record["gestor_titular"], "")
        self.assertEqual(record["gestor_substituto"], "")
        self.assertEqual(record["unidade_responsavel"], "")
        self.assertEqual(record["classificacao"], DOC_CLASS_ACT_FINAL)
        self.assertFalse(record["relatorio_encerramento"])
        field = record["normalization_contract"]["fields"]["relatorio_encerramento"]
        self.assertEqual("EXPECTED_ELSEWHERE", field["field_state"])
        self.assertEqual("act.relatorio_encerramento.future_obligation", field["rule_id"])
        self.assertEqual(record["field_source_numero_acordo"], "act.numero.header.adjacent")
        self.assertEqual(record["field_source_objeto"], "clausula_objeto")
        self.assertEqual(record["field_source_vigencia"], "clausula_vigencia_ultima_assinatura")
        self.assertEqual(record["validation_warning"], "")

    def test_build_normalized_record_handles_mojibake_and_external_process_reference(self) -> None:
        title_mojibake = b"SEI - Acordo de Coopera\xc3\xa7\xc3\xa3o T\xc3\xa9cnica".decode("latin1")
        body_mojibake = (
            b"Acordo de Coopera\xc3\xa7\xc3\xa3o T\xc3\xa9cnica (PROCESSO INPE N\xc2\xba - 01340.009269/2023-68)\n"
            b"ACORDO DE COOPERA\xc3\x87\xc3\x83O T\xc3\x89CNICA QUE ENTRE SI CELEBRAM A UNI\xc3\x83O, POR INTERM\xc3\x89DIO DO\n"
            b"INSTITUTO NACIONAL DE PESQUISAS ESPACIAIS - INPE E O MINIST\xc3\x89RIO DA DEFESA POR INTERM\xc3\x89DIO\n"
            b"DO CENTRO GESTOR E OPERACIONAL DO SISTEMA DE PROTE\xc3\x87\xc3\x83O DA AMAZ\xc3\x94NIA - CENSIPAM,\n"
            b"PARA OS FINS QUE ESPECIFICA.\n\n"
            b"RESOLVEM celebrar o presente Acordo de Coopera\xc3\xa7\xc3\xa3o T\xc3\xa9cnica tendo em vista o que consta\n"
            b"do Processo n. 01340.003873/2025-42.\n"
        ).decode("latin1")
        payload = {
            "processo": "60090.000702/2025-10",
            "snapshot": {
                "title": title_mojibake,
                "extraction_mode": "html_dom",
                "text": f"""
                    Instituto Nacional de Pesquisas Espaciais
                    {body_mojibake}

                    1. CLÁUSULA PRIMEIRA – DO OBJETO
                    O objeto do presente Acordo de Cooperação Técnica é a execução de atividades conjuntas
                    de CT&I relativamente ao projeto Rede INPE-CENSIPAM.

                    9. CLÁUSULA NONA – DO PRAZO E VIGÊNCIA
                    O prazo de vigência deste Acordo de Cooperação Técnica é de 5 anos a partir da data da última assinatura.

                    Documento assinado eletronicamente por Antonio Miguel Vieira Monteiro, em 10/11/2025.
                    Documento assinado eletronicamente por Richard Fernandez Nunes, em 05/01/2026.
                """,
            },
            "collection": {"chosen_documento": b"Acordo de Coopera\xc3\xa7\xc3\xa3o T\xc3\xa9cnica INPE-CENSIPAM".decode("latin1")},
        }

        record = build_normalized_record(payload, Path("acordo_cooperacao_tecnica_60090.000702_2025-10.json"))
        self.assertEqual(record["validation_status"], VALIDATION_STATUS_RELATED)
        self.assertEqual(record["publication_status"], PUBLICATION_STATUS_SILVER)
        self.assertEqual(record["affinity_status"], "probable_external_document")
        self.assertEqual(record["data_inicio_vigencia"], "2026-01-05")
        self.assertEqual(record["data_fim_vigencia"], "2031-01-04")
        self.assertIn("instituto nacional de pesquisas espaciais", record["orgao_convenente"].lower())
        self.assertIn("rede inpe-censipam", record["objeto"].lower())
        self.assertIn("processo_referencia_externa_documento=01340.009269/2023-68", record["validation_warning"])

    def test_build_normalized_record_extracts_orgao_when_censipam_is_second_party(self) -> None:
        payload = {
            "processo": "60090.001292/2025-24",
            "snapshot": {
                "title": "SEI - Acordo de Cooperacao Tecnica",
                "extraction_mode": "html_dom",
                "text": """
                    ACORDO DE COOPERAÇÃO TÉCNICA Nº 1-2025/MB/DIGER
                    ACORDO DE COOPERAÇÃO TÉCNICA QUE ENTRE SI CELEBRAM A MARINHA DO BRASIL,
                    POR INTERMÉDIO DO ESTADO-MAIOR DA ARMADA, E O CENTRO GESTOR E OPERACIONAL
                    DO SISTEMA DE PROTEÇÃO DA AMAZÔNIA PARA OS FINS QUE ESPECIFICA.

                    A Marinha do Brasil (MB), com sede em Brasília, DF, inscrita no CNPJ/MF sob o nº 00.394.502/0074-08.
                    O Centro Gestor e Operacional do Sistema de Proteção da Amazônia (CENSIPAM),
                    com sede em Brasília, DF, inscrito no CNPJ/MF sob o nº 07.129.796/0001-26.

                    CLÁUSULA PRIMEIRA – DO OBJETO
                    O objeto do presente Acordo de Cooperação Técnica é a execução colaborativa de atividades
                    voltadas à geração de conhecimento operacional.

                    CLÁUSULA NONA – DO PRAZO E VIGÊNCIA
                    O prazo de vigência deste Acordo de Cooperação Técnica será de 5 anos a partir da assinatura.

                    Brasília, DF, em 5 de novembro de 2025.
                """,
            },
            "collection": {"chosen_documento": "ACT MB DIGER"},
        }

        record = build_normalized_record(payload, Path("acordo_cooperacao_tecnica_60090.001292_2025-24.json"))
        self.assertEqual(record["numero_acordo"], "1-2025/mb/diger")
        self.assertEqual(record["data_assinatura"], "")
        self.assertEqual(record["data_inicio_vigencia"], "")
        self.assertEqual(record["data_fim_vigencia"], "")
        self.assertIn("marinha do brasil", record["orgao_convenente"].lower())
        self.assertIn("vigencia_dependente_assinatura_sem_data", record["validation_warning"])

    def test_build_normalized_record_extracts_objeto_outside_first_clause(self) -> None:
        payload = {
            "processo": "60090.001333/2026-44",
            "snapshot": {
                "title": "SEI - Acordo de Cooperacao Tecnica",
                "extraction_mode": "html_dom",
                "text": """
                    ACORDO DE COOPERACAO TECNICA Nº 7/2026 QUE ENTRE SI CELEBRAM A UNIÃO,
                    POR INTERMÉDIO DO CENSIPAM E A UNIVERSIDADE FEDERAL DE TESTE.

                    CLÁUSULA PRIMEIRA – DAS DISPOSIÇÕES INICIAIS
                    As partes definem as premissas institucionais.

                    CLÁUSULA SEGUNDA – DO OBJETO
                    O objeto do presente Acordo de Cooperação Técnica é a implantação conjunta
                    de laboratório de monitoramento remoto.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica 7/2026"},
        }

        record = build_normalized_record(payload, Path("acordo_cooperacao_tecnica_60090.001333_2026-44.json"))
        self.assertIn("monitoramento remoto", record["objeto"].lower())
        self.assertEqual(record["field_source_objeto"], "clausula_objeto")

    def test_build_normalized_record_relegates_materially_divergent_act_to_silver(self) -> None:
        payload = {
            "processo": "60090.000615/2022-10",
            "snapshot": {
                "title": "SEI - Acordo de Cooperacao Tecnica",
                "extraction_mode": "html_dom",
                "text": """
                    MINISTÉRIO DA ECONOMIA
                    ACORDO DE COOPERAÇÃO TÉCNICA Nº 109/2022
                    TERMO DE COOPERAÇÃO TÉCNICA QUE, ENTRE SI, CELEBRAM A UNIÃO,
                    POR INTERMÉDIO DA CENTRAL DE COMPRAS E O BANCO DO BRASIL S.A.
                    Processo nº 14022.172688/2022-07.

                    CLÁUSULA PRIMEIRA – DO OBJETO
                    O objeto do presente acordo é a operacionalização de conta-depósito vinculada.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica 109/2022"},
        }

        record = build_normalized_record(payload, Path("acordo_cooperacao_tecnica_60090.000615_2022-10.json"))
        self.assertEqual(record["validation_status"], VALIDATION_STATUS_RELATED)
        self.assertEqual(record["publication_status"], PUBLICATION_STATUS_SILVER)
        self.assertEqual(record["classification_reason"], "act_sem_marcador_interno")
        self.assertIn("processo_divergente_documento=14022.172688/2022-07", record["validation_warning"])

    def test_build_normalized_record_leaves_missing_fields_blank_when_only_publication_rule_exists(self) -> None:
        payload = {
            "processo": "60090.000445/2023-54",
            "snapshot": {
                "title": "SEI - 6467241 - Acordo de Cooperacao Tecnica",
                "extraction_mode": "html_dom",
                "text": """
                    Acordo de Cooperacao Tecnica no 3/2023
                    PROCESSO No 60090.000445/2023-54
                    Acordo de Cooperacao Tecnica que entre si celebram, a Uniao, representada pelo Ministerio da Defesa,
                    por intermedio do Centro Gestor e Operacional do Sistema de Protecao da Amazonia - Censipam
                    e a VISIONA TECNOLOGIA ESPACIAL S/A para os fins que especifica.

                    CLAUSULA PRIMEIRA - DO OBJETO
                    O objeto do presente Acordo de Cooperacao Tecnica e a execucao da cooperacao tecnica e operacional entre as participes.

                    CLAUSULA SETIMA - DO PRAZO E VIGENCIA
                    O prazo de vigencia deste Acordo de Cooperacao Tecnica sera de 03 anos a partir da publicacao no Diario Oficial da Uniao.

                    Documento assinado eletronicamente por Fulano, em 10/01/2024.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica 3 (6467241)"},
        }

        record = build_normalized_record(payload, Path("acordo_cooperacao_tecnica_60090.000445_2023-54.json"))
        self.assertEqual(record["doc_class"], DOC_CLASS_ACT_FINAL)
        self.assertEqual(record["data_inicio_vigencia"], "")
        self.assertEqual(record["data_fim_vigencia"], "")
        self.assertEqual(record["gestor_titular"], "")
        self.assertEqual(record["gestor_substituto"], "")
        self.assertEqual(record["unidade_responsavel"], "")
        self.assertFalse(record["relatorio_encerramento"])
        self.assertIn("vigencia_dependente_publicacao_sem_data", record["validation_warning"])
        self.assertEqual(record["vigencia_rule_amount"], "03")
        self.assertEqual(record["vigencia_rule_unit"], "anos")
        self.assertEqual(record["vigencia_rule_anchor"], "publicacao")

    def test_build_normalized_record_discards_nomination_publication_from_preamble(self) -> None:
        payload = {
            "processo": "60090.000445/2023-54",
            "snapshot": {
                "title": "SEI - 6467241 - Acordo de Cooperacao Tecnica",
                "extraction_mode": "html_dom",
                "text": """
                    Acordo de Cooperacao Tecnica no 3/2023
                    PROCESSO No 60090.000445/2023-54
                    ACORDO DE COOPERACAO TECNICA QUE ENTRE SI CELEBRAM A UNIAO, POR INTERMEDIO DO
                    CENTRO GESTOR E OPERACIONAL DO SISTEMA DE PROTECAO DA AMAZONIA - CENSIPAM,
                    E A VISIONA TECNOLOGIA ESPACIAL S/A, PARA OS FINS QUE ESPECIFICA.
                    As partes resolvem celebrar o presente instrumento para regular a cooperacao institucional,
                    o intercambio tecnico e as demais condicoes operacionais estabelecidas neste documento.
                    A Uniao, representada pelo CENSIPAM, neste ato representada por seu Diretor-Geral,
                    nomeado por meio da Portaria no 471/CC/PR, de 2 de outubro de 2020,
                    publicada no DOU no 191, de 5 de outubro de 2020, e a VISIONA TECNOLOGIA ESPACIAL S/A
                    resolvem celebrar o presente Acordo de Cooperacao Tecnica.

                    CLAUSULA PRIMEIRA - DO OBJETO
                    O objeto do presente Acordo de Cooperacao Tecnica e a execucao da cooperacao tecnica e operacional.

                    CLAUSULA SETIMA - DO PRAZO E VIGENCIA
                    O prazo de vigencia deste Acordo de Cooperacao Tecnica sera de 03 anos a partir da publicacao no Diario Oficial da Uniao.

                    Documento assinado eletronicamente por Fulano, em 10/08/2023.
                    Documento assinado eletronicamente por Beltrano, em 11/08/2023.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica 3 (6467241)"},
        }

        record = build_normalized_record(payload, Path("acordo_cooperacao_tecnica_60090.000445_2023-54.json"))
        self.assertEqual(record["data_publicacao"], "")
        self.assertEqual(record["data_inicio_vigencia"], "")
        self.assertEqual(record["data_fim_vigencia"], "")
        self.assertIn("vigencia_dependente_publicacao_sem_data", record["validation_warning"])
        self.assertIn("data_publicacao_descartada_preambulo_nomeacao", record["validation_warning"])
        self.assertEqual(record["vigencia_rule_anchor"], "publicacao")

    def test_build_normalized_record_keeps_real_instrument_publication_after_signature(self) -> None:
        payload = {
            "processo": "60090.000445/2023-54",
            "snapshot": {
                "title": "SEI - 6467241 - Acordo de Cooperacao Tecnica",
                "extraction_mode": "html_dom",
                "text": """
                    Acordo de Cooperacao Tecnica no 3/2023
                    PROCESSO No 60090.000445/2023-54
                    Acordo de Cooperacao Tecnica que entre si celebram o CENSIPAM e a VISIONA TECNOLOGIA ESPACIAL S/A.

                    CLAUSULA PRIMEIRA - DO OBJETO
                    O objeto do presente Acordo de Cooperacao Tecnica e a execucao da cooperacao tecnica e operacional.

                    CLAUSULA SETIMA - DO PRAZO E VIGENCIA
                    O prazo de vigencia deste Acordo de Cooperacao Tecnica sera de 24 meses a partir da publicacao no Diario Oficial da Uniao.

                    Documento assinado eletronicamente por Fulano, em 10/02/2024.
                    Extrato de publicacao do Acordo de Cooperacao Tecnica publicado no DOU em 05/03/2024.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica 3 (6467241)"},
        }

        record = build_normalized_record(payload, Path("acordo_cooperacao_tecnica_60090.000445_2023-54.json"))
        self.assertEqual(record["data_publicacao"], "2024-03-05")
        self.assertEqual(record["data_inicio_vigencia"], "2024-03-05")
        self.assertEqual(record["data_fim_vigencia"], "2026-03-04")
        self.assertEqual(record["field_source_vigencia"], "clausula_vigencia_publicacao")
        self.assertEqual(record["validation_warning"], "")

    def test_build_normalized_record_keeps_signature_vigencia_when_preamble_publication_is_suspect(self) -> None:
        payload = {
            "processo": "60090.000572/2024-34",
            "snapshot": {
                "title": "SEI - Acordo de Cooperacao Tecnica",
                "extraction_mode": "html_dom",
                "text": """
                    Acordo de Cooperacao Tecnica no 3/2024
                    PROCESSO No 60090.000572/2024-34
                    ACORDO DE COOPERACAO TECNICA QUE ENTRE SI CELEBRAM A UNIAO, POR INTERMEDIO DO
                    CENTRO GESTOR E OPERACIONAL DO SISTEMA DE PROTECAO DA AMAZONIA - CENSIPAM,
                    E A UNIVERSIDADE FEDERAL DO AMAZONAS, PARA OS FINS QUE ESPECIFICA.
                    As partes resolvem celebrar o presente instrumento para regular a cooperacao institucional,
                    o intercambio tecnico e as demais condicoes operacionais estabelecidas neste documento.
                    A Uniao, representada pelo CENSIPAM, neste ato representada por seu Diretor-Geral,
                    nomeado por meio da Portaria no 471/CC/PR, de 2 de outubro de 2020,
                    publicada no DOU no 191, de 5 de outubro de 2020, e a UNIVERSIDADE FEDERAL DO AMAZONAS
                    resolvem celebrar o presente Acordo de Cooperacao Tecnica.

                    CLAUSULA PRIMEIRA - DO OBJETO
                    O objeto do presente Acordo de Cooperacao Tecnica e a cooperacao institucional.

                    CLAUSULA SETIMA - DO PRAZO E VIGENCIA
                    O prazo de vigencia deste Acordo de Cooperacao Tecnica sera de 5 anos a partir da assinatura.

                    Documento assinado eletronicamente por Fulano, em 18/12/2024.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica 3/2024"},
        }

        record = build_normalized_record(payload, Path("acordo_cooperacao_tecnica_60090.000572_2024-34.json"))
        self.assertEqual(record["data_publicacao"], "")
        self.assertEqual(record["data_inicio_vigencia"], "2024-12-18")
        self.assertEqual(record["data_fim_vigencia"], "2029-12-17")
        self.assertEqual(record["field_source_vigencia"], "clausula_vigencia_assinatura")
        self.assertIn("data_publicacao_descartada_preambulo_nomeacao", record["validation_warning"])

    def test_build_normalized_record_rejects_placeholder_number_and_splits_partner(self) -> None:
        payload = {
            "processo": "60090.000033/2021-52",
            "snapshot": {
                "title": "SEI - Acordo de Cooperacao Tecnica",
                "extraction_mode": "zip_docx",
                "text": """
                    Acordo de Cooperacao Tecnica no XX/20XX
                    PROCESSO No 60090.000033/2021-52
                    Acordo de Cooperacao Tecnica que entre si celebram o CENSIPAM e o Estado Maior da Aeronautica - EMAER,
                    por meio do Comando de Operacoes Aeroespaciais - COMAE, para os fins que especifica.

                    RESOLVEM celebrar o presente ACORDO DE COOPERACAO TECNICA.

                    CLAUSULA PRIMEIRA - DO OBJETO
                    O objeto do presente Acordo de Cooperacao Tecnica e a definicao de atribuicoes e processos de trabalho.

                    CLAUSULA NONA - DO PRAZO E VIGENCIA
                    O prazo de vigencia deste Acordo de Cooperacao sera de 60 meses a partir da publicacao no Diario Oficial da Uniao.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica COMAE"},
        }

        record = build_normalized_record(payload, Path("acordo_cooperacao_tecnica_60090.000033_2021-52.json"))
        self.assertEqual(record["numero_acordo"], "")
        self.assertIn("numero_placeholder", record["validation_warning"])
        self.assertEqual(record["orgao_convenente"], "Estado Maior da Aeronautica - EMAER")
        self.assertEqual(record["orgao_convenente_nome"], "Estado Maior da Aeronautica")
        self.assertEqual(record["orgao_convenente_sigla"], "EMAER")
        self.assertIn("COMAE", record["orgao_intermediario"])
        self.assertEqual(record["data_inicio_vigencia"], "")
        self.assertEqual(record["data_fim_vigencia"], "")
        self.assertEqual(record["vigencia_rule_amount"], "60")
        self.assertEqual(record["vigencia_rule_unit"], "meses")
        self.assertEqual(record["vigencia_rule_anchor"], "publicacao")

    def test_extracts_prf_without_article_and_audits_structural_evidence(self) -> None:
        payload = {
            "processo": "08650.063489/2021-11",
            "snapshot": {
                "title": "SEI - Acordo de Cooperacao Tecnica",
                "extraction_mode": "html_dom",
                "tables": [{"rows": [["", "Acordo que entre si celebram o Censipam e Policia Rodoviaria Federal (PRF), para os fins que especifica."]]}],
                "text": """
                    Acordo de Cooperacao Tecnica no 2/2023
                    PROCESSO No 08650.063489/2021-11
                    Acordo de Cooperacao Tecnica que entre si celebram a Uniao, representada pelo Ministerio da Defesa,
                    por intermedio do Centro Gestor e Operacional do Sistema de Protecao da Amazonia - Censipam
                    e Policia Rodoviaria Federal (PRF), para os fins que especifica.

                    A UNIAO, representada pelo CENSIPAM, doravante denominado CENSIPAM, e a POLICIA RODOVIARIA
                    FEDERAL, doravante denominada PRF, resolvem celebrar o presente acordo.

                    CLAUSULA TERCEIRA - DAS OBRIGACOES COMUNS
                    Para viabilizar o objeto, o Censipam e a PRF ficam obrigados a executar as acoes.

                    Diretor-Geral (PRF)
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica 2 PRF"},
        }
        record = build_normalized_record(payload, Path("act_prf.json"))
        self.assertEqual(record["numero_acordo"], "2/2023")
        self.assertEqual(record["orgao_convenente"], "POLICIA RODOVIARIA FEDERAL - PRF")
        self.assertEqual(record["orgao_convenente_sigla"], "PRF")
        audit = record["party_extraction"]
        self.assertEqual(audit["source_scope"], "snapshot_act_canonico")
        self.assertEqual(audit["internal_party"]["role"], "parte_interna")
        self.assertIn("qualificacao_inicial", audit["selected_counterparty"]["zones"])

    def test_multiple_direct_parties_tied_stay_blank_and_audited(self) -> None:
        payload = {
            "processo": "60090.001500/2026-10",
            "snapshot": {
                "title": "Acordo de Cooperacao Tecnica",
                "extraction_mode": "html_dom",
                "tables": [{"rows": [["Participe 1", "CENSIPAM"], ["Participe 2", "Universidade Federal Alfa - UFA"], ["Participe 3", "Instituto Federal Beta - IFB"]]}],
                "text": """
                    ACORDO DE COOPERACAO TECNICA No 8/2026 QUE ENTRE SI CELEBRAM O CENSIPAM E AS INSTITUICOES IDENTIFICADAS.
                    A Uniao, por intermedio do CENSIPAM, resolve celebrar o presente Acordo de Cooperacao Tecnica
                    para integrar capacidades tecnicas, compartilhar conhecimentos e executar atividades conjuntas
                    segundo as responsabilidades e condicoes definidas pelos participes neste instrumento.
                    CLAUSULA PRIMEIRA - DO OBJETO
                    Cooperacao institucional definida no plano de trabalho.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica 8/2026"},
        }
        record = build_normalized_record(payload, Path("act_multipartes.json"))
        self.assertEqual(record["orgao_convenente"], "")
        self.assertEqual(record["party_extraction"]["warning"], "multiplos_participes_ambiguos")
        direct = [item for item in record["party_extraction"]["candidates"] if item["role"] == "participe_direto"]
        self.assertEqual(len([item for item in direct if item["confidence"] == "high"]), 2)
        self.assertIn("multiplos_participes_ambiguos", record["validation_warning"])

    def test_intervenient_and_beneficiary_are_not_promoted(self) -> None:
        payload = {
            "processo": "60090.001501/2026-64",
            "snapshot": {
                "title": "Acordo de Cooperacao Tecnica",
                "extraction_mode": "html_dom",
                "text": """
                    ACORDO DE COOPERACAO TECNICA No 9/2026 QUE ENTRE SI CELEBRAM O CENSIPAM E A UNIVERSIDADE ALFA - UFA.
                    INTERVENIENTE: FUNDACAO DE APOIO TESTE.
                    BENEFICIARIO: INSTITUTO COMUNITARIO GAMA.
                    CLAUSULA PRIMEIRA - DO OBJETO
                    Cooperacao para apoiar o Instituto Comunitario Gama.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica 9/2026"},
        }
        record = build_normalized_record(payload, Path("act_interveniente.json"))
        self.assertEqual(record["orgao_convenente"], "UNIVERSIDADE ALFA - UFA")
        roles = {item["role"] for item in record["party_extraction"]["candidates"]}
        self.assertIn("interveniente", roles)
        self.assertIn("beneficiario", roles)

    def test_organization_mentioned_only_in_object_is_not_partner(self) -> None:
        payload = {
            "processo": "60090.001502/2026-17",
            "snapshot": {
                "title": "Acordo de Cooperacao Tecnica",
                "extraction_mode": "html_dom",
                "text": """
                    ACORDO DE COOPERACAO TECNICA No 10/2026
                    A UNIAO, POR INTERMEDIO DO CENSIPAM, RESOLVE CELEBRAR O PRESENTE ACORDO DE COOPERACAO TECNICA.
                    CLAUSULA PRIMEIRA - DO OBJETO
                    O objeto e fornecer informacoes ao IBAMA e apoiar a POLICIA FEDERAL.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica 10/2026"},
        }
        record = build_normalized_record(payload, Path("act_mencao.json"))
        self.assertEqual(record["orgao_convenente"], "")
        values = " ".join(item["normalized_value"] for item in record["party_extraction"]["candidates"])
        self.assertNotIn("IBAMA", values)
        self.assertNotIn("POLICIA FEDERAL", values)

    def test_explicit_institutional_signature_is_low_confidence_fallback(self) -> None:
        payload = {
            "processo": "60090.001503/2026-53",
            "snapshot": {
                "title": "Acordo de Cooperacao Tecnica",
                "extraction_mode": "html_dom",
                "text": """
                    ACORDO DE COOPERACAO TECNICA No 11/2026
                    A UNIAO, POR INTERMEDIO DO CENSIPAM, RESOLVE CELEBRAR O PRESENTE ACORDO DE COOPERACAO TECNICA.
                    CLAUSULA PRIMEIRA - DO OBJETO
                    Cooperacao institucional.

                    Documento assinado eletronicamente por Fulano de Tal, em 01/02/2026.
                    Representante da Universidade Federal Delta - UFD
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica 11/2026"},
        }
        record = build_normalized_record(payload, Path("act_assinatura.json"))
        self.assertEqual(record["orgao_convenente"], "Universidade Federal Delta - UFD")
        self.assertEqual(record["party_extraction"]["selected_counterparty"]["confidence"], "low")

    def test_relatorio_encerramento_ignora_relatorio_periodico_sem_fecho(self) -> None:
        payload = {
            "processo": "60090.001000/2026-01",
            "snapshot": {
                "title": "SEI - Acordo de Cooperacao Tecnica",
                "extraction_mode": "html_dom",
                "text": """
                    ACORDO DE COOPERACAO TECNICA No 4/2026 QUE ENTRE SI CELEBRAM A UNIAO E A VISIONA.
                    CLAUSULA PRIMEIRA - DO OBJETO
                    O objeto do presente Acordo de Cooperacao Tecnica e a cooperacao institucional.
                    CLAUSULA NONA - DA VIGENCIA
                    A vigencia sera de 12 meses a partir da ultima assinatura.
                    As partes apresentarao relatorio semestral de acompanhamento da execucao.
                    Documento assinado eletronicamente por Fulano, em 10/01/2026.
                    Documento assinado eletronicamente por Beltrano, em 12/01/2026.
                """,
            },
            "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica 4/2026"},
        }

        record = build_normalized_record(payload, Path("acordo_cooperacao_tecnica_60090.001000_2026-01.json"))
        self.assertFalse(record["relatorio_encerramento"])

    def test_relatorio_encerramento_distingue_contexto_temporal_e_negacao(self) -> None:
        cases = (
            (
                "Apos o termino da vigencia, devera ser apresentado relatorio de encerramento.",
                False,
                "EXPECTED_ELSEWHERE",
                "act.relatorio_encerramento.future_obligation",
            ),
            (
                "Foi apresentado o relatorio de encerramento em 10/03/2026.",
                True,
                "PRESENT",
                "act.relatorio_encerramento.effective_report",
            ),
            (
                "O ACT foi encerrado em 10/03/2026.",
                True,
                "PRESENT",
                "act.relatorio_encerramento.effective_event",
            ),
            (
                "Relatorio de encerramento.",
                False,
                "UNRESOLVED",
                "act.relatorio_encerramento.nominal_mention",
            ),
            (
                "Nao foi apresentado relatorio de encerramento.",
                False,
                "ABSENT",
                "act.relatorio_encerramento.explicit_absence",
            ),
        )
        for index, (statement, expected, state, reason) in enumerate(cases, start=1):
            with self.subTest(statement=statement):
                payload = {
                    "processo": f"60090.00100{index}/2026-01",
                    "snapshot": {
                        "title": "SEI - Acordo de Cooperacao Tecnica",
                        "extraction_mode": "html_dom",
                        "text": f"""
                            ACORDO DE COOPERACAO TECNICA No {index}/2026 QUE ENTRE SI CELEBRAM A UNIAO E A VISIONA.
                            CLAUSULA PRIMEIRA - DO OBJETO
                            O objeto do presente Acordo e a cooperacao institucional.
                            {statement}
                        """,
                    },
                    "collection": {"chosen_documento": f"Acordo de Cooperacao Tecnica {index}/2026"},
                }
                record = build_normalized_record(payload, Path(f"act_relatorio_{index}.json"))
                field = record["normalization_contract"]["fields"]["relatorio_encerramento"]
                self.assertIs(expected, record["relatorio_encerramento"])
                self.assertEqual(state, field["field_state"])
                self.assertEqual(reason, field["rule_id"])

    def test_relatorio_encerramento_titulo_isolado_nao_confirma(self) -> None:
        payload = {
            "processo": "60090.001010/2026-01",
            "snapshot": {
                "title": "Relatorio de encerramento",
                "extraction_mode": "html_dom",
                "text": "ACORDO DE COOPERACAO TECNICA que entre si celebram as partes.",
            },
            "collection": {"chosen_documento": "Relatorio de encerramento"},
        }
        record = build_normalized_record(payload, Path("act_titulo_relatorio.json"))
        self.assertFalse(record["relatorio_encerramento"])
        field = record["normalization_contract"]["fields"]["relatorio_encerramento"]
        self.assertEqual("NOT_EVALUATED", field["field_state"])

    def test_documento_relatorio_com_conteudo_funcional_confirma_e_preserva_proveniencia(self) -> None:
        payload = {
            "processo": "60090.001011/2026-01",
            "snapshot": {
                "title": "Relatorio 48 - Encerramento de ACT",
                "extraction_mode": "html_dom",
                "text": (
                    "RELATORIO DE ENCERRAMENTO DO ACORDO DE COOPERACAO TECNICA. "
                    "Este relatorio apresenta os resultados finais da parceria encerrada em 10/03/2026."
                ),
            },
            "collection": {
                "chosen_documento": "Relatorio 48 - Encerramento de ACT (7000048)",
                "document_id": "7000048",
                "candidate_id": "closing-report-48",
            },
        }
        source_path = Path("candidates/closing-report-48.json")
        record = build_normalized_record(payload, source_path)
        self.assertEqual("act.report", record["resolved_function"])
        self.assertTrue(record["relatorio_encerramento"])
        fields = {
            item["field_name"]: FieldResult.from_dict(item)
            for item in build_act_v2_record(record, payload, source_path=source_path)["fields"]
        }
        field = fields["relatorio_encerramento"]
        self.assertIs(FieldState.PRESENT, field.state)
        self.assertIs(True, field.value)
        self.assertEqual("7000048", field.evidences[0].source_document.document_id)
        self.assertIn("resultados finais", field.evidences[0].raw_evidence.lower())

    def test_export_normalized_csv_keeps_only_act_final(self) -> None:
        output_dir = Path.cwd() / "tests" / "_tmp_act_normalizer"
        if output_dir.exists():
            shutil.rmtree(output_dir, ignore_errors=True)
        output_dir.mkdir(parents=True, exist_ok=True)
        try:
            act_payload = {
                "processo": "08650.063489/2021-11",
                "snapshot": {
                    "title": "SEI - Acordo de Cooperacao Tecnica",
                    "extraction_mode": "zip_docx",
                    "text": """
                        Acordo de Cooperacao Tecnica no 2/2023
                        PROCESSO No 08650.063489/2021-11
                        ACORDO DE COOPERACAO TECNICA No 2/2023 QUE ENTRE SI CELEBRAM A UNIAO,
                        REPRESENTADA PELO MINISTERIO DA DEFESA, POR INTERMEDIO DO CENSIPAM
                        E A POLICIA RODOVIARIA FEDERAL.
                        CLAUSULA PRIMEIRA - DO OBJETO
                        O objeto do presente Acordo de Cooperacao Tecnica e a realizacao da analise integrada de informacoes.
                    """,
                },
                "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica 2 PRF (6451163)", "document_id": "6451163"},
            }
            extrato_payload = {
                "processo": "08650.063489/2021-11",
                "snapshot": {
                    "title": "SEI",
                    "extraction_mode": "zip_docx",
                    "text": "EXTRATO ACORDO DE COOPERACAO TECNICA no 2/2023 firmado entre Censipam e PRF.",
                },
                "collection": {"chosen_documento": "Acordo de Cooperacao Tecnica no 2/2023 DOU no 169 (6541115)"},
            }
            memorando_payload = {
                "processo": "60091.000060/2023-87",
                "requested_type": "memorando",
                "snapshot": {
                    "title": "SEI - Memorando de Entendimentos",
                    "extraction_mode": "html_dom",
                    "text": "Memorando de Entendimentos no 1 que entre si celebram a Uniao e o Estado de Roraima.",
                },
                "analysis": {
                    "doc_class": DOC_CLASS_MEMORANDO,
                    "resolved_document_type": RESOLVED_TYPE_MEMORANDO,
                    "snapshot_prefix": "memorando_entendimentos",
                    "classification_reason": "cabecalho_memorando",
                    "classification_priority": 80,
                    "requested_type": "memorando",
                    "accepted_doc_classes": (DOC_CLASS_MEMORANDO,),
                    "is_canonical_candidate": True,
                    "validation_status": VALIDATION_STATUS_VALID,
                    "publication_status": PUBLICATION_STATUS_GOLD,
                    "normalization_status": "publicado_canonico",
                    "discard_reason": "",
                    "requested_snapshot_prefix": "memorando_entendimentos",
                },
                "collection": {"chosen_documento": "Memorando de Entendimentos no 1 (6256843)"},
            }
            (output_dir / "acordo_cooperacao_tecnica_canonico.json").write_text(
                json.dumps(act_payload, ensure_ascii=False),
                encoding="utf-8",
            )
            (output_dir / "acordo_cooperacao_tecnica_extrato.json").write_text(
                json.dumps(extrato_payload, ensure_ascii=False),
                encoding="utf-8",
            )
            (output_dir / "memorando_entendimentos_60091.000060_2023-87.json").write_text(
                json.dumps(memorando_payload, ensure_ascii=False),
                encoding="utf-8",
            )

            export_result = export_normalized_csv(output_dir)
            self.assertEqual(export_result["records"], 1)

            normalized_path = output_dir / "act_normalizado_latest.csv"
            audit_path = output_dir / "act_classificacao_latest.csv"
            diagnostics_path = output_dir / "act_field_diagnostics_latest.csv"
            affinity_path = output_dir / "act_process_affinity_shadow_latest.csv"
            self.assertTrue(normalized_path.exists())
            self.assertTrue(audit_path.exists())
            self.assertTrue(diagnostics_path.exists())
            self.assertTrue(affinity_path.exists())
            self.assertEqual(export_result["affinity_path"], affinity_path)

            with normalized_path.open("r", encoding="utf-8-sig", newline="") as file_obj:
                rows = list(csv.DictReader(file_obj))
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["processo"], "08650.063489/2021-11")
            self.assertEqual(rows[0]["classificacao"], DOC_CLASS_ACT_FINAL)
            alias_payload = json.loads(
                (output_dir / "acordo_cooperacao_tecnica_08650.063489_2021-11.json").read_text(encoding="utf-8")
            )
            self.assertIn("party_extraction", alias_payload["analysis"])
            self.assertEqual(alias_payload["analysis"]["party_extraction"]["source_scope"], "snapshot_act_canonico")
            self.assertIn("process_affinity", alias_payload["analysis"])
            self.assertFalse(alias_payload["analysis"]["process_affinity"]["shadow_only"])

            with audit_path.open("r", encoding="utf-8-sig", newline="") as file_obj:
                audit_rows = list(csv.DictReader(file_obj))
            self.assertEqual(len(audit_rows), 2)
            classes = {row["doc_class"] for row in audit_rows}
            self.assertIn(DOC_CLASS_ACT_FINAL, classes)
            self.assertIn(DOC_CLASS_EXTRATO, classes)
            self.assertNotIn(DOC_CLASS_MEMORANDO, classes)
            self.assertIn("canon_rejection_reason", audit_rows[0])
            self.assertIn("field_source_vigencia", audit_rows[0])
            self.assertIn("validation_warning", audit_rows[0])
            self.assertIn("affinity_status", audit_rows[0])

            with affinity_path.open("r", encoding="utf-8-sig", newline="") as file_obj:
                affinity_rows = list(csv.DictReader(file_obj))
            self.assertEqual(len(affinity_rows), 2)
            self.assertTrue(all(row["shadow_only"] == "True" for row in affinity_rows))

            with diagnostics_path.open("r", encoding="utf-8-sig", newline="") as file_obj:
                diagnostic_rows = list(csv.DictReader(file_obj))
            self.assertIn("raw_value", diagnostic_rows[0])
            self.assertIn("source_type", diagnostic_rows[0])
            self.assertTrue(any(row["campo"] == "numero_acordo" for row in diagnostic_rows))
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
