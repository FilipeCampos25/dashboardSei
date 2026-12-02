from __future__ import annotations

import csv
import os
import sys
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch


os.environ["DEBUG"] = "false"
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from app.rpa import scraping
from app.documents.types import DocumentTypeSpec


class DummyLogger:
    def debug(self, *args, **kwargs) -> None:
        return

    def info(self, *args, **kwargs) -> None:
        return

    def warning(self, *args, **kwargs) -> None:
        return

    def error(self, *args, **kwargs) -> None:
        return


class DummyHandler:
    def reset_run(self) -> None:
        return

    def process_snapshot(self, **kwargs) -> None:
        return None

    def finalize_run(self, **kwargs) -> None:
        return


def make_document_type(key: str, display_name: str) -> DocumentTypeSpec:
    return DocumentTypeSpec(
        key=key,
        display_name=display_name,
        search_terms=(display_name,),
        tree_match_terms=(display_name,),
        snapshot_prefix=key,
        log_label=display_name,
        cleanup_patterns=(),
        handler=DummyHandler(),
    )


class InternalBlockProfileResolutionTests(unittest.TestCase):
    def _make_scraper(self) -> scraping.SEIScraper:
        scraper = scraping.SEIScraper.__new__(scraping.SEIScraper)
        scraper.logger = DummyLogger()
        scraper.descricao_match_mode = "contains"
        return scraper

    def test_parcerias_vigentes_resolves_profile(self) -> None:
        scraper = self._make_scraper()

        profile = scraper._resolve_internal_block_profile("PARCERIAS VIGENTES")

        self.assertIsNotNone(profile)
        self.assertEqual(profile.key, "parcerias_vigentes")

    def test_parcerias_descontinuadas_resolves_profile_with_accent(self) -> None:
        scraper = self._make_scraper()

        profile = scraper._resolve_internal_block_profile("PARCERIAS DESCONTINUADAS / N\u00c3O REALIZADAS")

        self.assertIsNotNone(profile)
        self.assertEqual(profile.key, "parcerias_descontinuadas")

    def test_parcerias_descontinuadas_resolves_profile_without_accent(self) -> None:
        scraper = self._make_scraper()

        profile = scraper._resolve_internal_block_profile("PARCERIAS DESCONTINUADAS / NAO REALIZADAS")

        self.assertIsNotNone(profile)
        self.assertEqual(profile.key, "parcerias_descontinuadas")

    def test_ted_resolves_profile_with_accent(self) -> None:
        scraper = self._make_scraper()

        profile = scraper._resolve_internal_block_profile("Termo de Execução Descentralizada")

        self.assertIsNotNone(profile)
        self.assertEqual(profile.key, "ted")

    def test_compound_ted_description_does_not_resolve_as_parcerias(self) -> None:
        scraper = self._make_scraper()

        profile = scraper._resolve_internal_block_profile(
            "Termo de Execução Descentralizada e Outras Parcerias Vigentes com Transferência de Recursos"
        )

        self.assertIsNotNone(profile)
        self.assertEqual(profile.key, "ted")

    def test_ted_resolves_profile_without_accent(self) -> None:
        scraper = self._make_scraper()

        profile = scraper._resolve_internal_block_profile("Termo de Execucao Descentralizada")

        self.assertIsNotNone(profile)
        self.assertEqual(profile.key, "ted")

    def test_unknown_description_returns_none(self) -> None:
        scraper = self._make_scraper()

        profile = scraper._resolve_internal_block_profile("BLOCO INTERNO DESCONHECIDO")

        self.assertIsNone(profile)

    def test_case_accents_and_whitespace_preserve_explicit_profiles(self) -> None:
        scraper = self._make_scraper()
        for description, expected in [
            ("  parcerias\t vigentes  ", "parcerias_vigentes"),
            ("parcerias descontinuadas / não realizadas", "parcerias_descontinuadas"),
            ("TERMO DE EXECUÇÃO DESCENTRALIZADA e Outras Parcerias Vigentes", "ted"),
        ]:
            with self.subTest(description=description):
                self.assertEqual(scraper._resolve_internal_block_profile(description).key, expected)
        self.assertIsNone(scraper._resolve_internal_block_profile("OUTRAS PARCERIAS"))

    def test_preview_is_allowed_only_for_parcerias_vigentes_profile(self) -> None:
        scraper = self._make_scraper()

        self.assertTrue(scraper._should_collect_preview_for_current_descricao("PARCERIAS VIGENTES"))
        self.assertFalse(
            scraper._should_collect_preview_for_current_descricao(
                "Termo de Execução Descentralizada e Outras Parcerias Vigentes com Transferência de Recursos"
            )
        )


class InternalBlockSelectionTests(unittest.TestCase):
    def _make_scraper(self, mode: str, filters: str) -> scraping.SEIScraper:
        scraper = scraping.SEIScraper.__new__(scraping.SEIScraper)
        scraper.logger = Mock()
        scraper.document_types = [make_document_type(key, key) for key in ("pt", "act", "memorando", "ted")]
        scraper.document_types_by_key = {spec.key: spec for spec in scraper.document_types}
        scraper.descricao_match_mode = mode
        scraper.descricoes_busca = scraper._parse_descricoes_busca(filters)
        scraper.driver = Mock(current_url="https://sei.example.local/lista")
        scraper._collect_interno_rows_with_pagination = Mock(
            return_value=[
                scraping.InternoRow(
                    numero_interno="274752",
                    descricao="PARCERIAS VIGENTES",
                    descricao_normalizada="PARCERIAS VIGENTES",
                    link=None,
                    page=1,
                    row_index=1,
                ),
                scraping.InternoRow(
                    numero_interno="675007",
                    descricao="Termo de Execução Descentralizada e Outras Parcerias Vigentes com Transferência de Recursos",
                    descricao_normalizada=(
                        "TERMO DE EXECUCAO DESCENTRALIZADA E OUTRAS PARCERIAS VIGENTES "
                        "COM TRANSFERENCIA DE RECURSOS"
                    ),
                    link=None,
                    page=1,
                    row_index=2,
                ),
            ]
        )
        return scraper

    def test_equals_selects_only_exact_parcerias_block(self) -> None:
        scraper = self._make_scraper("equals", "PARCERIAS VIGENTES")

        selected = scraper._select_guided_internos_by_descricao()

        self.assertEqual([item.numero_interno for item, _, _ in selected], ["274752"])

    def test_three_universes_selected_once_with_distinct_document_families(self) -> None:
        scraper = self._make_scraper(
            "contains", "PARCERIAS VIGENTES|PARCERIAS DESCONTINUADAS / NAO REALIZADAS|TERMO DE EXECUCAO DESCENTRALIZADA",
        )
        scraper._collect_interno_rows_with_pagination.return_value.append(
            scraping.InternoRow("I-3", "Parcerias Descontinuadas / Não Realizadas",
                               "PARCERIAS DESCONTINUADAS / NAO REALIZADAS", None, 1, 3)
        )
        selected = scraper._select_guided_internos_by_descricao()
        self.assertEqual(len(selected), 3)
        report = scraper.collection_coverage.report()
        self.assertEqual(report["blocks_available"], 3)
        self.assertEqual(report["blocks_selected"], 3)
        by_profile = {b["profile"]: b for b in report["blocks"]}
        self.assertEqual(by_profile["parcerias_vigentes"]["families"], ["pt", "act", "memorando"])
        self.assertEqual(by_profile["ted"]["families"], ["ted"])
        self.assertEqual(by_profile["parcerias_descontinuadas"]["families"], [])

    def test_unmatched_filter_and_unselected_profiles_remain_visible(self) -> None:
        scraper = self._make_scraper("equals", "ABSENT")
        self.assertEqual(scraper._select_guided_internos_by_descricao(), [])
        report = scraper.collection_coverage.report()
        self.assertEqual(report["blocks_available"], 2)
        self.assertIn("filter_not_matched:ABSENT", report["warnings"])
        self.assertIn("profile_not_selected:parcerias_vigentes", report["warnings"])
        self.assertEqual(report["families"]["pt"]["state"], "not_searched")

    def test_contains_selects_both_but_keeps_distinct_profiles(self) -> None:
        scraper = self._make_scraper("contains", "PARCERIAS VIGENTES")

        selected = scraper._select_guided_internos_by_descricao()

        self.assertEqual([item.numero_interno for item, _, _ in selected], ["274752", "675007"])
        self.assertEqual(
            [scraper._resolve_internal_block_profile(item.descricao).key for item, _, _ in selected],
            ["parcerias_vigentes", "ted"],
        )

    def test_repeated_filters_do_not_duplicate_selected_block(self) -> None:
        scraper = self._make_scraper("contains", "X|X|X")
        scraper._collect_interno_rows_with_pagination.return_value = [
            scraping.InternoRow("1", "BLOCO X", "BLOCO X", None, 1, 1)
        ]

        selected = scraper._select_guided_internos_by_descricao()

        self.assertEqual(scraper.descricoes_busca, ["X"])
        self.assertEqual(len(selected), 1)


class ParceriasVigentesAnnotationParserTests(unittest.TestCase):
    def test_existing_parser_preserves_partner_term_and_object(self) -> None:
        scraper = scraping.SEIScraper.__new__(scraping.SEIScraper)
        scraper.logger = DummyLogger()

        parsed = scraper._parse_preview_anotacoes(
            "PARCEIRO: Instituto Exemplo\n"
            "VIGÊNCIA: 01/01/2026 a 31/12/2026\n"
            "OBJETO: Cooperação institucional para pesquisa aplicada"
        )

        self.assertEqual(parsed["parceiro"], "Instituto Exemplo")
        self.assertEqual(parsed["vigencia"], "01/01/2026 a 31/12/2026")
        self.assertEqual(parsed["objeto"], "Cooperação institucional para pesquisa aplicada")


class InternalBlockProfileDocumentTypesTests(unittest.TestCase):
    def _make_scraper(self) -> scraping.SEIScraper:
        scraper = scraping.SEIScraper.__new__(scraping.SEIScraper)
        scraper.logger = DummyLogger()
        scraper.document_types_by_key = {
            "pt": make_document_type("pt", "Plano de Trabalho"),
            "act": make_document_type("act", "Acordo de Cooperacao Tecnica"),
            "memorando": make_document_type("memorando", "Memorando"),
            "ted": make_document_type("ted", "TED - Termo de Execucao Descentralizada"),
        }
        scraper.document_types = list(scraper.document_types_by_key.values())
        scraper._get_document_type = scraping.SEIScraper._get_document_type.__get__(scraper, scraping.SEIScraper)
        return scraper

    def test_parcerias_vigentes_profile_returns_expected_keys(self) -> None:
        scraper = self._make_scraper()
        profile = next(item for item in scraping.INTERNAL_BLOCK_PROFILES if item.key == "parcerias_vigentes")

        document_types = scraper._get_document_types_for_profile(profile)

        self.assertEqual([spec.key for spec in document_types], ["pt", "act", "memorando"])

    def test_ted_profile_returns_expected_key(self) -> None:
        scraper = self._make_scraper()
        profile = next(item for item in scraping.INTERNAL_BLOCK_PROFILES if item.key == "ted")

        document_types = scraper._get_document_types_for_profile(profile)

        self.assertEqual([spec.key for spec in document_types], ["ted"])

    def test_ted_api_registration_does_not_enable_disabled_global_family(self) -> None:
        scraper = self._make_scraper()
        scraper.document_types = [scraper.document_types_by_key["pt"]]
        profile = next(item for item in scraping.INTERNAL_BLOCK_PROFILES if item.key == "ted")

        self.assertEqual(scraper._get_document_types_for_profile(profile), [])

    def test_global_families_are_intersected_with_profile(self) -> None:
        scraper = self._make_scraper()
        scraper.document_types = [scraper.document_types_by_key["act"]]
        profile = next(item for item in scraping.INTERNAL_BLOCK_PROFILES if item.key == "parcerias_vigentes")

        self.assertEqual([spec.key for spec in scraper._get_document_types_for_profile(profile)], ["act"])

    def test_parcerias_descontinuadas_profile_is_preview_only(self) -> None:
        scraper = self._make_scraper()
        profile = next(item for item in scraping.INTERNAL_BLOCK_PROFILES if item.key == "parcerias_descontinuadas")

        document_types = scraper._get_document_types_for_profile(profile)

        self.assertEqual(document_types, [])
        self.assertTrue(profile.collect_preview)
        self.assertEqual(profile.preview_strategy, "parcerias_descontinuadas")

    def test_ted_does_not_appear_in_parcerias_vigentes_profile(self) -> None:
        scraper = self._make_scraper()
        profile = next(item for item in scraping.INTERNAL_BLOCK_PROFILES if item.key == "parcerias_vigentes")

        document_types = scraper._get_document_types_for_profile(profile)

        self.assertNotIn("ted", [spec.key for spec in document_types])

    def test_pt_act_memorando_do_not_appear_in_ted_profile(self) -> None:
        scraper = self._make_scraper()
        profile = next(item for item in scraping.INTERNAL_BLOCK_PROFILES if item.key == "ted")

        document_types = scraper._get_document_types_for_profile(profile)

        self.assertEqual([spec.key for spec in document_types], ["ted"])
        self.assertNotIn("pt", [spec.key for spec in document_types])
        self.assertNotIn("act", [spec.key for spec in document_types])
        self.assertNotIn("memorando", [spec.key for spec in document_types])


class DummyProfiler:
    def start_span(self, name: str) -> None:
        return

    def end_span(self, name: str) -> None:
        return


@unittest.skipIf(
    os.getenv("OFFLINE_ONLY", "").strip().lower() in {"1", "true", "yes", "on"},
    "genuine online RPA main-loop integration is excluded in OFFLINE_ONLY mode",
)
class InternalBlockProfileMainLoopTests(unittest.TestCase):
    def _make_scraper(self) -> scraping.SEIScraper:
        scraper = scraping.SEIScraper.__new__(scraping.SEIScraper)
        scraper.logger = Mock()
        scraper.base_url = "https://sei.example.local"
        scraper.driver = Mock()
        scraper.found = set()
        scraper.document_types_by_key = {
            "pt": make_document_type("pt", "Plano de Trabalho"),
            "act": make_document_type("act", "Acordo de Cooperacao Tecnica"),
            "memorando": make_document_type("memorando", "Memorando"),
            "ted": make_document_type("ted", "TED - Termo de Execucao Descentralizada"),
        }
        scraper._normalize_text = scraping.SEIScraper._normalize_text.__get__(scraper, scraping.SEIScraper)
        scraper._resolve_internal_block_profile = scraping.SEIScraper._resolve_internal_block_profile.__get__(
            scraper,
            scraping.SEIScraper,
        )
        scraper.document_types = list(scraper.document_types_by_key.values())
        scraper._get_document_type = scraping.SEIScraper._get_document_type.__get__(scraper, scraping.SEIScraper)
        scraper._get_document_types_for_profile = scraping.SEIScraper._get_document_types_for_profile.__get__(
            scraper,
            scraping.SEIScraper,
        )
        scraper._get_document_types_for_process = Mock(side_effect=AssertionError("should not be used in main loop"))
        scraper._reset_candidate_screening_stats = Mock()
        scraper._prepare_output_dir_for_run = Mock()
        scraper._wait_for_manual_login = Mock()
        scraper._login_if_possible = Mock()
        scraper._remember_main_window_handle = Mock()
        scraper._close_popup_if_exists = Mock()
        scraper._open_interno_menu = Mock()
        scraper._click_selected_interno = Mock(return_value=True)
        scraper._collect_preview_if_parcerias_vigencias = Mock()
        scraper._collect_preview_if_parcerias_descontinuadas = Mock()
        scraper._list_processos = Mock(return_value=["60093.000015/2020-60"])
        scraper._clear_process_filter_state = Mock()
        scraper._switch_to_main_window_context = Mock()
        scraper._open_processo = Mock()
        scraper._wait_page_ready_in_processo = Mock()
        scraper._click_abrir_todas_as_pastas = Mock()
        scraper._run_document_search_for_process = Mock()
        scraper._close_current_tab_and_back = Mock()
        scraper._finalize_document_runs = Mock()
        scraper._log_candidate_screening_summary = Mock()
        scraper._export_performance_analysis = Mock()
        return scraper

    def _run_flow(self, scraper: scraping.SEIScraper) -> list[str]:
        with patch("app.rpa.scraping.PerformanceProfiler", new=DummyProfiler), patch(
            "app.rpa.scraping.set_active_profiler"
        ), patch("builtins.print"):
            return scraper.run_full_flow()

    def test_main_loop_uses_parcerias_profile_document_types(self) -> None:
        scraper = self._make_scraper()
        scraper._select_guided_internos_by_descricao = Mock(
            return_value=[
                (
                    scraping.InternoRow(
                        numero_interno="I-001",
                        descricao="PARCERIAS VIGENTES",
                        descricao_normalizada="PARCERIAS VIGENTES",
                        link=None,
                        page=1,
                        row_index=1,
                    ),
                    "PARCERIAS VIGENTES",
                    "https://sei.example.local/lista",
                )
            ]
        )

        self._run_flow(scraper)

        scraper._collect_preview_if_parcerias_vigencias.assert_called_once()
        self.assertEqual(
            [call.args[1].key for call in scraper._run_document_search_for_process.call_args_list],
            ["pt", "act", "memorando"],
        )

    def test_main_loop_uses_ted_profile_document_types(self) -> None:
        scraper = self._make_scraper()
        scraper._select_guided_internos_by_descricao = Mock(
            return_value=[
                (
                    scraping.InternoRow(
                        numero_interno="I-002",
                        descricao="Termo de Execucao Descentralizada",
                        descricao_normalizada="TERMO DE EXECUCAO DESCENTRALIZADA",
                        link=None,
                        page=1,
                        row_index=1,
                    ),
                    "TERMO DE EXECUCAO DESCENTRALIZADA",
                    "https://sei.example.local/lista",
                )
            ]
        )

        self._run_flow(scraper)

        scraper._collect_preview_if_parcerias_vigencias.assert_not_called()
        scraper._list_processos.assert_called_once()
        self.assertEqual(
            [call.args[1].key for call in scraper._run_document_search_for_process.call_args_list],
            ["ted"],
        )

    def test_main_loop_collects_descontinuadas_preview_only(self) -> None:
        scraper = self._make_scraper()
        scraper._select_guided_internos_by_descricao = Mock(
            return_value=[
                (
                    scraping.InternoRow(
                        numero_interno="I-004",
                        descricao="PARCERIAS DESCONTINUADAS / NAO REALIZADAS",
                        descricao_normalizada="PARCERIAS DESCONTINUADAS / NAO REALIZADAS",
                        link=None,
                        page=1,
                        row_index=1,
                    ),
                    "PARCERIAS DESCONTINUADAS / NAO REALIZADAS",
                    "https://sei.example.local/lista",
                )
            ]
        )

        self._run_flow(scraper)

        scraper._collect_preview_if_parcerias_descontinuadas.assert_called_once()
        scraper._list_processos.assert_not_called()
        scraper._run_document_search_for_process.assert_not_called()

    def test_main_loop_skips_unknown_profile_without_searching_documents(self) -> None:
        scraper = self._make_scraper()
        scraper._select_guided_internos_by_descricao = Mock(
            return_value=[
                (
                    scraping.InternoRow(
                        numero_interno="I-003",
                        descricao="BLOCO INTERNO DESCONHECIDO",
                        descricao_normalizada="BLOCO INTERNO DESCONHECIDO",
                        link=None,
                        page=1,
                        row_index=1,
                    ),
                    "BLOCO INTERNO DESCONHECIDO",
                    "https://sei.example.local/lista",
                )
            ]
        )

        self._run_flow(scraper)

        scraper._click_selected_interno.assert_not_called()
        scraper._run_document_search_for_process.assert_not_called()

    def test_main_loop_audits_all_three_profiles_and_does_not_open_preview_processes(self) -> None:
        scraper = self._make_scraper()
        scraper.descricao_match_mode = "contains"
        scraper.descricoes_busca = scraper._parse_descricoes_busca(
            "PARCERIAS VIGENTES|PARCERIAS DESCONTINUADAS / NAO REALIZADAS|TERMO DE EXECUCAO DESCENTRALIZADA"
        )
        descriptions = ["PARCERIAS VIGENTES", "PARCERIAS DESCONTINUADAS / NÃO REALIZADAS",
                        "Termo de Execução Descentralizada e Outras Parcerias Vigentes"]
        scraper._collect_interno_rows_with_pagination = Mock(return_value=[
            scraping.InternoRow(str(index), description, scraper._normalize_text(description), None, 1, index)
            for index, description in enumerate(descriptions, 1)
        ])
        scraper._run_document_search_for_process.return_value = True

        self._run_flow(scraper)

        self.assertEqual(scraper._open_processo.call_count, 2)
        self.assertEqual([call.args[1].key for call in scraper._run_document_search_for_process.call_args_list],
                         ["pt", "act", "memorando", "ted"])
        report = scraper.collection_coverage.report()
        self.assertEqual(report["blocks_selected"], 3)
        self.assertEqual(report["profiles"]["parcerias_vigentes"]["processes_visited"], 1)
        self.assertEqual(report["profiles"]["ted"]["processes_visited"], 1)
        self.assertEqual(report["profiles"]["parcerias_descontinuadas"]["processes_visited"], 0)
        # Merely invoking preview is not evidence that it succeeded.
        self.assertIn("preview_not_confirmed:2", report["warnings"])


class FakeElement:
    def __init__(self, text: str = "", *, attrs: dict[str, str] | None = None, children: list[Any] | None = None) -> None:
        self.text = text
        self.attrs = attrs or {}
        self.children = children or []

    def find_elements(self, by: str, selector: str) -> list[Any]:
        if selector == "td":
            return self.children
        if "protocoloFechado" in selector or selector == "a":
            matches: list[Any] = []
            for child in self.children:
                if "protocoloFechado" in child.attrs.get("class", ""):
                    matches.append(child)
                matches.extend(child.find_elements(by, selector))
            return matches
        return []

    def get_attribute(self, name: str) -> str:
        return self.attrs.get(name, "")


class ParceriasDescontinuadasExtractionTests(unittest.TestCase):
    def _make_scraper(self) -> scraping.SEIScraper:
        scraper = scraping.SEIScraper.__new__(scraping.SEIScraper)
        scraper.logger = Mock()
        scraper._normalize_text = scraping.SEIScraper._normalize_text.__get__(scraper, scraping.SEIScraper)
        scraper._clean_text_value = scraping.SEIScraper._clean_text_value.__get__(scraper, scraping.SEIScraper)
        scraper._clean_multiline_text_value = scraping.SEIScraper._clean_multiline_text_value.__get__(
            scraper,
            scraping.SEIScraper,
        )
        scraper._cell_looks_like_anotacoes = scraping.SEIScraper._cell_looks_like_anotacoes.__get__(
            scraper,
            scraping.SEIScraper,
        )
        scraper._find_anotacoes_cell_index = scraping.SEIScraper._find_anotacoes_cell_index.__get__(
            scraper,
            scraping.SEIScraper,
        )
        scraper._extract_processo_from_protocol_row = scraping.SEIScraper._extract_processo_from_protocol_row.__get__(
            scraper,
            scraping.SEIScraper,
        )
        scraper._extract_descontinuadas_record_from_row = scraping.SEIScraper._extract_descontinuadas_record_from_row.__get__(
            scraper,
            scraping.SEIScraper,
        )
        scraper._resolve_preview_output_dir = scraping.SEIScraper._resolve_preview_output_dir.__get__(
            scraper,
            scraping.SEIScraper,
        )
        scraper._save_descontinuadas_records_csv = scraping.SEIScraper._save_descontinuadas_records_csv.__get__(
            scraper,
            scraping.SEIScraper,
        )
        return scraper

    def test_extract_descontinuadas_record_from_row_returns_process_and_annotations_only(self) -> None:
        scraper = self._make_scraper()
        process_link = FakeElement(
            "60093.000214/2016-91",
            attrs={"class": "protocoloFechado"},
        )
        row = FakeElement(
            children=[
                FakeElement(""),
                FakeElement("1"),
                FakeElement("60093.000214/2016-91", children=[process_link]),
                FakeElement("Gestao da Informacao: Protocolo"),
                FakeElement(
                    "TIPO: ACORDO DE COOPERACAO TECNICA\n"
                    "PARCEIRO: Rede Nacional de Ensino e Pesquisa\n"
                    "STATUS: Nao Realizado",
                    attrs={
                        "innerText": " TIPO: ACORDO DE COOPERACAO TECNICA\n\n"
                        "PARCEIRO: Rede Nacional de Ensino e Pesquisa\n"
                        "STATUS: Nao Realizado "
                    },
                ),
            ],
        )

        record = scraper._extract_descontinuadas_record_from_row(
            row,
            "PARCERIAS DESCONTINUADAS / NAO REALIZADAS",
        )

        self.assertEqual(
            record,
            {
                "processo": "60093.000214/2016-91",
                "anotacoes": "TIPO: ACORDO DE COOPERACAO TECNICA\n"
                "PARCEIRO: Rede Nacional de Ensino e Pesquisa\n"
                "STATUS: Nao Realizado",
            },
        )

    def test_save_descontinuadas_records_csv_writes_expected_columns(self) -> None:
        scraper = self._make_scraper()
        output_dir = Path.cwd() / "output" / "test_parcerias_descontinuadas_unit"
        output_dir.mkdir(parents=True, exist_ok=True)
        csv_path = output_dir / "parcerias_descontinuadas_latest.csv"
        normalized_path = output_dir / "parcerias_descontinuadas_normalizado_latest.csv"
        if csv_path.exists():
            csv_path.unlink()
        if normalized_path.exists():
            normalized_path.unlink()
        scraper.settings = Mock(output_dir=str(output_dir))

        try:
            written_path = scraper._save_descontinuadas_records_csv(
                [
                    {
                        "processo": " 60093.000214/2016-91 ",
                        "anotacoes": " TIPO: ACORDO\n\n STATUS: Nao Realizado ",
                    }
                ]
            )

            self.assertEqual(written_path, csv_path)
            self.assertTrue(normalized_path.exists())
            with csv_path.open(encoding="utf-8-sig", newline="") as file:
                rows = list(csv.DictReader(file))
        finally:
            if csv_path.exists():
                csv_path.unlink()
            if normalized_path.exists():
                normalized_path.unlink()

        self.assertEqual(list(rows[0].keys()), ["processo", "anotacoes"])
        self.assertEqual(rows[0]["processo"], "60093.000214/2016-91")
        self.assertEqual(rows[0]["anotacoes"], "TIPO: ACORDO\nSTATUS: Nao Realizado")


if __name__ == "__main__":
    unittest.main()
