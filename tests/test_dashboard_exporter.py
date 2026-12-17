from __future__ import annotations

import csv
import json
import shutil
import sys
import unittest
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from app.services.dashboard_exporter import export_dashboard_ready_csv


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, object]]) -> None:
    with path.open("w", encoding="utf-8-sig", newline="") as file_obj:
        writer = csv.DictWriter(file_obj, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def _write_json(path: Path, payload: dict[str, object]) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


class DashboardExporterTests(unittest.TestCase):
    def _workspace(self) -> Path:
        path = Path.cwd() / "tests" / f"_tmp_dashboard_provenance_{uuid4().hex}"
        path.mkdir()
        self.addCleanup(shutil.rmtree, path)
        return path

    def _csv(self, root: Path, name: str, *rows: dict) -> None:
        _write_csv(root / name, list(dict.fromkeys(key for row in rows for key in row)), list(rows))

    def _dashboard(self, root: Path) -> dict:
        result = export_dashboard_ready_csv(root)
        with result["v2_path"].open(encoding="utf-8-sig", newline="") as stream:
            return {row["processo"]: row for row in csv.DictReader(stream)}

    def test_material_sources_are_bound_to_winners_and_equal_values_keep_distinct_documents(self) -> None:
        from app.services import act_normalizer, pt_normalizer
        from app.services.artifact_references import prepare_artifact_tree

        root = self._workspace()
        process = "60090.000001/2026-00"
        no_act = "60090.000002/2026-00"
        missing_evidence = "60090.000003/2026-00"
        path = root / "candidates" / "act.json"
        path.parent.mkdir()
        preview = {"processo": process, "parceiro": "Instituto Sintético", "objeto": "Objeto exclusivo da prévia", "vigencia": "60 meses"}
        self._csv(root, "parcerias_vigentes_latest.csv", preview, {**preview, "processo": no_act},
                  {"processo": missing_evidence})
        act = {
            "processo": process, "document_id": "111",
            "snapshot": {
                "title": "SEI - 111 - Acordo de Cooperacao Tecnica 1/2026", "extraction_mode": "html_dom",
                "text": "ACORDO DE COOPERACAO TECNICA No 1/2026 QUE ENTRE SI CELEBRAM A UNIAO, "
                        "REPRESENTADA PELO MINISTERIO DA DEFESA, POR INTERMEDIO DO CENSIPAM, "
                        "E O INSTITUTO SINTETICO.\nCLAUSULA PRIMEIRA - DO OBJETO\nO objeto e a pesquisa conjunta.\n"
                        "Documento assinado eletronicamente por Pessoa A, em 15/03/2024.\n"
                        "Documento assinado eletronicamente por Pessoa B, em 16/03/2024.",
            },
        }
        _write_json(path, act)
        act_row = act_normalizer.build_normalized_record(act, path)
        gold = {"publication_status": "published_gold", "validation_status": "valid_for_requested_type"}
        self._csv(root, "act_classificacao_latest.csv", {
            **gold, "processo": process, "numero_acordo": act_row["numero_acordo"],
            "datas_assinatura": act_row["datas_assinatura"], "candidate_json_path": str(path), "json_path": str(path),
        }, {**gold, "processo": missing_evidence, "numero_acordo": "1/2026", "json_path": str(path)})
        pt_path = root / "pt.json"
        pt = {
            "processo": process, "candidate_id": "222", "document_id": "333",
            "snapshot": {"text": "PLANO DE TRABALHO", "tables": [
                {"rows": [["PARTÍCIPE 2"], ["Unidade:", "Instituto Sintético"]]},
            ]},
        }
        _write_json(pt_path, pt)
        pt_row = pt_normalizer.build_normalized_record(pt, preview, pt_path)
        self._csv(root, "pt_auditoria_latest.csv", {
            "processo": process, "json_path": str(pt_path), "publication_status": "retained_silver",
            "parceiro": pt_row["parceiro"], "field_source_parceiro": pt_row["field_source_parceiro"],
            "data_assinatura": "2024-04-01",
        })
        rows = self._dashboard(root)
        first = rows[process]
        self.assertEqual(first["act_gold"], "True")
        self.assertEqual(first["pt_gold"], "False")
        self.assertEqual(first["best_vigencia_source"], "preview_fallback")
        self.assertEqual(rows[no_act]["best_vigencia_source"], "preview_fallback")
        self.assertEqual(first["best_objeto"], preview["objeto"])
        self.assertEqual(first["best_objeto_source"], "preview_fallback")
        self.assertEqual(first["best_numero_acordo"], "1/2026")
        numero = json.loads(first["v2_numero_resolution"])["selected"]
        self.assertEqual(numero["source"], "act_gold")
        self.assertEqual(numero["source_record"]["source_document"]["document_id"], "111")
        principal = json.loads(first["v2_primary_document_identity"])
        self.assertEqual(principal["source_record"]["source_document"]["document_id"], "111")
        partner = json.loads(first["v2_parceiro_resolution"])
        self.assertEqual(partner["state"], "PRESENT")
        self.assertEqual(partner["selected"]["source"], "pt_silver_structured")
        self.assertEqual(partner["alternatives"][0]["source"], "preview_fallback")
        self.assertEqual(partner["selected"]["value"], partner["alternatives"][0]["value"])
        table, = [e for e in partner["selected"]["fields"]["parceiro"]["evidences"] if e["origin"] == "table"]
        self.assertEqual(table["source_document"]["candidate_id"], "222")
        self.assertEqual(table["location"]["source_path"], "pt.json")
        signature_audit = json.loads(first["v2_data_assinatura_resolution"])
        signature = signature_audit["selected"]
        self.assertEqual(first["best_data_assinatura"], "")
        self.assertEqual(first["best_datas_assinatura"], "2024-03-15 | 2024-03-16")
        self.assertNotIn("data", signature["transformations"])
        self.assertEqual(signature["input_components"]["datas"], ["datas_assinatura"])
        self.assertEqual(signature_audit["alternatives"][0]["value"], ["2024-04-01", "2024-04-01"])
        self.assertEqual({e["origin"] for e in signature["fields"]["datas_assinatura"]["evidences"]}, {"text"})
        self.assertEqual(len(signature["fields"]["datas_assinatura"]["evidences"]), 2)
        unknown = json.loads(rows[missing_evidence]["v2_numero_resolution"])["selected"]
        self.assertEqual(unknown["value"], "1/2026")
        self.assertEqual(unknown["provenance_status"], "unverifiable")
        self.assertIsNone(unknown["source_record"]["source_document"])
        self.assertIsNone(unknown["source_record"]["source_artifact"])

        prepare_artifact_tree(root)
        relocated = root / "relocated"
        relocated.mkdir()
        for item in root.iterdir():
            if item == relocated:
                continue
            if item.is_dir():
                shutil.copytree(item, relocated / item.name)
            else:
                shutil.copy2(item, relocated / item.name)
        self.assertEqual(prepare_artifact_tree(relocated)["updated_files"], 0)
        moved = self._dashboard(relocated)[process]
        self.assertEqual(json.loads(moved["v2_parceiro_resolution"]), partner)

    def test_act_period_keeps_its_calculation_inputs_and_ignores_coincident_v2_complement(self) -> None:
        from app.services import act_normalizer
        from app.services.gold_contracts import EvidenceLocation, FieldEvidence, SourceKind
        from app.services.normalization_contract import DocumentIdentity

        root = self._workspace()
        (root / "v2").mkdir()
        process = "60090.000001/2026-00"
        path = root / "act.json"
        payload = {"processo": process, "document_id": "111", "snapshot": {
            "title": "SEI - 111 - Acordo de Cooperacao Tecnica 1/2026", "extraction_mode": "html_dom",
            "text": "ACORDO DE COOPERACAO TECNICA No 1/2026 QUE ENTRE SI CELEBRAM A UNIAO, "
                    "REPRESENTADA PELO MINISTERIO DA DEFESA, POR INTERMEDIO DO CENSIPAM, E O INSTITUTO SINTETICO.\n"
                    "CLAUSULA PRIMEIRA - DO OBJETO\nO objeto e a pesquisa conjunta.\n"
                    "CLAUSULA NONA - DO PRAZO E VIGENCIA\nO prazo de vigencia e de 5 anos a partir da data da ultima assinatura.\n"
                    "Documento assinado eletronicamente por Pessoa A, em 15/03/2024.\n"
                    "Documento assinado eletronicamente por Pessoa B, em 16/03/2024.",
        }}
        _write_json(path, payload)
        _write_json(root / "extrato.json", {"processo": process, "document_id": "444"})
        act = act_normalizer.build_normalized_record(payload, path)
        record = act_normalizer.build_act_v2_record(act, payload, source_path=path.name,
                                                    identity=DocumentIdentity(process, "111"))
        for field in record["fields"]:
            if field["field_name"] in {"vigencia_inicio", "vigencia_fim"}:
                field["evidences"] = [FieldEvidence(
                    field["field_name"], DocumentIdentity(process, "444"), SourceKind.RELATED_DOCUMENT,
                    rule_id="act.vigencia.related_publication", location=EvidenceLocation(source_path="extrato.json"),
                ).to_dict()]
        _write_json(root / "v2" / "act_normalizado.v2.json", {"records": [record]})
        self._csv(root, "parcerias_vigentes_latest.csv", {"processo": process, "vigencia": "60 meses"})
        columns = ("processo", "data_inicio_vigencia", "data_fim_vigencia", "vigencia_rule_anchor")
        self._csv(root, "act_classificacao_latest.csv", {
            **{name: act[name] for name in columns}, "publication_status": "published_gold", "json_path": path.name,
        })
        row = self._dashboard(root)[process]
        self.assertEqual(row["best_vigencia_inicio"], "2024-03-16")
        self.assertEqual(row["best_vigencia_fim"], "2029-03-15")
        period = json.loads(row["v2_vigencia_resolution"])
        self.assertEqual(period["source"], "act_gold")
        observations = period["selected"]["fields"]["data_fim_vigencia"]["evidences"]
        self.assertEqual({evidence["source_kind"] for evidence in observations}, {"derived", "document"})
        self.assertEqual({evidence["source_document"]["document_id"] for evidence in observations}, {"111"})
        self.assertEqual({evidence["raw_evidence"] for evidence in observations if evidence["origin"] == "text"},
                         {"15/03/2024", "16/03/2024"})
        related, = period["selected"]["related_v2_fields"]["vigencia_fim"]["evidences"]
        self.assertEqual(related["source_document"]["document_id"], "444")

    def test_authorized_act_publication_supplies_both_limits_before_pt_fallback(self) -> None:
        from app.services import act_normalizer
        from app.services.act_field_consolidation import consolidate_act_fields
        from app.services.gold_contracts import EvidenceLocation, FieldEvidence, SourceKind
        from app.services.normalization_contract import DocumentIdentity

        root = self._workspace()
        (root / "v2").mkdir()
        process = "60090.000001/2026-00"
        other_process = "60090.000002/2026-00"
        act_id = DocumentIdentity(process, "111")
        extract_id = DocumentIdentity(process, "222")
        clause = "O prazo de vigência deste Acordo é de 3 anos a partir da sua publicação no Diário Oficial da União."
        _write_json(root / "act.json", {"processo": process, "document_id": "111"})
        _write_json(root / "extract.json", {"processo": process, "document_id": "222"})

        def present(name, value, raw, identity, path):
            evidence = FieldEvidence(name, identity, SourceKind.DOCUMENT, raw_evidence=raw,
                                     location=EvidenceLocation(source_path=path), rule_id=f"test.{name}")
            return {"field_name": name, "state": "PRESENT", "value": value, "evidences": [evidence.to_dict()]}

        semantic = {"classification": "CONFIRMED", "function": "INSTRUMENT", "affinity": "MATCHED",
                    "canonical": "SELECTED", "publication": "PUBLISHED", "resolved_function": "act.instrument"}
        act = {"identity": act_id.to_dict(), "semantic_state": semantic,
               "fields": [present("vigencia_raw", clause, clause, act_id, "act.json"),
                          {"field_name": "data_publicacao", "state": "ABSENT", "value": None, "evidences": []}]}
        extract = {"identity": extract_id.to_dict(), "semantic_state": {
            **semantic, "classification": "RELATED", "function": "RELATED", "canonical": "NOT_EVALUATED",
            "publication": "RETAINED", "resolved_function": "act.extract",
        },
                   "fields": [present("data_publicacao", "2024-09-04", "04/09/2024", extract_id, "extract.json")]}
        records = consolidate_act_fields([act, extract], vigencia_resolver=act_normalizer.resolve_act_vigencia)
        _write_json(root / "v2" / "act_normalizado.v2.json", {"records": records})
        self._csv(root, "parcerias_vigentes_latest.csv", {"processo": process, "vigencia": "36 meses"},
                  {"processo": other_process, "vigencia": "36 meses"})
        self._csv(root, "act_classificacao_latest.csv", {"processo": process, "json_path": "act.json", "publication_status": "published_gold"},
                  {"processo": other_process, "json_path": "act.json", "publication_status": "published_gold"})
        pt = {"processo": process, "publication_status": "retained_silver",
              "vigencia_inicio": "2024-08-01", "vigencia_fim": "2027-07-31"}
        self._csv(root, "pt_auditoria_latest.csv", pt)

        rows = self._dashboard(root)
        row = rows[process]
        self.assertEqual((row["best_vigencia_inicio"], row["best_vigencia_fim"]), ("2024-09-04", "2027-09-03"))
        self.assertEqual(row["act_data_inicio_vigencia"], "")
        self.assertEqual(row["documento_principal_tipo"], "ACT")
        self.assertEqual(rows[other_process]["best_vigencia_source"], "preview_fallback")
        resolution = json.loads(row["v2_vigencia_resolution"])
        self.assertEqual((resolution["source"], resolution["confidence"]), ("act_gold", "high"))
        selected = resolution["selected"]
        self.assertEqual(selected["provenance_status"], "verified")
        self.assertEqual(selected["source_record"]["source_path"], "v2/act_normalizado.v2.json")
        for name in ("vigencia_inicio", "vigencia_fim"):
            observations = selected["fields"][name]["evidences"]
            self.assertEqual({e["source_document"]["document_id"] for e in observations}, {"111", "222"})
        self.assertEqual(resolution["alternatives"][0]["source"], "pt_silver_structured")
        self.assertEqual(resolution["alternatives"][0]["value"][:2], [pt["vigencia_inicio"], pt["vigencia_fim"]])

        # Incompatible anchors and missing captures each make the entire pair ineligible.
        end_field = next(field for field in records[0]["fields"] if field["field_name"] == "vigencia_fim")
        end_publication = next(e for e in end_field["evidences"] if e["source_kind"] == "related_document")
        end_publication["raw_evidence"] = "05/09/2024"
        _write_json(root / "v2" / "act_normalizado.v2.json", {"records": records})
        row = self._dashboard(root)[process]
        self.assertEqual(row["best_vigencia_source"], "pt_silver_structured")
        end_publication["raw_evidence"] = "04/09/2024"
        _write_json(root / "v2" / "act_normalizado.v2.json", {"records": records})
        (root / "extract.json").unlink()
        row = self._dashboard(root)[process]
        self.assertEqual(row["best_vigencia_source"], "pt_silver_structured")
        self.assertEqual((row["best_vigencia_inicio"], row["best_vigencia_fim"]), (pt["vigencia_inicio"], pt["vigencia_fim"]))

    def test_signature_abstention_preserves_equivalent_observations_without_a_new_conflict(self) -> None:
        from app.services.dashboard_exporter import _best_data_assinatura

        dates = "2024-03-15 | 2024-03-16"
        act = {"data_assinatura": "2024-03-16", "datas_assinatura": dates}
        pt = {"datas_assinatura": dates}
        result = _best_data_assinatura(pt, act, {}, act_gold=True, pt_gold=False, memorando_gold=False)
        self.assertEqual((result["data"], result["datas"], result["source"]), ("2024-03-16", dates, "act_gold"))
        self.assertEqual(result["conflicts"], ())
        self.assertEqual(result["resolution"].considered[1].value, ("", dates))

        pt["data_assinatura"] = "2024-03-15"
        result = _best_data_assinatura(pt, act, {}, act_gold=True, pt_gold=False, memorando_gold=False)
        self.assertEqual(result["conflicts"], (("2024-03-15", dates),))

    def test_preview_scalar_carried_by_tied_pt_rows_is_deterministic(self) -> None:
        root = self._workspace()
        process = "60090.000001/2026-00"
        preview = {"processo": process, "parceiro": "Instituto Sintético"}
        self._csv(root, "parcerias_vigentes_latest.csv", preview)
        candidates = []
        for document in ("111", "222"):
            path = root / f"pt-{document}.json"
            _write_json(path, {"processo": process, "document_id": document})
            candidates.append({**preview, "json_path": path.name, "publication_status": "retained_silver",
                               "field_source_parceiro": "preview"})
        csv_name = "pt_auditoria_latest.csv"
        self._csv(root, csv_name, *candidates)
        before = json.loads(self._dashboard(root)[process]["v2_parceiro_resolution"])
        self._csv(root, csv_name, *reversed(candidates))
        after = json.loads(self._dashboard(root)[process]["v2_parceiro_resolution"])
        self.assertEqual(before, after)
        self.assertEqual(after["selected"]["function"], "pt.work_plan")
        self.assertEqual(after["selected"]["source_record"]["source_path"], "parcerias_vigentes_latest.csv")
        self.assertEqual(after["selected"]["selection_input"]["source_path"], csv_name)
        evidence, = after["selected"]["fields"]["parceiro"]["evidences"]
        self.assertIsNone(evidence["source_document"])

    def test_ted_value_origin_records_the_payload_branch_without_inventing_a_document_source(self) -> None:
        root = self._workspace()
        process = "60090.000001/2026-00"
        path = root / "ted.json"
        _write_json(path, {"processo": process, "snapshot": {"api_payload": {"objeto": "Origem externa", "uf": "DF"}}})
        base = {"processo": process, "json_path": path.name, "publication_status": "published_gold",
                "validation_status": "valid_for_requested_type"}
        self._csv(root, "ted_normalizado_latest.csv", base)
        row = self._dashboard(root)[process]
        projection = json.loads(row["v2_projected_fields"])
        evidence, = projection["ted_objeto"]["fields"]["objeto"]["evidences"]
        self.assertEqual(row["ted_objeto"], "Origem externa")
        self.assertEqual(projection["ted_objeto"]["source"], "ted_api_payload")
        self.assertIsNone(evidence["source_document"])
        self.assertEqual(evidence["location"]["section"], "snapshot.api_payload")

        self._csv(root, "ted_normalizado_latest.csv", {**base, "objeto": "Origem normalizada"})
        row = self._dashboard(root)[process]
        projection = json.loads(row["v2_projected_fields"])
        self.assertEqual(row["ted_objeto"], "Origem normalizada")
        self.assertEqual(row["ted_uf"], "")
        self.assertEqual(projection["ted_objeto"]["source"], "ted_gold")
        self.assertEqual(projection["ted_objeto"]["provenance_status"], "incomplete")
        self.assertEqual(projection["ted_uf"]["provenance_status"], "absent")

    def test_silver_act_period_label_preserves_value_and_tracks_the_actual_candidate(self) -> None:
        from app.services.dashboard_exporter import _best_vigencia

        act = {
            "publication_status": "retained_silver",
            "data_inicio_vigencia": "2021-12-21",
            "vigencia_inicio": "2021-12-20",
            "data_fim_vigencia": "2026-12-19",
        }
        pt = {"vigencia_inicio": "2022-01-01", "vigencia_fim": "2027-01-01"}
        result = _best_vigencia({"vigencia": "60 meses"}, pt, act, act_gold=False, pt_gold=True)
        self.assertEqual((result["inicio"], result["fim"], result["raw"]), ("", "", "2021-12-20..2026-12-19"))
        self.assertEqual(result["source"], "act_silver")
        self.assertEqual(len(result["conflicts"]), 2)
        self.assertEqual(result["resolution"].winner.evidence["inputs"], {
            "vigencia_inicio": "2021-12-20", "data_fim_vigencia": "2026-12-19",
        })

    def test_pt_field_source_uses_material_preview_provenance(self) -> None:
        from app.services.dashboard_exporter import _best_object, _best_partner, _best_vigencia

        pt_row = {
            "parceiro": "Parceiro da prévia",
            "objeto": "Objeto da prévia",
            "vigencia_inicio": "2026-01-01",
            "vigencia_fim": "2026-12-31",
            "field_source_parceiro": "preview",
            "field_source_objeto": "preview",
            "field_source_vigencia": "preview",
        }
        self.assertEqual(_best_partner({}, pt_row, {}, act_gold=False, pt_gold=True)["source"], "preview_fallback")
        self.assertEqual(_best_object({}, pt_row, {}, act_gold=False, pt_gold=True)["confidence"], "low")
        vigencia = _best_vigencia({}, pt_row, {}, act_gold=False, pt_gold=False)
        self.assertEqual((vigencia["source"], vigencia["confidence"]), ("preview_fallback", "low"))

        legacy = _best_partner({}, {"parceiro": "Estruturado"}, {}, act_gold=False, pt_gold=False)
        self.assertEqual((legacy["source"], legacy["confidence"]), ("pt_silver_structured", "medium"))

    def test_act_gold_rejects_explicit_ambiguous_external_or_ineligible_affinity(self) -> None:
        from app.services.dashboard_exporter import _is_act_gold

        base = {"publication_status": "published_gold", "validation_status": "valid_for_requested_type"}
        self.assertTrue(_is_act_gold(base))
        self.assertTrue(_is_act_gold({**base, "affinity_canonical_eligible": "True", "affinity_status": "matched"}))
        self.assertFalse(_is_act_gold({**base, "affinity_status": "ambiguous"}))
        self.assertFalse(_is_act_gold({**base, "process_alignment_status": "external_reference"}))
        self.assertFalse(_is_act_gold({**base, "affinity_canonical_eligible": "False"}))
        self.assertFalse(_is_act_gold({**base, "validation_status": "related_but_not_requested"}))

    def test_best_numero_preserves_act_and_compares_leading_zero_semantically(self) -> None:
        from app.services.dashboard_exporter import _best_numero

        equivalent = _best_numero({"numero_act": "01/2023"}, {"numero_acordo": "1/2023"}, True)
        self.assertEqual(equivalent["value"], "1/2023")
        self.assertNotIn("warning", equivalent)

        conflict = _best_numero({"numero_act": "02/2023"}, {"numero_acordo": "1/2023"}, True)
        self.assertEqual(conflict["value"], "1/2023")
        self.assertEqual(conflict["source"], "act_gold")
        self.assertIn("numero_acordo_conflict", conflict["warning"])

    def test_ted_universe_exports_normalized_numbers_without_using_act_fields(self) -> None:
        output_dir = Path.cwd() / "tests" / "_tmp_dashboard_exporter_ted_numbers"
        if output_dir.exists():
            shutil.rmtree(output_dir, ignore_errors=True)
        output_dir.mkdir(parents=True, exist_ok=True)

        expected = {
            "60092.000169/2023-12": ("06", "2023"),
            "60090.000840/2025-07": ("04", "2025"),
            "60090.000165/2024-27": ("05", "2024"),
            "60092.000353/2023-54": ("01", "2024"),
            "60093.000180/2022-83": ("01", "2023"),
            "60090.000777/2021-77": ("01", "2021"),
        }
        try:
            _write_csv(
                output_dir / "ted_normalizado_latest.csv",
                ["processo", "numero_ted", "ano_ted", "validation_status", "publication_status", "quality_status", "json_path"],
                [
                    {
                        "processo": processo,
                        "numero_ted": numero,
                        "ano_ted": ano,
                        "validation_status": "valid_for_requested_type",
                        "publication_status": "published_gold",
                        "quality_status": "medium",
                        "json_path": str(output_dir / f"ted_{index}.json"),
                    }
                    for index, (processo, (numero, ano)) in enumerate(expected.items(), start=1)
                ],
            )
            for index in range(1, len(expected) + 1):
                _write_json(output_dir / f"ted_{index}.json", {"snapshot": {}})
            (output_dir / "v2").mkdir()
            _write_json(
                output_dir / "v2" / "ted_normalizado.v2.json",
                {
                    "records": [
                        {
                            "identity": {"process_id": processo},
                            "legacy_json_name": f"ted_{index}.json",
                            "document_gold_decision": {"semantic_state": {"publication": "BLOCKED"}},
                        }
                        for index, processo in enumerate(expected, start=1)
                    ]
                },
            )

            result = export_dashboard_ready_csv(output_dir)
            self.assertEqual(result["records"], 6)

            with (output_dir / "dashboard_ready_latest.csv").open("r", encoding="utf-8-sig", newline="") as file_obj:
                rows = {row["processo"]: row for row in csv.DictReader(file_obj)}
            with (output_dir / "divergence_matrix_latest.csv").open("r", encoding="utf-8-sig", newline="") as file_obj:
                divergence = {row["processo"]: row for row in csv.DictReader(file_obj)}

            for processo, (numero, ano) in expected.items():
                row = rows[processo]
                self.assertEqual(row["source_universe"], "ted_normalizado")
                self.assertEqual(row["ted_numero"], numero)
                self.assertEqual(row["ted_ano"], ano)
                self.assertEqual(row["documento_principal_tipo"], "TED")
                self.assertEqual(row["documento_principal_numero"], f"{numero}/{ano}")
                self.assertEqual(row["act_numero"], "")
                self.assertEqual(row["act_numero_acordo"], "")
                self.assertEqual(row["best_numero_acordo"], "")
                self.assertEqual(row["quality_status"], "low")
                self.assertNotIn("numero_missing", row["normalization_issues"])
                self.assertEqual(divergence[processo]["documento_principal_numero"], f"{numero}/{ano}")
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)

    def test_ted_merge_normalizes_process_key_and_ignores_related_documents(self) -> None:
        output_dir = Path.cwd() / "tests" / "_tmp_dashboard_exporter_ted_keys"
        if output_dir.exists():
            shutil.rmtree(output_dir, ignore_errors=True)
        output_dir.mkdir(parents=True, exist_ok=True)

        try:
            _write_csv(
                output_dir / "parcerias_vigentes_latest.csv",
                ["interno_descricao", "seq", "processo", "parceiro", "vigencia", "numero_act", "objeto"],
                [
                    {
                        "interno_descricao": "PARCERIAS VIGENTES",
                        "seq": "1",
                        "processo": "60090.000453/2017-52",
                        "parceiro": "Parceiro com TED",
                        "vigencia": "60 meses",
                        "numero_act": "1/2017",
                        "objeto": "Objeto preview TED",
                    },
                    {
                        "interno_descricao": "PARCERIAS VIGENTES",
                        "seq": "2",
                        "processo": "60090.000999/2017-52",
                        "parceiro": "Parceiro sem TED",
                        "vigencia": "60 meses",
                        "numero_act": "2/2017",
                        "objeto": "Objeto preview sem TED",
                    },
                    {
                        "interno_descricao": "PARCERIAS VIGENTES",
                        "seq": "3",
                        "processo": "60090.000395/2020-62",
                        "parceiro": "Parceiro relacionado",
                        "vigencia": "60 meses",
                        "numero_act": "3/2020",
                        "objeto": "Objeto preview relacionado",
                    },
                ],
            )

            gold_json_path = output_dir / "termo_execucao_descentralizada_60090.000453_2017-52.json"
            _write_json(
                gold_json_path,
                {
                    "processo": "60090.000453/2017-52",
                    "snapshot": {
                        "api_payload": {
                            "objeto": "Objeto TED gold",
                            "valor_global": "1000.00",
                            "situacao": "Em execucao",
                            "uf": "DF",
                        }
                    },
                },
            )
            related_json_path = output_dir / "termo_execucao_descentralizada_60090.000395_2020-62.json"
            _write_json(related_json_path, {"processo": "60090.000395/2020-62", "snapshot": {"api_payload": {"objeto": "Relacionado"}}})
            _write_csv(
                output_dir / "ted_normalizado_latest.csv",
                [
                    "processo",
                    "documento",
                    "validation_status",
                    "publication_status",
                    "normalization_status",
                    "quality_status",
                    "json_path",
                    "objeto",
                    "valor_global",
                    "situacao",
                    "uf",
                ],
                [
                    {
                        "processo": " 60090000453201752 ",
                        "documento": "123",
                        "validation_status": "valid_for_requested_type",
                        "publication_status": "published_gold",
                        "normalization_status": "parcial_padronizado",
                        "quality_status": "medium",
                        "json_path": str(gold_json_path),
                        "objeto": "Objeto TED gold",
                        "valor_global": "1000.00",
                        "situacao": "Em execucao",
                        "uf": "DF",
                    },
                    {
                        "processo": "60090.000395/2020-62",
                        "documento": "456",
                        "validation_status": "related_but_not_requested",
                        "publication_status": "retained_silver",
                        "normalization_status": "parcial_padronizado",
                        "quality_status": "medium",
                        "json_path": str(related_json_path),
                        "objeto": "Relacionado",
                        "valor_global": "2000.00",
                        "situacao": "Relacionado",
                        "uf": "DF",
                    },
                ],
            )

            result = export_dashboard_ready_csv(output_dir)
            self.assertEqual(result["records"], 3)

            with (output_dir / "dashboard_ready_latest.csv").open("r", encoding="utf-8-sig", newline="") as file_obj:
                rows = list(csv.DictReader(file_obj))

            matched = next(row for row in rows if row["processo"] == "60090.000453/2017-52")
            self.assertEqual(matched["ted_gold"], "True")
            self.assertEqual(matched["ted_quality"], "medium")
            self.assertEqual(matched["ted_objeto"], "Objeto TED gold")

            missing = next(row for row in rows if row["processo"] == "60090.000999/2017-52")
            self.assertEqual(missing["ted_gold"], "False")
            self.assertEqual(missing["ted_quality"], "not_found")

            related = next(row for row in rows if row["processo"] == "60090.000395/2020-62")
            self.assertEqual(related["ted_gold"], "False")
            self.assertEqual(related["ted_quality"], "related_but_not_requested")
            self.assertEqual(related["ted_json_path"], "")
            self.assertIn("ted_ignored=related_but_not_requested", related["normalization_issues"])

            with (output_dir / "divergence_matrix_latest.csv").open("r", encoding="utf-8-sig", newline="") as file_obj:
                divergence_rows = list(csv.DictReader(file_obj))
            divergence_matched = next(row for row in divergence_rows if row["processo"] == "60090.000453/2017-52")
            self.assertEqual(divergence_matched["dashboard_join_key"], "60090.000453/2017-52")
            self.assertEqual(divergence_matched["process_key_valid"], "True")
            self.assertEqual(divergence_matched["ted_gold"], "True")
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)

    def test_export_dashboard_ready_uses_preview_as_base_and_only_gold_for_enrichment(self) -> None:
        output_dir = Path.cwd() / "tests" / "_tmp_dashboard_exporter"
        if output_dir.exists():
            shutil.rmtree(output_dir, ignore_errors=True)
        output_dir.mkdir(parents=True, exist_ok=True)

        try:
            preview_rows = []
            for index in range(1, 23):
                processo = f"60090.0000{index:02d}/2026-{index:02d}"
                preview_rows.append(
                    {
                        "interno_descricao": "PARCERIAS VIGENTES",
                        "seq": str(index),
                        "processo": processo,
                        "parceiro": f"PARCEIRO {index}",
                        "vigencia": "60 meses",
                        "numero_act": f"{index}/2026",
                        "objeto": f"Objeto preview {index}",
                    }
                )
            _write_csv(
                output_dir / "parcerias_vigentes_latest.csv",
                ["interno_descricao", "seq", "processo", "parceiro", "vigencia", "numero_act", "objeto"],
                preview_rows,
            )

            _write_csv(
                output_dir / "pt_auditoria_latest.csv",
                [
                    "processo",
                    "publication_status",
                    "captured_focus_fields",
                    "parceiro",
                    "data_assinatura",
                    "datas_assinatura",
                    "vigencia_raw",
                    "vigencia_inicio",
                    "vigencia_fim",
                    "objeto",
                    "period_source",
                    "period_warning",
                    "json_path",
                ],
                [
                    {
                        "processo": "60090.000001/2026-01",
                        "publication_status": "published_gold",
                        "captured_focus_fields": "6",
                        "parceiro": "PARCEIRO PT 1",
                        "data_assinatura": "2026-01-01",
                        "datas_assinatura": "2026-01-01",
                        "vigencia_raw": "2026-01-01 a 2026-12-31",
                        "vigencia_inicio": "2026-01-01",
                        "vigencia_fim": "2026-12-31",
                        "objeto": "Objeto PT gold",
                        "period_source": "direct_label",
                        "period_warning": "",
                        "json_path": "output/plano_trabalho_60090.000001_2026-01.json",
                    },
                    {
                        "processo": "60090.000002/2026-02",
                        "publication_status": "retained_silver",
                        "captured_focus_fields": "3",
                        "parceiro": "",
                        "data_assinatura": "",
                        "datas_assinatura": "",
                        "vigencia_raw": "",
                        "vigencia_inicio": "",
                        "vigencia_fim": "",
                        "objeto": "",
                        "period_source": "missing_period",
                        "period_warning": "",
                        "json_path": "output/plano_trabalho_60090.000002_2026-02.json",
                    },
                    {
                        "processo": "60090.000005/2026-05",
                        "publication_status": "retained_silver",
                        "captured_focus_fields": "4",
                        "parceiro": "PARCEIRO PT SILVER",
                        "data_assinatura": "2027-02-01",
                        "datas_assinatura": "2027-02-01",
                        "vigencia_raw": "2027-02-01 a 2028-01-31",
                        "vigencia_inicio": "2027-02-01",
                        "vigencia_fim": "2028-01-31",
                        "objeto": "Objeto PT silver",
                        "period_source": "direct_label",
                        "period_warning": "",
                        "json_path": "output/plano_trabalho_60090.000005_2026-05.json",
                    },
                ],
            )

            _write_csv(
                output_dir / "act_classificacao_latest.csv",
                [
                    "processo",
                    "publication_status",
                    "canonical_score",
                    "numero_acordo",
                    "data_assinatura",
                    "datas_assinatura",
                    "data_inicio_vigencia",
                    "data_fim_vigencia",
                    "orgao_convenente",
                    "objeto",
                    "validation_warning",
                    "json_path",
                ],
                [
                    {
                        "processo": "60090.000001/2026-01",
                        "publication_status": "published_gold",
                        "canonical_score": "180",
                        "numero_acordo": "1/2026",
                        "data_assinatura": "2026-01-03",
                        "datas_assinatura": "2026-01-02 | 2026-01-03",
                        "data_inicio_vigencia": "",
                        "data_fim_vigencia": "",
                        "orgao_convenente": "",
                        "objeto": "",
                        "validation_warning": "",
                        "json_path": "output/acordo_cooperacao_tecnica_60090.000001_2026-01.json",
                    },
                    {
                        "processo": "60090.000002/2026-02",
                        "publication_status": "retained_silver",
                        "canonical_score": "120",
                        "numero_acordo": "",
                        "data_assinatura": "",
                        "datas_assinatura": "",
                        "data_inicio_vigencia": "",
                        "data_fim_vigencia": "",
                        "orgao_convenente": "",
                        "objeto": "",
                        "validation_warning": "processo_divergente_documento=99999.999999/2026-99",
                        "json_path": "output/acordo_cooperacao_tecnica_60090.000002_2026-02.json",
                    },
                ],
            )

            _write_csv(
                output_dir / "memorando_normalizado_latest.csv",
                [
                    "captured_at",
                    "requested_type",
                    "processo",
                    "documento",
                    "resolved_document_type",
                    "data_assinatura",
                    "datas_assinatura",
                    "selection_reason",
                    "classification_reason",
                    "validation_status",
                    "publication_status",
                    "snapshot_mode",
                    "json_path",
                ],
                [
                    {
                        "captured_at": "2026-03-30T10:00:00",
                        "requested_type": "memorando",
                        "processo": "60090.000003/2026-03",
                        "documento": "123",
                        "resolved_document_type": "memorando_entendimentos",
                        "data_assinatura": "2026-03-30",
                        "datas_assinatura": "2026-03-29 | 2026-03-30",
                        "selection_reason": "primeiro_resultado_mais_recente",
                        "classification_reason": "cabecalho_memorando",
                        "validation_status": "valid_for_requested_type",
                        "publication_status": "published_gold",
                        "snapshot_mode": "html_dom",
                        "json_path": "output/memorando_entendimentos_60090.000003_2026-03.json",
                    }
                ],
            )

            ted_json_path = output_dir / "termo_execucao_descentralizada_60090.000004_2026-04.json"
            _write_json(
                ted_json_path,
                {
                    "captured_at": "2026-03-30T10:05:00",
                    "document_type": "ted",
                    "processo": "60090.000004/2026-04",
                    "documento": "4",
                    "snapshot": {
                        "extraction_mode": "api",
                        "api_payload": {
                            "numero_processo": "60090000004202604",
                            "objeto": "Execucao descentralizada de atividades",
                            "valor_global": "1500000.00",
                            "situacao": "Em execucao",
                            "uf": "DF",
                            "itens": [],
                        },
                    },
                },
            )
            _write_csv(
                output_dir / "ted_normalizado_latest.csv",
                [
                    "captured_at",
                    "requested_type",
                    "processo",
                    "documento",
                    "resolved_document_type",
                    "selection_reason",
                    "classification_reason",
                    "validation_status",
                    "publication_status",
                    "snapshot_mode",
                    "json_path",
                ],
                [
                    {
                        "captured_at": "2026-03-30T10:05:00",
                        "requested_type": "ted",
                        "processo": "60090.000004/2026-04",
                        "documento": "4",
                        "resolved_document_type": "termo_execucao_descentralizada",
                        "selection_reason": "api_result",
                        "classification_reason": "api_transferegov",
                        "validation_status": "valid_for_requested_type",
                        "publication_status": "published_gold",
                        "snapshot_mode": "api",
                        "json_path": str(ted_json_path),
                    }
                ],
            )

            # Duplicidades operacionais que nao podem contaminar o dataset final.
            _write_csv(
                output_dir / "act_status_execucao_latest.csv",
                ["processo", "found", "publication_status", "doc_class", "classification_reason"],
                [
                    {
                        "processo": "60090.000001/2026-01",
                        "found": True,
                        "publication_status": "retained_silver",
                        "doc_class": "extrato",
                        "classification_reason": "cabecalho_extrato",
                    },
                    {
                        "processo": "60090.000001/2026-01",
                        "found": True,
                        "publication_status": "published_gold",
                        "doc_class": "act_final",
                        "classification_reason": "cabecalho_act_tecnica_contratual",
                    },
                ],
            )
            _write_csv(
                output_dir / "pt_status_execucao_latest.csv",
                ["processo", "found"],
                [
                    {"processo": "60090.000001/2026-01", "found": True},
                    {"processo": "60090.000001/2026-01", "found": True},
                ],
            )
            _write_csv(
                output_dir / "ted_status_execucao_latest.csv",
                ["processo", "selection_reason", "selection_detail"],
                [
                    {
                        "processo": "60090.000002/2026-02",
                        "selection_reason": "skipped_no_instrument_number",
                        "selection_detail": "TED skip: sem numero de instrumento vinculado ao processo",
                    },
                ],
            )
            (output_dir / "v2").mkdir()
            _write_json(
                output_dir / "v2" / "documento_administrativo_normalizado.v2.json",
                {
                    "records": [
                        {
                            "identity": {"process_id": "60090.000003/2026-03"},
                            "legacy_json_name": "memorando_entendimentos_60090.000003_2026-03.json",
                            "document_gold_decision": {"semantic_state": {"publication": "PUBLISHED"}},
                        }
                    ]
                },
            )
            _write_json(
                output_dir / "v2" / "ted_normalizado.v2.json",
                {
                    "records": [
                        {
                            "identity": {"process_id": "60090.000004/2026-04"},
                            "legacy_json_name": ted_json_path.name,
                            "document_gold_decision": {"semantic_state": {"publication": "PUBLISHED"}},
                        }
                    ]
                },
            )

            result = export_dashboard_ready_csv(output_dir)
            self.assertEqual(result["records"], 22)

            dashboard_path = output_dir / "dashboard_ready_latest.csv"
            self.assertTrue(dashboard_path.exists())
            with dashboard_path.open("r", encoding="utf-8-sig", newline="") as file_obj:
                rows = list(csv.DictReader(file_obj))

            self.assertEqual(len(rows), 22)
            v2_path = output_dir / "dashboard_ready_v2_latest.csv"
            self.assertTrue(v2_path.exists())
            with v2_path.open("r", encoding="utf-8-sig", newline="") as file_obj:
                v2_rows = list(csv.DictReader(file_obj))
            self.assertNotIn("v2_primary_document_identity", rows[0])
            self.assertIn("source_path", json.loads(v2_rows[0]["v2_primary_document_identity"]))
            self.assertIn("rule_id", json.loads(v2_rows[0]["v2_parceiro_resolution"]))
            self.assertIn("conflicts", json.loads(v2_rows[0]["v2_objeto_resolution"]))

            row_1 = next(row for row in rows if row["processo"] == "60090.000001/2026-01")
            self.assertEqual(row_1["source_universe"], "parcerias_vigentes")
            self.assertEqual(row_1["act_numero"], "1/2026")
            self.assertEqual(row_1["documento_principal_tipo"], "ACT")
            self.assertEqual(row_1["documento_principal_numero"], "1/2026")
            self.assertEqual(row_1["pt_gold"], "True")
            self.assertEqual(row_1["act_gold"], "True")
            self.assertEqual(row_1["act_numero_acordo"], "1/2026")
            self.assertEqual(row_1["act_data_inicio_vigencia"], "")
            self.assertEqual(row_1["act_orgao_convenente"], "PARCEIRO 1")
            self.assertEqual(row_1["source_act_parceiro"], "preview_fallback")
            self.assertEqual(row_1["act_objeto"], "Objeto preview 1")
            self.assertEqual(row_1["source_act_objeto"], "preview_fallback")
            self.assertEqual(row_1["act_quality"], "gold_partial")
            self.assertEqual(row_1["act_attempts_count"], "2")
            self.assertIn("extrato:cabecalho_extrato(1)", row_1["act_rejection_summary"])
            self.assertEqual(row_1["best_numero_acordo"], "1/2026")
            self.assertEqual(row_1["best_numero_acordo_source"], "act_gold")
            self.assertEqual(row_1["best_parceiro"], "PARCEIRO PT 1")
            self.assertEqual(row_1["best_parceiro_source"], "pt_gold")
            self.assertEqual(row_1["best_vigencia_inicio"], "2026-01-01")
            self.assertEqual(row_1["best_vigencia_fim"], "2026-12-31")
            self.assertEqual(row_1["best_vigencia_source"], "pt_gold")
            self.assertEqual(row_1["act_data_assinatura"], "2026-01-03")
            self.assertEqual(row_1["best_data_assinatura"], "2026-01-03")
            self.assertEqual(row_1["best_datas_assinatura"], "2026-01-02 | 2026-01-03")
            self.assertEqual(row_1["best_data_assinatura_source"], "act_gold")
            self.assertEqual(row_1["best_objeto"], "Objeto PT gold")
            self.assertEqual(row_1["best_objeto_source"], "pt_gold")

            row_2 = next(row for row in rows if row["processo"] == "60090.000002/2026-02")
            self.assertEqual(row_2["act_numero"], "")
            self.assertEqual(row_2["documento_principal_tipo"], "Parceria")
            self.assertEqual(row_2["documento_principal_numero"], "")
            self.assertEqual(row_2["act_gold"], "False")
            self.assertEqual(row_2["act_numero_acordo"], "")
            self.assertEqual(row_2["act_quality"], "silver_only")
            self.assertEqual(row_2["ted_quality"], "skipped_no_instrument_number")
            self.assertEqual(row_2["quality_status"], "low")
            self.assertEqual(row_2["best_numero_acordo"], "2/2026")
            self.assertEqual(row_2["best_numero_acordo_source"], "preview_fallback")
            self.assertEqual(row_2["best_vigencia_inicio"], "")
            self.assertEqual(row_2["best_vigencia_fim"], "")
            self.assertEqual(row_2["best_vigencia_raw"], "60 meses")
            self.assertEqual(row_2["best_vigencia_source"], "preview_fallback")
            self.assertIn("vigencia_sem_data_base", row_2["normalization_issues"])

            row_3 = next(row for row in rows if row["processo"] == "60090.000003/2026-03")
            self.assertEqual(row_3["memorando_gold"], "True")
            self.assertEqual(row_3["memorando_json_path"], "output/memorando_entendimentos_60090.000003_2026-03.json")
            self.assertEqual(row_3["best_data_assinatura"], "2026-03-30")
            self.assertEqual(row_3["best_data_assinatura_source"], "memorando_gold")

            row_4 = next(row for row in rows if row["processo"] == "60090.000004/2026-04")
            self.assertEqual(row_4["source_universe"], "parcerias_vigentes")
            self.assertEqual(row_4["documento_principal_tipo"], "TED")
            self.assertEqual(row_4["ted_gold"], "True")
            self.assertEqual(row_4["ted_json_path"], str(ted_json_path))
            self.assertEqual(row_4["ted_objeto"], "Execucao descentralizada de atividades")
            self.assertEqual(row_4["ted_valor_global"], "1500000.00")
            self.assertEqual(row_4["ted_situacao"], "Em execucao")
            self.assertEqual(row_4["ted_uf"], "DF")
            self.assertEqual(row_4["quality_status"], "medium")

            row_5 = next(row for row in rows if row["processo"] == "60090.000005/2026-05")
            self.assertEqual(row_5["pt_gold"], "False")
            self.assertEqual(row_5["best_parceiro"], "PARCEIRO PT SILVER")
            self.assertEqual(row_5["best_parceiro_source"], "pt_silver_structured")
            self.assertEqual(row_5["best_vigencia_inicio"], "2027-02-01")
            self.assertEqual(row_5["best_vigencia_fim"], "2028-01-31")
            self.assertEqual(row_5["best_vigencia_source"], "pt_silver_structured")
            self.assertEqual(row_5["best_data_assinatura"], "2027-02-01")
            self.assertEqual(row_5["best_data_assinatura_source"], "pt_silver_structured")
            self.assertEqual(row_5["best_objeto"], "Objeto PT silver")
            self.assertEqual(row_5["best_objeto_source"], "pt_silver_structured")

            divergence_path = output_dir / "divergence_matrix_latest.csv"
            self.assertTrue(divergence_path.exists())
            with divergence_path.open("r", encoding="utf-8-sig", newline="") as file_obj:
                divergence_rows = list(csv.DictReader(file_obj))
            self.assertEqual(len(divergence_rows), 22)
            divergence_1 = next(row for row in divergence_rows if row["processo"] == "60090.000001/2026-01")
            self.assertEqual(divergence_1["act_attempts_count"], "2")
            self.assertIn("extrato:cabecalho_extrato(1)", divergence_1["act_rejection_summary"])
            self.assertIn("data_inicio_vigencia", divergence_1["act_missing_fields"])
            self.assertEqual(divergence_1["best_vigencia_source"], "pt_gold")
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
