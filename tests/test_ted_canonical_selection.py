from __future__ import annotations

import json
import copy
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from app.services.pipeline_states import AccessState, DiscoveryState, ExtractionState, OpeningState
from app.services.ted_normalizer import (
    apply_ted_canonical_selection, build_normalized_record, build_ted_v2_record, export_normalized_csv,
)
from app.config import Settings


class TEDCanonicalSelectionCharacterizationTests(unittest.TestCase):
    def test_legacy_export_filters_work_plan_and_keeps_its_evidence(self) -> None:
        payload = self._instrument_payload("plan")
        payload["snapshot"]["text"] = (
            "PLANO DE TRABALHO DO TERMO DE EXECUÇÃO DESCENTRALIZADA Nº 01/2026\nOBJETO: cooperação."
        )
        with tempfile.TemporaryDirectory() as tmp:
            output_dir = Path(tmp)
            source = output_dir / "plan.json"
            source.write_text(json.dumps(payload), encoding="utf-8")
            records = [{"publication_status": "published_gold", "json_path": "plan.json"}]
            for dual_write in (False, True):
                with self.subTest(dual_write=dual_write), patch(
                    "app.services.ted_normalizer.get_settings",
                    return_value=SimpleNamespace(v2_dual_write=dual_write),
                ):
                    result = export_normalized_csv(output_dir, records=records)
                    self.assertEqual(0, result["records"])
                    self.assertIn("cooper", result["diagnostics_path"].read_text(encoding="utf-8-sig"))
            sidecar = json.loads(result["v2_path"].read_text(encoding="utf-8"))
            candidate = sidecar["records"][0]
            self.assertEqual("ted.work_plan", candidate["semantic_state"]["resolved_function"])
            self.assertEqual("retained_silver", candidate["legacy_publication_status"])
            self.assertEqual("plan.json", candidate["legacy_json_name"])
            self.assertFalse(candidate["ted_canonical_candidate"]["eligible"])
            self.assertEqual(payload, json.loads(source.read_text(encoding="utf-8")))

    def test_reused_snapshot_path_does_not_replace_the_tracking_identity(self) -> None:
        payload = self._instrument_payload("instrument")
        payload["collection"]["candidate_id"] = None
        process = payload["processo"]
        with tempfile.TemporaryDirectory() as tmp:
            output_dir = Path(tmp)
            source = output_dir / "shared.json"
            source.write_text(json.dumps(payload), encoding="utf-8")
            records = [
                {"processo": process, "document_id": "document-ata", "publication_status": "retained_silver", "json_path": "shared.json"},
                {"processo": process, "document_id": "document-instrument", "publication_status": "published_gold", "json_path": "shared.json"},
            ]
            original_records = copy.deepcopy(records)
            with patch(
                "app.services.ted_normalizer.get_settings",
                return_value=SimpleNamespace(v2_dual_write=True),
            ):
                result = export_normalized_csv(output_dir, records=records)
            sidecar = json.loads(result["v2_path"].read_text(encoding="utf-8"))
            self.assertEqual(1, result["records"])
            self.assertEqual(1, len(sidecar["records"]))
            winner = sidecar["records"][0]
            self.assertEqual("document-instrument", winner["canonical_decision"]["winner_identity"]["document_id"])
            self.assertIsNone(winner["canonical_decision"]["winner_candidate_id"])
            self.assertEqual("shared.json", winner["legacy_json_name"])
            self.assertEqual(original_records, records)
            self.assertEqual(payload, json.loads(source.read_text(encoding="utf-8")))

    def test_instrument_below_quality_floor_is_distinct_from_semantic_rejection(self) -> None:
        payload = self._instrument_payload("test")
        candidates = []
        for text in (
            "TERMO DE EXECUÇÃO DESCENTRALIZADA\nCLÁUSULA PRIMEIRA — DAS OBRIGAÇÕES\nExecutar a atividade.",
            "Ofício que encaminha o Termo de Execução Descentralizada para avaliação.",
        ):
            payload["snapshot"].update(title="Documento", text=text)
            row, diagnostics = build_normalized_record(payload, "synthetic.json")
            candidates.append(build_ted_v2_record(row, payload, diagnostics))

        instrument, reference = apply_ted_canonical_selection(candidates)

        self.assertEqual("ted.instrument", instrument["semantic_state"]["resolved_function"])
        self.assertEqual({"eligible": True, "score": 1.0}, instrument["ted_canonical_candidate"])
        self.assertEqual("canonical.unresolved.below_threshold", instrument["canonical_decision"]["reason"])
        self.assertEqual("BLOCKED", instrument["document_gold_decision"]["semantic_state"]["publication"])
        self.assertFalse(reference["ted_canonical_candidate"]["eligible"])
        self.assertIn("document_gold.ineligible.function", reference["document_gold_decision"]["reason_codes"])

    def test_equal_eligible_candidates_abstain_instead_of_remaining_multiple_gold(self) -> None:
        output_dir = Path(__file__).resolve().parent / "_tmp_ted_canonical_characterization"
        output_dir.mkdir(parents=True, exist_ok=True)
        try:
            records = []
            for candidate_id in ("candidate-a", "candidate-b"):
                source = output_dir / f"{candidate_id}.json"
                source.write_text(json.dumps(self._instrument_payload(candidate_id)), encoding="utf-8")
                records.append({"publication_status": "published_gold", "json_path": str(source)})

            with patch(
                "app.services.ted_normalizer.get_settings",
                return_value=SimpleNamespace(v2_dual_write=True),
            ):
                result = export_normalized_csv(output_dir, records=records)

            sidecar = json.loads(result["v2_path"].read_text(encoding="utf-8"))
            self.assertEqual(2, result["records"])
            self.assertEqual(
                ["TIE", "TIE"],
                [item["semantic_state"]["canonical"] for item in sidecar["records"]],
            )
            self.assertTrue(all(
                item["document_gold_decision"]["semantic_state"]["publication"] == "BLOCKED"
                for item in sidecar["records"]
            ))
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)

    def test_v2_considers_silver_candidate_without_adding_it_to_legacy_csv(self) -> None:
        output_dir = Path(__file__).resolve().parent / "_tmp_ted_canonical_silver"
        output_dir.mkdir(parents=True, exist_ok=True)
        try:
            source = output_dir / "silver.json"
            source.write_text(json.dumps(self._instrument_payload("silver-candidate")), encoding="utf-8")
            records = [{"publication_status": "retained_silver", "json_path": str(source)}]
            with patch(
                "app.services.ted_normalizer.get_settings",
                return_value=SimpleNamespace(
                    v2_dual_write=True,
                    ted_canonical_minimum_score=2,
                    ted_canonical_minimum_margin=1,
                ),
            ):
                result = export_normalized_csv(output_dir, records=records)

            sidecar = json.loads(result["v2_path"].read_text(encoding="utf-8"))
            self.assertEqual(0, result["records"])
            self.assertEqual(1, len(sidecar["records"]))
            self.assertEqual("retained_silver", sidecar["records"][0]["legacy_publication_status"])
            self.assertEqual("SELECTED", sidecar["records"][0]["semantic_state"]["canonical"])
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)

    @staticmethod
    def _instrument_payload(candidate_id: str) -> dict:
        return {
            "processo": "test-only:process-1",
            "documento": f"document-{candidate_id}",
            "collection": {
                "found": True,
                "candidate_id": candidate_id,
                "document_id": f"document-{candidate_id}",
                "acquisition_state": {
                    "discovery": DiscoveryState.FOUND.value,
                    "opening": OpeningState.OPENED.value,
                    "access": AccessState.ACCESSIBLE.value,
                    "extraction": ExtractionState.EXTRACTED.value,
                },
            },
            "snapshot": {
                "title": "TED 01/2026",
                "text": "Termo de Execucao Descentralizada. Objeto: cooperacao. Valor global.",
                "tables": [],
            },
            "analysis": {"publication_status": "published_gold"},
        }


class TEDCanonicalSelectionMatrixTests(unittest.TestCase):
    def test_threshold_and_margin_are_explicit_runtime_settings(self) -> None:
        settings = Settings(
            TED_CANONICAL_MINIMUM_SCORE=2.5,
            TED_CANONICAL_MINIMUM_MARGIN=0.5,
        )
        self.assertEqual(2.5, settings.ted_canonical_minimum_score)
        self.assertEqual(0.5, settings.ted_canonical_minimum_margin)

    def test_zero_candidates_and_all_ineligible_have_zero_winners(self) -> None:
        self.assertEqual([], apply_ted_canonical_selection([]))
        selected = apply_ted_canonical_selection([
            self.record("P1", "related", quality="high", eligible=False),
            self.record("P1", "meeting", quality="high", eligible=False),
        ])
        self.assertEqual(0, self.winner_count(selected, "P1"))
        self.assertTrue(all(item["semantic_state"]["canonical"] == "INELIGIBLE" for item in selected))

    def test_one_clear_candidate_wins_but_one_below_floor_abstains(self) -> None:
        winner = apply_ted_canonical_selection([self.record("P1", "A", quality="medium")])
        below = apply_ted_canonical_selection([self.record("P1", "A", quality="low")])
        self.assertEqual(1, self.winner_count(winner, "P1"))
        self.assertEqual("canonical.selected", winner[0]["canonical_decision"]["reason"])
        self.assertEqual(0, self.winner_count(below, "P1"))
        self.assertEqual("canonical.unresolved.below_threshold", below[0]["canonical_decision"]["reason"])

    def test_clear_winner_margin_insufficient_and_tie(self) -> None:
        candidates = [self.record("P1", "A", quality="high"), self.record("P1", "B", quality="medium")]
        clear = apply_ted_canonical_selection(copy.deepcopy(candidates), threshold=2, min_margin=1)
        close = apply_ted_canonical_selection(copy.deepcopy(candidates), threshold=2, min_margin=2)
        tied = apply_ted_canonical_selection([
            self.record("P1", "A", quality="high"), self.record("P1", "B", quality="high")
        ])
        self.assertEqual(1, self.winner_count(clear, "P1"))
        self.assertEqual(0, self.winner_count(close, "P1"))
        self.assertEqual("canonical.unresolved.insufficient_margin", close[0]["canonical_decision"]["reason"])
        self.assertEqual(0, self.winner_count(tied, "P1"))
        self.assertTrue(all(item["semantic_state"]["canonical"] == "TIE" for item in tied))

    def test_high_scoring_ineligible_candidate_never_competes(self) -> None:
        selected = apply_ted_canonical_selection([
            self.record("P1", "related", quality="high", eligible=False),
            self.record("P1", "instrument", quality="medium"),
        ])
        self.assertEqual("INELIGIBLE", selected[0]["semantic_state"]["canonical"])
        self.assertEqual("SELECTED", selected[1]["semantic_state"]["canonical"])

    def test_processes_are_independent_and_missing_process_does_not_collapse(self) -> None:
        selected = apply_ted_canonical_selection([
            self.record("P1", "A", quality="medium"),
            self.record("P2", "B", quality="high"),
            self.record("", "C", quality="high"),
            self.record("", "D", quality="high"),
            self.record("P3", "", quality="high"),
        ])
        self.assertEqual(1, self.winner_count(selected, "P1"))
        self.assertEqual(1, self.winner_count(selected, "P2"))
        self.assertTrue(all(item["semantic_state"]["canonical"] == "UNRESOLVED" for item in selected[2:]))

    def test_cardinality_and_order_independence(self) -> None:
        candidates = [
            self.record("P1", "A", quality="high"),
            self.record("P1", "B", quality="medium"),
            self.record("P2", "C", quality="high"),
            self.record("P2", "D", quality="high"),
        ]
        forward = apply_ted_canonical_selection(copy.deepcopy(candidates))
        reverse = apply_ted_canonical_selection(list(reversed(copy.deepcopy(candidates))))
        for process_id in ("P1", "P2"):
            self.assertIn(self.winner_count(forward, process_id), (0, 1))
            self.assertLessEqual(self.winner_count(forward, process_id), 1)
        forward_outcomes = sorted(
            (item["identity"]["candidate_id"], item["semantic_state"]["canonical"]) for item in forward
        )
        reverse_outcomes = sorted(
            (item["identity"]["candidate_id"], item["semantic_state"]["canonical"]) for item in reverse
        )
        self.assertEqual(forward_outcomes, reverse_outcomes)

    def test_internal_ted_beats_attachment_with_same_numeric_id(self):
        internal = self.record("P1", "", quality="high")
        internal["identity"].update(document_id="123", candidate_id=None)
        attachment = self.record("P1", "123", quality="medium")
        selected = apply_ted_canonical_selection([internal, attachment])
        self.assertEqual(["SELECTED", "UNRESOLVED"], [r["semantic_state"]["canonical"] for r in selected])
        decision = selected[0]["canonical_decision"]
        self.assertIsNone(decision["winner_candidate_id"])
        self.assertEqual("123", decision["winner_identity"]["document_id"])

    def test_repeated_internal_ted_is_not_a_runner_up_or_winner(self):
        internal = self.record("P1", "", quality="high")
        internal["identity"].update(document_id="123", candidate_id=None)
        rows = apply_ted_canonical_selection([internal, copy.deepcopy(internal), self.record("P1", "A", quality="medium")])
        self.assertEqual(["UNRESOLVED", "UNRESOLVED", "SELECTED"], [r["semantic_state"]["canonical"] for r in rows])
        self.assertTrue(all(not r["ted_canonical_candidate"]["eligible"] for r in rows[:2]))
        for row in rows[:2]:
            self.assertIn("canonical.ineligible.duplicate_identity", row["document_gold_decision"]["reason_codes"])
            self.assertEqual("BLOCKED", row["document_gold_decision"]["semantic_state"]["publication"])

    @staticmethod
    def winner_count(records: list[dict], process_id: str) -> int:
        return sum(
            item["identity"]["process_id"] == process_id
            and item["semantic_state"]["canonical"] == "SELECTED"
            for item in records
        )

    @staticmethod
    def record(process_id: str, candidate_id: str, *, quality: str, eligible: bool = True) -> dict:
        function = "INSTRUMENT" if eligible else "INELIGIBLE"
        resolved = "ted.instrument" if eligible else "ted.related"
        canonical = "NOT_EVALUATED" if eligible else "INELIGIBLE"
        publication = "PUBLISHED" if eligible else "BLOCKED"
        semantic = {
            "classification": "CONFIRMED" if eligible else "RELATED",
            "resolved_class": "ted",
            "function": function,
            "resolved_function": resolved,
            "affinity": "NOT_EVALUATED",
            "canonical": canonical,
            "publication": publication,
        }
        identity = {
            "process_id": process_id,
            "document_id": f"D-{candidate_id}" if candidate_id else None,
            "candidate_id": candidate_id,
            "source_url": None,
        }
        return {
            "identity": identity,
            "semantic_state": dict(semantic),
            "document_gold_decision": {
                "identity": identity,
                "semantic_state": dict(semantic),
                "reason_codes": ["document_gold.eligible.verifiable_content"] if eligible else ["document_gold.ineligible.function"],
            },
            "quality_status_v2": quality,
        }


if __name__ == "__main__":
    unittest.main()
