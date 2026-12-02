from __future__ import annotations

import os
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

os.environ["DEBUG"] = "false"
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from app.rpa.collection_coverage import CollectionCoverage


class CollectionCoverageTests(unittest.TestCase):
    def make_coverage(self):
        coverage = CollectionCoverage(["pt", "act", "memorando", "ted"], ["active", "discontinued", "ted"])
        coverage.inventory_complete = True
        for number, key, families, preview in [
            ("1", "active", ["pt", "act", "memorando"], True),
            ("2", "discontinued", [], True),
            ("3", "ted", ["ted"], False),
        ]:
            coverage.add_block(
                SimpleNamespace(numero_interno=number, descricao=key),
                SimpleNamespace(key=key, collect_preview=preview), True, families,
            )
        return coverage

    def test_complete_run_includes_preview_only_without_document_search(self):
        coverage = self.make_coverage()
        for block in coverage.blocks:
            coverage.begin_block(block["number"])
            block.update(state="processed", preview_rows=(1 if block["families"] else 2) if block["preview_required"] else None)
            if block["families"]:
                block.update(processes_listed=1, processes_visited=1)
            for family in block["families"]:
                coverage.begin_search(family)
                coverage.current_search.update(tree_scanned=True, candidates_found=1)
                coverage.finish_search(True)
        report = coverage.report()
        self.assertEqual(report["status"], "complete")
        self.assertEqual(report["profiles"]["discontinued"]["preview_rows"], 2)
        self.assertEqual(report["profiles"]["discontinued"]["processes_visited"], 0)
        self.assertEqual(len(coverage.searches), 4)

    def test_old_partial_selection_does_not_claim_absence_of_unsearched_documents(self):
        coverage = self.make_coverage()
        for block in coverage.blocks[:2]:
            block.update(selected=False, state="filter_not_matched")
        report = coverage.report()
        self.assertEqual(report["status"], "partial")
        self.assertIn("profile_not_selected:active", report["warnings"])
        self.assertIn("profile_not_selected:discontinued", report["warnings"])
        for key in ["pt", "act", "memorando"]:
            self.assertEqual(report["families"][key]["state"], "not_searched")
            self.assertEqual(report["families"][key]["not_found"], 0)

    def test_search_outcomes_do_not_conflate_missing_documents_with_errors(self):
        coverage = self.make_coverage()
        observations = [
            ({"tree_scanned": True}, False, "not_found"),
            ({"tree_scanned": True, "scan_error": True}, False, "error"),
            ({}, False, "error"),
            ({"tree_scanned": True, "candidates_found": 2}, False, "found_not_collected"),
            ({"tree_scanned": True, "candidates_found": 1}, True, "collected"),
        ]
        for details, result, expected in observations:
            coverage.begin_search("pt")
            coverage.current_search.update(details)
            coverage.finish_search(result)
            self.assertEqual(coverage.searches[-1]["state"], expected)
        family = coverage.report()["families"]["pt"]
        self.assertEqual(family["searches"], 5)
        self.assertEqual(family["not_found"], 1)
        self.assertEqual(family["errors"], 2)
        self.assertEqual(family["candidates_found"], 3)

    def test_disabled_families_are_not_reported_as_missing(self):
        coverage = CollectionCoverage(["pt"], [])
        family = coverage.report()["families"]["ted"]
        self.assertEqual(family["state"], "disabled")
        self.assertEqual(family["not_found"], 0)

    def test_unvisited_processes_and_failed_previews_are_visible(self):
        coverage = self.make_coverage()
        coverage.blocks[0].update(processes_listed=3, processes_visited=1, state="processed")
        coverage.begin_search("pt")
        coverage.finish_search(True)
        report = coverage.report()
        self.assertEqual(report["families"]["pt"]["not_searched"], 2)
        self.assertIn("preview_not_confirmed:1", report["warnings"])
        self.assertEqual(report["status"], "partial")

    def test_artifact_count_only_includes_current_run_files_that_exist(self):
        coverage = self.make_coverage()
        coverage.snapshot_paths["pt"].update(["new.json", "missing.json"])
        output = Path(__file__).parent / ("_tmp_coverage_" + uuid4().hex)
        output.mkdir()
        try:
            (output / "new.json").write_text("{}", encoding="utf-8")
            (output / "old.json").write_text("{}", encoding="utf-8")
            self.assertEqual(coverage.report(output)["families"]["pt"]["snapshot_artifacts"], 1)
        finally:
            for name in ("new.json", "old.json"):
                (output / name).unlink(missing_ok=True)
            output.rmdir()

    def test_more_preview_rows_than_processes_listed_requires_warning(self):
        coverage = self.make_coverage()
        coverage.blocks[0].update(preview_rows=4, processes_listed=1, state="processed")
        self.assertIn("preview_processes_not_listed:1", coverage.report()["warnings"])
