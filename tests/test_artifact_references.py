from __future__ import annotations

import csv
import json
import os
import shutil
import sys
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

from app.output.run_publication import RunPublication
from app.services.artifact_references import (
    artifact_reference, normalize_references, prepare_artifact_tree, resolve_artifact,
)
from app.services.portable_paths import PortablePathError


class ArtifactReferenceTests(unittest.TestCase):
    def setUp(self):
        self.work = ROOT / "_tmp_artifact_references" / uuid4().hex
        self.work.mkdir(parents=True)
        self.addCleanup(shutil.rmtree, self.work)
        self.root = self.work / "published"
        self.root.mkdir()
        for name, value in (("same.json", "root"), ("candidates/same.json", "candidate")):
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps({"document": value}), encoding="utf-8")

    def test_root_subdirectory_absolute_and_duplicate_names(self):
        for name in ("same.json", "candidates/same.json"):
            with self.subTest(name=name):
                expected = self.root / name
                self.assertEqual(resolve_artifact(name, self.root), expected)
                self.assertEqual(resolve_artifact(expected, self.root), expected)
                self.assertEqual(artifact_reference(expected, self.root).relative_path, name)
        self.assertNotEqual(resolve_artifact("same.json", self.root).read_bytes(),
                            resolve_artifact("candidates/same.json", self.root).read_bytes())

    def test_explicit_legacy_mapping_preserves_full_suffix_on_other_host(self):
        value = r"C:\old\output\candidates\same.json"
        self.assertEqual(resolve_artifact(value, self.root, previous_roots=(r"C:\old\output",)),
                         self.root / "candidates/same.json")
        with self.assertRaises(PortablePathError):
            resolve_artifact(value, self.root)

    def test_reject_invalid_external_and_missing_without_basename_fallback(self):
        outside = self.work / "same.json"
        outside.write_text("{}", encoding="utf-8")
        for value in (".", "../same.json", str(outside), "/external/same.json", "C:relative.json", "https://host/same.json"):
            with self.subTest(value=value), self.assertRaises(PortablePathError):
                resolve_artifact(value, self.root)
        with self.assertRaises(FileNotFoundError):
            resolve_artifact("missing/same.json", self.root)

    def test_publication_converts_csv_nested_json_evidence_and_embedded_json(self):
        publication = RunPublication(self.root)
        staging = publication.begin()
        candidate = staging / "candidates/same.json"
        self.assertEqual(resolve_artifact(candidate, staging), candidate)
        row = {"json_path": str(candidate), "candidate_id": "unchanged", "valor": "1,23",
               "evidence": json.dumps({"source_path": str(candidate)})}
        with (staging / "audit.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(row))
            writer.writeheader()
            writer.writerow(row)
        payload = {"fields": [{"field_name": "json_path", "value": str(candidate),
                               "raw_value": str(candidate)}],
                   "artifact_ref": {"root_kind": "artifact_root", "relative_path": "candidates/same.json"}}
        (staging / "evidence.json").write_text(json.dumps(payload), encoding="utf-8")
        publication.publish()
        with (self.root / "audit.csv").open(encoding="utf-8-sig", newline="") as stream:
            result = next(csv.DictReader(stream))
        self.assertEqual(result["json_path"], "candidates/same.json")
        self.assertEqual(result["candidate_id"], row["candidate_id"])
        self.assertEqual(result["valor"], row["valor"])
        self.assertEqual(json.loads(result["evidence"])["source_path"], "candidates/same.json")
        self.assertEqual(resolve_artifact(result["json_path"], self.root).read_bytes(),
                         (self.root / "candidates/same.json").read_bytes())
        self.assertNotIn(str(staging), (self.root / "evidence.json").read_text(encoding="utf-8"))
        relocated = self.work / "relocated"
        shutil.copytree(self.root, relocated)
        self.assertEqual(resolve_artifact(result["json_path"], relocated), relocated / "candidates/same.json")

    def test_begin_remaps_previous_published_staging_using_manifest(self):
        run_id = "historical-run"
        (self.root / "run_manifest_latest.json").write_text(json.dumps({"run_id": run_id}), encoding="utf-8")
        old = self.root.parent / ".run_publication/staging" / run_id / "candidates/same.json"
        (self.root / "audit.json").write_text(json.dumps({"json_path": str(old)}), encoding="utf-8")
        original = (self.root / "audit.json").read_bytes()
        self.assertEqual(resolve_artifact(old, self.root), self.root / "candidates/same.json")
        publication = RunPublication(self.root)
        staging = publication.begin()
        self.assertEqual(json.loads((staging / "audit.json").read_text())["json_path"], "candidates/same.json")
        self.assertEqual((self.root / "audit.json").read_bytes(), original)
        publication.abort(RuntimeError("test"))

    def test_invalid_reference_prevents_promotion_and_preserves_previous_round(self):
        before = {p.name: p.read_bytes() for p in self.root.glob("*.json")}
        publication = RunPublication(self.root)
        staging = publication.begin()
        (staging / "bad.json").write_text('{"json_path":"missing/same.json"}', encoding="utf-8")
        with self.assertRaises(FileNotFoundError):
            publication.publish()
        self.assertEqual(before, {p.name: p.read_bytes() for p in self.root.glob("*.json")})
        self.assertFalse(publication.backup_dir.exists())
        publication.abort(RuntimeError("test"))

    def test_promotion_failure_restores_previous_round_byte_for_byte(self):
        before = {p.relative_to(self.root): p.read_bytes() for p in self.root.rglob("*") if p.is_file()}
        publication = RunPublication(self.root)
        staging = publication.begin()
        (staging / "same.json").write_text('{"new":true}', encoding="utf-8")
        real_replace = os.replace
        def fail_promotion(source, destination):
            if Path(source) == staging and Path(destination) == self.root:
                raise OSError("promotion failed")
            return real_replace(source, destination)
        with patch("app.output.run_publication.os.replace", side_effect=fail_promotion):
            with self.assertRaisesRegex(OSError, "promotion failed"):
                publication.publish()
        self.assertEqual(before, {p.relative_to(self.root): p.read_bytes() for p in self.root.rglob("*") if p.is_file()})
        publication.abort(RuntimeError("test"))

    def test_all_validation_finishes_before_any_rewrite(self):
        first = self.root / "a.json"
        first.write_text(json.dumps({"json_path": str(self.root / "same.json")}), encoding="utf-8")
        (self.root / "z.json").write_text('{"json_path":"../outside.json"}', encoding="utf-8")
        before = first.read_bytes()
        with self.assertRaises(PortablePathError):
            prepare_artifact_tree(self.root)
        self.assertEqual(first.read_bytes(), before)

    def test_consumer_resolvers_preserve_subdirectories(self):
        from app.services.dashboard_exporter import _resolve_json_path as dashboard
        from app.services.dashboard_streamlit_data import _resolve_json_path as streamlit
        from app.services.ted_normalizer import _resolve_path as ted
        for name in ("same.json", "candidates/same.json"):
            expected = self.root / name
            self.assertEqual(dashboard(name, self.root), expected)
            self.assertEqual(streamlit(name, self.root, self.work), expected)
            self.assertEqual(ted(name, self.root), expected)

    def test_v2_named_field_and_reference_validation(self):
        payload = {"fields": {"json_path": {"value": str(self.root / "candidates/same.json"),
                                           "raw_value": str(self.root / "candidates/same.json")}}}
        result = normalize_references(payload, self.root)
        self.assertEqual(result["fields"]["json_path"]["value"], "candidates/same.json")
        for invalid in ({"json_path": 123}, {"root_kind": "external", "relative_path": "same.json"},
                        {"v2_primary_document_identity": '{"source_path":'}):
            with self.subTest(invalid=invalid), self.assertRaises(PortablePathError):
                normalize_references(invalid, self.root)

    def test_grouping_reference_relocated_without_changing_text_or_identity(self):
        path = str(self.root / "same.json")
        text = json.dumps({"source_path": path})
        record = {"json_path": path, "candidate_id": "original",
                  "causal_group": f"TED|P1|original|D1|url|{path}|document|code", "text": text}
        result = normalize_references(record, self.root)
        self.assertEqual(result["text"], text)
        self.assertEqual(result["candidate_id"], "original")
        self.assertEqual(result["causal_group"], "TED|P1|original|D1|url|same.json|document|code")

    def test_v2_gold_join_does_not_merge_same_basename(self):
        from app.services.dashboard_exporter import _document_gold_index, _has_document_gold
        sidecar = self.root / "v2" / "ted.v2.json"
        sidecar.parent.mkdir()
        records = [{"identity": {"process_id": "P1"}, "legacy_json_name": name,
                    "document_gold_decision": {"semantic_state": {"publication": state}}}
                   for name, state in (("same.json", "PUBLISHED"), ("candidates/same.json", "BLOCKED"))]
        sidecar.write_text(json.dumps({"records": records}), encoding="utf-8")
        decisions = _document_gold_index(sidecar)
        self.assertTrue(_has_document_gold({"processo": "P1", "json_path": str(self.root / "same.json")}, decisions, self.root))
        self.assertFalse(_has_document_gold({"processo": "P1", "json_path": "candidates/same.json"}, decisions, self.root))

    def test_ted_and_administrative_v2_accept_relative_output_directory(self):
        from app.config import get_settings
        from app.services import ted_normalizer, documento_administrativo_normalizer
        settings = get_settings().model_copy(update={"v2_dual_write": True})
        relative_root = Path(os.path.relpath(self.root, Path.cwd()))
        for module, body in (
            (ted_normalizer, "TERMO DE EXECUÇÃO DESCENTRALIZADA Nº 01/2026\nOBJETO: cooperação técnica."),
            (documento_administrativo_normalizer, "Memorando 1/2026\nAssunto: Acompanhamento técnico."),
        ):
            with self.subTest(module=module.__name__), patch.object(module, "get_settings", return_value=settings):
                (self.root / "candidates/same.json").write_text(json.dumps({
                    "processo": "P1", "collection": {"document_id": "111"}, "snapshot": {"text": body},
                }), encoding="utf-8")
                records = [{"json_path": "candidates/same.json", "processo": "P1",
                            "publication_status": module.PUBLICATION_STATUS_GOLD}]
                result = module.export_normalized_csv(relative_root, records=records)
                self.assertEqual(result["records"], 1)
                sidecar = Path(result["v2_path"])
                payload = json.loads(sidecar.read_text(encoding="utf-8"))
                self.assertEqual(payload["records"][0]["legacy_json_name"], "candidates/same.json")


if __name__ == "__main__":
    unittest.main()
