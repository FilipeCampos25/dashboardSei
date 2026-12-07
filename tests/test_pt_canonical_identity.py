from __future__ import annotations

import copy
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from app.services.canonical_selection import CanonicalCandidate, CanonicalDecision, select_canonical
from app.documents.common import build_document_identity
from app.services.normalization_contract import DocumentIdentity
from app.services.pt_normalizer import (
    _pt_document_identity, apply_pt_canonical_selection, build_pt_v2_record,
)


class PTCanonicalIdentityTests(unittest.TestCase):
    def pair(self, document=None, attachment=None, score=964, process="P1"):
        return ({"processo": process, "canonical_score": str(score),
                 "publication_status": "published_gold", "validation_status": "valid_for_requested_type",
                 "classification_reason": "plano_trabalho_validado_por_conteudo"},
                {"collection": {"document_id": document, "candidate_id": attachment}, "snapshot": {}})

    def select(self, *pairs, **kwargs):
        rows = [pair[0] for pair in pairs]
        apply_pt_canonical_selection(rows, {id(row): payload for row, payload in pairs}, **kwargs)
        return rows

    def test_internal_document_without_attachment_is_selected(self):
        pair = self.pair("6256890")
        row = self.select(pair)[0]
        self.assertEqual(row["canonical_state"], "SELECTED")
        self.assertEqual(row["canonical_key"], "document:6256890")
        self.assertEqual(row["canonical_candidate_id"], "")
        self.assertIsNone(pair[1]["collection"]["candidate_id"])

    def test_attachment_keeps_both_original_ids(self):
        pair = self.pair("6870299", "3257012", 917)
        row = self.select(pair)[0]
        self.assertEqual(row["canonical_key"], "attachment:3257012")
        self.assertEqual(row["canonical_candidate_id"], "3257012")
        self.assertEqual(_pt_document_identity(*pair).document_id, "6870299")

    def test_equal_numbers_in_different_namespaces_do_not_collide(self):
        rows = self.select(self.pair("123", score=968), self.pair("456", "123", 917))
        self.assertEqual([r["canonical_state"] for r in rows], ["SELECTED", "UNRESOLVED"])
        self.assertEqual(rows[0]["canonical_observed_margin"], "51.0")

    def test_no_identity_is_ineligible_with_explicit_reason(self):
        row = self.select(self.pair())[0]
        self.assertEqual(row["canonical_state"], "INELIGIBLE")
        self.assertEqual(row["canonical_reason"], "canonical.ineligible.missing_identity")

    def test_identity_does_not_promote_incomplete_or_wrong_type(self):
        for field, value in (("publication_status", "retained_silver"),
                             ("validation_status", "related_but_not_canonical")):
            pair = self.pair("123")
            pair[0][field] = value
            row = self.select(pair)[0]
            self.assertEqual(row["canonical_state"], "INELIGIBLE")
            if field == "publication_status":
                self.assertEqual(row["canonical_reason"], "canonical.ineligible.documentary_requirements_not_met")
            self.assertEqual(row["classification_reason"], "plano_trabalho_validado_por_conteudo")

    def test_reprocessing_is_independent_of_path_round_and_order(self):
        pairs = [self.pair("6872406", score=968), self.pair("6870299", "3257012", 917)]
        relocated = copy.deepcopy(pairs)[::-1]
        for index, (row, payload) in enumerate(relocated):
            row["json_path"] = f"other/staging/round-{index}/renamed.json"
            payload["captured_at"] = "other round"
        left, right = self.select(*pairs), self.select(*relocated)
        projection = lambda rows: sorted((r["canonical_key"], r["canonical_state"], r["canonical_score"]) for r in rows)
        self.assertEqual(projection(left), projection(right))

    def test_repeated_evidence_is_flagged_without_arbitrary_winner(self):
        pairs = [self.pair("123"), self.pair("123")]
        for row in self.select(*pairs):
            self.assertEqual(row["canonical_state"], "INELIGIBLE")
            self.assertEqual(row["canonical_reason"], "canonical.ineligible.duplicate_identity")

    def test_conflicting_attachment_identity_is_not_merged(self):
        rows = self.select(self.pair("123", "7"), self.pair("456", "7"))
        self.assertTrue(all(r["canonical_reason"] == "canonical.ineligible.duplicate_identity" for r in rows))

    def test_distinct_documents_in_same_process_compete(self):
        rows = self.select(self.pair("123", score=10), self.pair("456", score=10))
        self.assertTrue(all(r["canonical_state"] == "TIE" for r in rows))

    def test_key_is_scoped_by_process(self):
        a = DocumentIdentity("P1", "123")
        b = DocumentIdentity("P2", "123")
        self.assertEqual(a.canonical_key, b.canonical_key)
        self.assertNotEqual(a.canonical_identity, b.canonical_identity)
        rows = self.select(self.pair("123", process="P1"), self.pair("123", process="P2"))
        self.assertTrue(all(r["canonical_state"] == "SELECTED" for r in rows))

    def test_threshold_margin_and_tie_are_unchanged_for_internal_documents(self):
        for scores, floor, margin, expected in (
            ((4,), 5, 1, "UNRESOLVED"), ((5,), 5, 1, "SELECTED"),
            ((10, 10), 5, 0, "TIE"), ((10, 9), 5, 2, "UNRESOLVED"),
            ((10, 8), 5, 2, "SELECTED"),
        ):
            with self.subTest(scores=scores, margin=margin):
                rows = self.select(*(self.pair(str(i+1), score=s) for i, s in enumerate(scores)),
                                   threshold=floor, min_margin=margin)
                self.assertEqual(rows[0]["canonical_state"], expected)

    def test_complete_internal_968_competes_with_attachment_917(self):
        rows = self.select(self.pair("6872406", score=968), self.pair("6870299", "3257012", 917))
        self.assertEqual([r["publication_status"] for r in rows], ["published_gold", "retained_silver"])
        self.assertEqual(rows[0]["canonical_runner_up_score"], "917.0")

    def test_url_fallback_and_v2_preserve_document_identity_and_reference(self):
        pair = self.pair()
        pair[1]["snapshot"]["url"] = "https://sei.example/x?id_documento=123"
        captured = build_document_identity("P1", snapshot=pair[1]["snapshot"])
        persisted = json.loads(json.dumps(captured))
        self.assertEqual(persisted["document_id"], "123")
        self.assertIsNone(persisted["candidate_id"])
        pair[0]["normalization_contract"] = {"fields": {
            "objeto": {"value": "Objeto sintetico de cooperacao", "source_type": "document_text",
                       "rule_id": "test.document", "raw_value": "Objeto sintetico de cooperacao"},
        }}
        self.select(pair)
        v2 = build_pt_v2_record(*pair, {}, source_path="plano_trabalho.json")
        self.assertEqual(v2["identity"]["document_id"], "123")
        self.assertIsNone(v2["identity"]["candidate_id"])
        self.assertEqual(DocumentIdentity.from_dict(v2["identity"]).canonical_key, "document:123")
        evidence = v2["fields"][0]["evidences"][0]
        self.assertEqual(evidence["source_document"], v2["identity"])
        self.assertEqual(evidence["location"]["source_path"], "plano_trabalho.json")

    def test_path_process_and_ambiguous_url_are_not_document_identity(self):
        for url in ("https://sei.example/x?foo=123", "https://sei.example/x?id_documento=x",
                    "https://sei.example/x?id_documento=1&id_documento=2"):
            pair = self.pair("P1")
            pair[0]["json_path"] = "123.json"
            pair[1]["snapshot"]["url"] = url
            self.assertEqual(self.select(pair)[0]["canonical_state"], "INELIGIBLE")

    def test_shared_selector_round_trip_and_duplicate_detection(self):
        candidate = CanonicalCandidate(DocumentIdentity("P1", "123"), 964)
        decision = select_canonical([candidate], threshold=0, min_margin=1)
        self.assertEqual(CanonicalDecision.from_dict(decision.to_dict()), decision)
        self.assertIsNone(decision.winner_candidate_id)
        self.assertEqual(decision.winner_identity.canonical_key, "document:123")
        with self.assertRaises(ValueError):
            select_canonical([candidate, candidate], threshold=0, min_margin=1)


if __name__ == "__main__":
    unittest.main()
