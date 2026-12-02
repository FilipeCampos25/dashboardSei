"""Offline validation on private copies; never rewrites the supplied baseline."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from app.output.run_publication import RunPublication
from app.services.artifact_references import (
    REFERENCE_FIELDS, legacy_roots, prepare_artifact_tree, resolve_artifact,
)


def hashes(root):
    return {p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in root.rglob("*") if p.is_file()}


def read(path):
    if path.suffix == ".csv":
        with path.open(encoding="utf-8-sig", newline="") as stream:
            return list(csv.DictReader(stream))
    return json.loads(path.read_text(encoding="utf-8-sig"))


def compare(before, after, source, destination, roots, counts, field=""):
    """Independent comparison: exact non-reference values and target byte hashes."""
    if isinstance(before, dict):
        assert before.keys() == after.keys()
        for key in before:
            if key == "causal_group" and before.get("json_path"):
                assert after[key] == before[key].replace(f"|{before['json_path']}|", f"|{after['json_path']}|")
                continue
            path_field = before.get("field_name") in REFERENCE_FIELDS or field in REFERENCE_FIELDS
            slot = "json_path" if path_field and key in {"value", "raw_value"} else key
            compare(before[key], after[key], source, destination, roots, counts, slot)
    elif isinstance(before, list):
        assert len(before) == len(after)
        for left, right in zip(before, after):
            compare(left, right, source, destination, roots, counts, field)
    elif isinstance(before, str) and before and field in REFERENCE_FIELDS:
        old_file = resolve_artifact(before, source, previous_roots=roots)
        new_file = resolve_artifact(after, destination)
        assert old_file.relative_to(source) == new_file.relative_to(destination)
        assert hashlib.sha256(old_file.read_bytes()).digest() == hashlib.sha256(new_file.read_bytes()).digest()
        assert not Path(after).is_absolute()
        counts["references"] += 1
        counts["broken_before"] += int(not Path(before).is_file())
    elif isinstance(before, str) and before.lstrip().startswith(("{", "[")):
        try:
            embedded = json.loads(before)
        except json.JSONDecodeError:
            assert before == after
        else:
            compare(embedded, json.loads(after), source, destination, roots, counts)
    else:
        assert before == after, f"Non-reference field changed: {field}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path, help="New private directory; must not exist")
    parser.add_argument("--legacy-root", action="append", default=[])
    args = parser.parse_args()
    source, destination = args.source.resolve(), args.destination.resolve()
    if destination == source or source in destination.parents or destination.exists():
        parser.error("destination must be new and outside the baseline")
    os.environ["OFFLINE_ONLY"] = "true"
    os.environ.setdefault("DEBUG", "false")
    before_hashes = hashes(source)
    roots = (source, *legacy_roots(source), *args.legacy_root)
    published = destination / "published"
    shutil.copytree(source, published)
    migration = prepare_artifact_tree(published, previous_roots=roots)
    per_file = {}
    for relative in before_hashes:
        path = source / relative
        if path.suffix in {".csv", ".json"}:
            counts = {"references": 0, "broken_before": 0}
            compare(read(path), read(published / relative), source, published, roots, counts)
            if counts["references"]:
                per_file[relative] = counts
        else:
            assert before_hashes[relative] == hashes(published)[relative]
    # Exercise the actual directory promotion on the private copy.
    publication = RunPublication(published)
    publication.begin()
    publication.publish()
    relocated = destination / "relocated"
    shutil.copytree(published, relocated)
    assert prepare_artifact_tree(relocated)["updated_files"] == 0

    # Re-run normalizers against identical snapshots with absolute vs relative
    # inputs, and compare every output field and canonical decision.
    from app.services import pt_normalizer, act_normalizer, ted_normalizer
    from app.services import documento_administrativo_normalizer as administrative
    from app.services.artifact_references import normalize_references
    from app.services.offline_reprocessor import reprocess_directory

    control = destination / "absolute_control"
    shutil.copytree(relocated, control)
    family_results = {}
    for family, module, status_name in (
        ("PT", pt_normalizer, None), ("ACT", act_normalizer, None),
        ("TED", ted_normalizer, "ted_status_execucao_latest.csv"),
        ("administrative", administrative, "documento_administrativo_status_execucao_latest.csv"),
    ):
        for root in (control, relocated):
            kwargs = {}
            if status_name:
                status = root / status_name
                if not status.exists() and family == "administrative":
                    status = root / "memorando_status_execucao_latest.csv"
                records = read(status)
                if root == control:
                    for row in records:
                        if row.get("json_path"):
                            row["json_path"] = str(resolve_artifact(row["json_path"], root))
                kwargs["records"] = records
            module.export_normalized_csv(root, **kwargs)
        family_results[family] = "equal"
    compared_outputs = 0
    for path in control.rglob("*"):
        if path.is_file() and path.suffix in {".csv", ".json"}:
            relative = path.relative_to(control)
            left = normalize_references(read(path), control, validate=False)
            right = normalize_references(read(relocated / relative), relocated, validate=False)
            assert left == right, f"Reprocessing differs: {relative}"
            compared_outputs += 1
    reprocessed = reprocess_directory(published, destination / "offline_v2")
    assert reprocessed.failed == 0
    assert hashes(source) == before_hashes, "Baseline changed"
    summary = {
        "baseline_files_unchanged": len(before_hashes), "migration": migration,
        "per_file": per_file,
        "references": sum(v["references"] for v in per_file.values()),
        "broken_before": sum(v["broken_before"] for v in per_file.values()),
        "broken_after": 0, "non_reference_changes": 0,
        "target_hash_mismatches": 0, "canonical_changes": 0,
        "consumer_comparison": family_results, "compared_outputs": compared_outputs,
        "offline_v2": {"processed": reprocessed.processed, "failed": reprocessed.failed,
                       "unresolved": reprocessed.unresolved},
    }
    (destination / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
