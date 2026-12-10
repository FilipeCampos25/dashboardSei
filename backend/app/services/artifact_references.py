"""Resolve and migrate document references without guessing by filename.

Legacy roots are explicit relocation mappings. A published run manifest also
authorizes its original sibling staging directory, including after relocation.
"""
from __future__ import annotations

import csv
import io
import json
from pathlib import Path, PureWindowsPath
from typing import Any, Iterable

from app.services.portable_paths import PortableArtifactRef, PortablePathError


REFERENCE_FIELDS = frozenset({
    "json_path", "candidate_json_path", "rejected_snapshot_path", "pt_json_path", "act_json_path",
    "ted_json_path", "memorando_json_path", "source_path", "relative_path",
    "source_artifact", "act_chosen_documento", "legacy_json_name", "legacy_artifact",
})
EMBEDDED_REFERENCE_FIELDS = frozenset({
    "normalization_contract", "v2_primary_document_identity", "evidence", "evidences",
    "v2_numero_resolution", "v2_parceiro_resolution", "v2_objeto_resolution",
    "v2_vigencia_resolution", "v2_data_assinatura_resolution", "v2_projected_fields",
})


def legacy_roots(root: Path) -> tuple[Path, ...]:
    manifest = root / "run_manifest_latest.json"
    if not manifest.is_file():
        return ()
    run_id = json.loads(manifest.read_text(encoding="utf-8"))["run_id"]
    if not isinstance(run_id, str) or not run_id or any(c in run_id for c in "/\\:") or run_id in {".", ".."}:
        raise PortablePathError("invalid run_id in publication manifest")
    return (root.parent / ".run_publication" / "staging" / run_id,)


def artifact_reference(value: str | Path, root: str | Path, *,
                       previous_roots: Iterable[str | Path] = ()) -> PortableArtifactRef:
    root = Path(root).resolve()
    raw = str(value)
    # Windows references must remain recognizable on an offline POSIX host.
    windows = PureWindowsPath(raw)
    absolute = windows.is_absolute() or Path(raw).is_absolute()
    if absolute:
        for authorized in (root, *previous_roots, *legacy_roots(root)):
            try:
                if windows.is_absolute():
                    relative = windows.relative_to(PureWindowsPath(str(authorized))).as_posix()
                else:
                    relative = Path(raw).relative_to(Path(authorized)).as_posix()
            except ValueError:
                continue
            ref = PortableArtifactRef(relative)
            ref.resolve(root)  # Reject symlinks escaping the destination root.
            return ref
        raise PortablePathError("absolute artifact path is outside authorized roots")
    ref = PortableArtifactRef(raw.replace("\\", "/"))
    ref.resolve(root)
    return ref


def resolve_artifact(value: str | Path, root: str | Path, *,
                     previous_roots: Iterable[str | Path] = ()) -> Path:
    target = artifact_reference(value, root, previous_roots=previous_roots).resolve(root)
    if not target.is_file():
        raise FileNotFoundError(f"Artifact reference does not identify a file: {value}")
    return target


def optional_artifact(value: Any, root: str | Path) -> Path | None:
    if value is None or not str(value).strip():
        return None
    try:
        return resolve_artifact(str(value).strip(), root)
    except FileNotFoundError:
        return None


def normalize_references(value: Any, root: Path, *, previous_roots: Iterable[str | Path] = (),
                         validate: bool = True, field: str = "") -> Any:
    """Transform only schema reference slots, including embedded CSV JSON."""
    if isinstance(value, dict):
        if "relative_path" in value and "root_kind" in value:
            PortableArtifactRef.from_dict(value).resolve(root)
        path_field = value.get("field_name") in REFERENCE_FIELDS or field in REFERENCE_FIELDS
        result = {key: normalize_references(item, root, previous_roots=previous_roots,
                    validate=validate, field="json_path" if path_field and key in {"value", "raw_value"} else key)
                for key, item in value.items()}
        # Review grouping embeds the exact json_path between delimiters. Keep
        # its non-path identity components intact, including candidate_id.
        if value.get("json_path") and isinstance(value.get("causal_group"), str):
            result["causal_group"] = value["causal_group"].replace(
                f"|{value['json_path']}|", f"|{result['json_path']}|"
            )
        return result
    if isinstance(value, list):
        return [normalize_references(item, root, previous_roots=previous_roots,
                                     validate=validate, field=field) for item in value]
    if field in REFERENCE_FIELDS and value is not None and not isinstance(value, str):
        raise PortablePathError(f"{field} must be a string or null")
    if isinstance(value, str) and value:
        if field in REFERENCE_FIELDS:
            ref = artifact_reference(value, root, previous_roots=previous_roots)
            if validate:
                resolve_artifact(ref.relative_path, root)
            return ref.relative_path
        if field in EMBEDDED_REFERENCE_FIELDS and value.lstrip().startswith(("{", "[")):
            try:
                embedded = json.loads(value)
            except json.JSONDecodeError as exc:
                raise PortablePathError(f"Malformed embedded reference contract: {field}") from exc
            normalized = normalize_references(embedded, root, previous_roots=previous_roots, validate=validate)
            if normalized != embedded:
                return json.dumps(normalized, ensure_ascii=False)
    return value


def prepare_artifact_tree(root: str | Path, *, previous_roots: Iterable[str | Path] = ()) -> dict[str, int]:
    """Validate the entire tree before writing portable references in a private copy.

    Call only on staging/derived copies, never on a frozen baseline.
    No document contents, classification fields or identities are changed.
    """
    root = Path(root).resolve()
    previous_roots = tuple(previous_roots)
    updates: list[tuple[Path, str]] = []
    checked = 0
    for path in sorted(root.rglob("*")):
        if path.suffix.lower() not in {".csv", ".json"} or not path.is_file():
            continue
        PortableArtifactRef.from_path(path, root=root)
        text = path.read_text(encoding="utf-8-sig")
        # Non-document artifacts are outside this contract (including opaque JSON).
        if not any(key in text for key in REFERENCE_FIELDS):
            continue
        if path.suffix.lower() == ".json":
            original = json.loads(text)
            normalized = normalize_references(original, root, previous_roots=previous_roots)
            content = json.dumps(normalized, ensure_ascii=False, indent=2) + "\n"
        else:
            reader = csv.DictReader(io.StringIO(text))
            columns = reader.fieldnames
            original = list(reader)
            normalized = normalize_references(original, root, previous_roots=previous_roots)
            buffer = io.StringIO(newline="")
            writer = csv.DictWriter(buffer, fieldnames=columns or [])
            writer.writeheader()
            writer.writerows(normalized)
            content = buffer.getvalue()
        checked += 1
        if normalized != original:
            updates.append((path, content))
    for path, content in updates:
        path.write_text(content, encoding="utf-8-sig" if path.suffix.lower() == ".csv" else "utf-8", newline="")
    return {"checked_files": checked, "updated_files": len(updates)}
