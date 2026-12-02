"""Coverage evidence, independent of browser navigation and document classification."""

from collections import Counter
from pathlib import Path


class CollectionCoverage:
    def __init__(self, enabled_families, expected_profiles):
        self.enabled_families = list(enabled_families)
        self.expected_profiles = list(expected_profiles)
        self.blocks = []
        self.searches = []
        self.snapshot_paths = {key: set() for key in self.enabled_families}
        self.warnings = []
        self.inventory_complete = False
        self.current_block = None
        self.current_search = None

    def add_block(self, item, profile, selected, families):
        block = {
            "number": item.numero_interno,
            "description": item.descricao,
            "profile": profile.key if profile else None,
            "selected": selected,
            "families": list(families),
            "state": "not_processed" if selected and profile else (
                "unknown_profile" if selected else "filter_not_matched"
            ),
            "processes_listed": 0,
            "processes_visited": 0,
            "preview_required": bool(profile and profile.collect_preview),
            "preview_rows": None,
        }
        self.blocks.append(block)
        return block

    def begin_block(self, number):
        self.current_block = next((b for b in self.blocks if b["number"] == number and b["selected"]), None)
        if self.current_block is not None:
            self.current_block["state"] = "processing"

    def begin_search(self, family):
        self.current_search = {
            "block": self.current_block["number"] if self.current_block else None,
            "family": family, "state": "error", "candidates_found": 0,
            "tree_scanned": False, "scan_error": False,
        }
        self.searches.append(self.current_search)

    def finish_search(self, collected):
        search = self.current_search
        if search is None:
            return
        if collected:
            search["state"] = "collected"
        elif search["candidates_found"]:
            search["state"] = "found_not_collected"
        elif search["tree_scanned"] and not search["scan_error"]:
            search["state"] = "not_found"
        self.current_search = None

    def report(self, output_dir: Path | None = None):
        warnings = list(self.warnings)
        if not self.inventory_complete:
            warnings.append("inventory_not_confirmed")
        profiles = {}
        for key in self.expected_profiles:
            selected = [b for b in self.blocks if b["profile"] == key and b["selected"]]
            if not selected:
                warnings.append(f"profile_not_selected:{key}")
            profiles[key] = {
                "state": "profile_not_selected" if not selected else "selected",
                "blocks_selected": len(selected),
                "processes_visited": sum(b["processes_visited"] for b in selected),
                "preview_rows": sum(b["preview_rows"] or 0 for b in selected),
            }
        for block in self.blocks:
            if block["selected"] and block["state"] != "processed":
                warnings.append(f"block_not_processed:{block['number']}:{block['state']}")
            if block["selected"] and block["preview_required"] and block["preview_rows"] is None:
                warnings.append(f"preview_not_confirmed:{block['number']}")
            if block["selected"] and block["families"] and (block["preview_rows"] or 0) > block["processes_listed"]:
                warnings.append(f"preview_processes_not_listed:{block['number']}")
        families = {}
        for key in ("pt", "act", "memorando", "ted"):
            searches = [s for s in self.searches if s["family"] == key]
            outcomes = Counter(s["state"] for s in searches)
            planned = sum(b["processes_listed"] for b in self.blocks if key in b["families"] and b["selected"])
            enabled = key in self.enabled_families
            state = "disabled" if not enabled else ("searched" if searches else "not_searched")
            if enabled and not searches:
                warnings.append(f"family_not_searched:{key}")
            if planned > len(searches):
                warnings.append(f"searches_not_performed:{key}:{planned - len(searches)}")
            if outcomes["error"] or outcomes["found_not_collected"]:
                warnings.append(f"collection_unresolved:{key}")
            families[key] = {
                "state": state, "searches": len(searches),
                "not_searched": max(0, planned - len(searches)),
                "candidates_found": sum(s["candidates_found"] for s in searches),
                "searches_with_collected_document": outcomes["collected"],
                "not_found": outcomes["not_found"],
                "found_not_collected": outcomes["found_not_collected"],
                "errors": outcomes["error"],
                "snapshot_artifacts": sum(
                    (output_dir / name).is_file() for name in self.snapshot_paths.get(key, ())
                ) if output_dir is not None else None,
            }
        return {
            "schema_version": "1.0", "status": "partial" if warnings else "complete",
            "enabled_families": self.enabled_families,
            "blocks_available": len(self.blocks),
            "blocks_selected": sum(b["selected"] for b in self.blocks),
            "blocks": self.blocks, "profiles": profiles, "families": families,
            "warnings": list(dict.fromkeys(warnings)),
        }
