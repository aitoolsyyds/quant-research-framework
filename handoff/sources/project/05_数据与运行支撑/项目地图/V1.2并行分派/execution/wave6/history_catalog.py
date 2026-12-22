"""Read-only, window-qualified adapter for the sealed PortalHistory stores."""
import argparse
from datetime import timedelta
import json
from pathlib import Path
import sys

from publish_overlap import CANONICAL_SHA, HERE, ORIGINAL_2021, PROJECT, read, ref, save, sha

sys.path.insert(0, str(HERE.parents[1] / "portal/wave3"))
import research_history as research
from performance import instant, require, timestamp

VERSION = "portal_research_windows_v1"
EXISTING = "2021-05-to-08"
OVERLAP = "2018-03-to-06"


def checked_path(reference):
    path = (PROJECT / reference["path"]).resolve()
    require(path.is_relative_to(PROJECT) and sha(path) == reference["sha256"], "CATALOG_FILE_DRIFT")
    return path


def compose(published):
    require(ref(ORIGINAL_2021)["sha256"] == CANONICAL_SHA, "CANONICAL_2021_REGISTRY_DRIFT")
    receipt = read(published / "portal_receipt.json")
    return {
        "schema": VERSION, "default_window": EXISTING,
        "windows": {
            EXISTING: {"label": "2021-05 至 2021-08", "kind": "canonical_existing_research_sources",
                       "source_manifest": ref(ORIGINAL_2021)},
            OVERLAP: {
                "label": "2018-03 至 2018-06", "kind": "pinned_portal_history",
                "sources": [{"key": "combined", "label": "合并组合 · 历史共同下单",
                             "run_id": receipt["history"]["run"]["run_id"], "db": ref(published / "history.sqlite3"),
                             "receipt": ref(published / "portal_receipt.json")}],
            },
        },
    }


def entries(index, window):
    require(index["schema"] == VERSION and window in index["windows"], "WINDOW_ID_UNKNOWN")
    row = index["windows"][window]
    if row["kind"] == "canonical_existing_research_sources":
        path = checked_path(row["source_manifest"])
        require(path == ORIGINAL_2021 and row["source_manifest"]["sha256"] == CANONICAL_SHA, "CANONICAL_SOURCE_REPLACED")
        return research.sources(path)
    require(row["kind"] == "pinned_portal_history", "WINDOW_SOURCE_TYPE_UNKNOWN")
    result = {}
    for source in row["sources"]:
        db, receipt_path = (checked_path(source[field]) for field in ("db", "receipt"))
        receipt = read(receipt_path)
        entry = research.Entry(source["key"], source["label"], source["run_id"], db, source["db"]["sha256"])
        entry.check_source()
        require(entry.key not in result and receipt["history"]["run"]["run_id"] == entry.run_id
                and research.PortalHistory(entry.db).history(entry.run_id) == receipt["history"], "CATALOG_HISTORY_MISMATCH")
        result[entry.key] = entry
    return result


def verify(index):
    require(index["default_window"] == EXISTING, "CURRENT_DEFAULT_REPLACED")
    histories = {}
    for window, expected_navs in (
        (EXISTING, {"mom12m": "769.62", "assetgrowth": "939.39", "combined": "1709.01"}),
        (OVERLAP, {"combined": "2021.52"}),
    ):
        window_entries = entries(index, window)
        require(window_entries.keys() == expected_navs.keys(), "WINDOW_SOURCES_INCOMPLETE")
        histories[window] = {}
        for key, entry in window_entries.items():
            store = research.PortalHistory(entry.db)
            original = store.history(entry.run_id)["original_publication"]
            at = original["feedback_available_at"]
            before = timestamp((instant(at) - timedelta(microseconds=1)).isoformat())
            closed = research.single_view(entry, before)
            opened = research.single_view(entry, at)
            require(closed["report"] is None and closed["feedback"] == {"status": "not_yet_available"}
                    and opened["report"]["closing_nav"] == expected_navs[key]
                    and opened["feedback"]["feedback"]["available_at"] == at,
                    "WINDOW_PUBLICATION_BOUNDARY_OR_NAV_MISMATCH")
            histories[window][key] = {"closing_nav": opened["report"]["closing_nav"], "run_id": entry.run_id,
                                      "report_id": opened["report"]["report_id"], "db_sha256": entry.digest,
                                      "one_microsecond_before": closed["feedback"]["status"],
                                      "at_publication": opened["feedback"]["status"], "published_at_utc": at,
                                      "strategy_split": opened["strategy_split"]}
    require(histories[OVERLAP]["combined"]["run_id"] != histories[EXISTING]["combined"]["run_id"],
            "HISTORICAL_WINDOW_COLLISION")
    return {"status": "PASS_FOUR_ORIGINAL_AND_NEW_HISTORY_READBACKS", "default_window": EXISTING, "histories": histories}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--published", type=Path)
    parser.add_argument("--index", type=Path, required=True)
    parser.add_argument("--verify-out", type=Path)
    parser.add_argument("--window")
    parser.add_argument("--strategy", default="combined")
    parser.add_argument("--decision-at")
    args = parser.parse_args()
    if args.published:
        require(args.index.resolve().is_relative_to(HERE), "OUTPUT_MUST_BE_IN_WAVE6")
        save(args.index, compose(args.published.resolve()))
    index = read(args.index)
    if args.verify_out is not None:
        require(args.verify_out.resolve().is_relative_to(HERE), "OUTPUT_MUST_BE_IN_WAVE6")
        receipt = verify(index)
        save(args.verify_out, receipt)
        print(json.dumps({"status": receipt["status"], "window_count": len(receipt["histories"]),
                          "run_count": sum(len(row) for row in receipt["histories"].values())}))
    elif args.window:
        selected = entries(index, args.window)
        require(args.strategy in selected, "WINDOW_STRATEGY_UNKNOWN")
        value = research.single_view(selected[args.strategy], args.decision_at)
        print(json.dumps({"window": args.window, **value}, ensure_ascii=False))
    else:
        print(json.dumps({"default_window": index["default_window"], "windows": list(index["windows"])}))


if __name__ == "__main__":
    main()
