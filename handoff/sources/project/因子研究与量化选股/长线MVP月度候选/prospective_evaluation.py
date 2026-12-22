"""Open a registered prospective sample only after its observation window ends."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime
from hashlib import sha256
from itertools import combinations
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from fsds_coverage import OUT, require_external_output
from history import qualified_ret, sha, write_csv
from monthly import read_board_input
from prospective_holdout import cohort_identity, load_schedule, seal
from monthly_quote_capture import now
from prospective_outcome_source import TABLES, local_day, read_provider_archive
from research import compare, industry, ranks, read_rows, summary, top_ids, write_json

BAR_FIELDS = ("open", "high", "low", "close", "closeadj", "volume")
KNOWN_SIMPLE_ACTIONS = {"dividend", "split", "listed", "initiated", "namechangeto", "namechangefrom",
                        "tickerchangeto", "tickerchangefrom", "sicchangefrom", "sicchangeto",
                        "exchangefrom", "exchangeto", "relation", "acquisitionof", "mergerfrom"}


def unique_rows(rows, key):
    result = {key(r): r for r in rows}
    if len(result) != len(rows):
        raise ValueError("Repeated security or market-date key in outcome input")
    return result


def outcome_archive(folder, window, month, input_sha256, roster, current):
    require_external_output(OUT, folder)
    path = folder / "收益来源回执.json"
    raw = path.read_bytes()
    mark = json.loads(raw)
    exit_clock = datetime.fromisoformat(window["exit_utc"])
    received = datetime.fromisoformat(mark["received_at_utc"])
    if (mark["month"] != month or mark["entry_utc"] != window["entry_utc"] or mark["exit_utc"] != window["exit_utc"]
            or mark["sealed_input_sha256"] != input_sha256 or not exit_clock <= received <= current
            or set(mark["tables"]) != set(TABLES) or not mark["originals"] or set(mark["originals"]) & set(TABLES)):
        raise ValueError("Outcome archive clock, observation window, or sealed input differs")
    mapped, endpoints, raw_actions = read_provider_archive(folder, roster, window, mark)
    securities = {r["security_id"] for r in roster}
    identity = unique_rows(mapped, lambda r: r["security_id"])
    if set(identity) != securities:
        raise ValueError("Outcome identity coverage does not match the sealed 400 securities")
    if any(r["identity_status"] not in {"VERIFIED", "UNKNOWN"} or
           (r["identity_status"] == "VERIFIED" and not r["source_key"]) for r in identity.values()):
        raise ValueError("Invalid outcome identity evidence")
    verified_keys = [r["source_key"] for r in identity.values() if r["identity_status"] == "VERIFIED"]
    if len(verified_keys) != len(set(verified_keys)):
        raise ValueError("One outcome source identity is assigned to multiple securities")
    bars = unique_rows(endpoints, lambda r: (r["security_id"], r["date"]))
    entry, exit_ = (local_day(window[k]).isoformat() for k in ("entry_utc", "exit_utc"))
    if any(sid not in securities or day not in (entry, exit_) or row["source_key"] != identity[sid]["source_key"]
           for (sid, day), row in bars.items()):
        raise ValueError("Outcome bar is outside the authorized endpoint or belongs to a different security")
    events = defaultdict(list)
    unique_rows(raw_actions, lambda r: (r["security_id"], r["date"], r["action"], r["source_key"]))
    for action in raw_actions:
        sid = action["security_id"]
        day = action["date"]
        if sid not in securities or not entry <= day <= exit_ or action["source_key"] != identity[sid]["source_key"]:
            raise ValueError("Corporate action outside the registered window or identity")
        events[sid].append(action)
    result = {}
    for sid, security in identity.items():
        if security["identity_status"] != "VERIFIED" or security["action_coverage"] != "COMPLETE":
            result[sid] = None, "IDENTITY_OR_ACTION_COVERAGE_UNVERIFIED"
            continue
        a, b = (bars.get((sid, day)) for day in (entry, exit_))
        open_bars = [SimpleNamespace(**{k: row[k] for k in BAR_FIELDS}) if row else None for row in (a, b)]
        unresolved = [action for action in events[sid] if action["action"] not in KNOWN_SIMPLE_ACTIONS]
        if unresolved:
            issue = unresolved[0]
            result[sid] = None, f"ECONOMIC_RIGHTS_UNRESOLVED:{issue['action']}:{issue['date']}"
        else:
            _, _, change, reason = qualified_ret(*open_bars, events[sid], local_day(window["entry_utc"]), local_day(window["exit_utc"]))
            result[sid] = change, reason
    return result, sha256(raw).hexdigest()


def screen(stats, thresholds):
    if stats["months"] < thresholds["minimum_months"]:
        return "INSUFFICIENT_OBSERVED_MONTHS"
    if (stats["mean_rule_excess"] < thresholds["minimum_mean_excess"]
            or stats["positive_fraction"] <= thresholds["minimum_positive_month_fraction_exclusive"]
            or (thresholds["positive_both_halves"] and
                (stats["first_half_mean"] <= 0 or stats["second_half_mean"] <= 0))):
        return "DID_NOT_MEET_FROZEN_THRESHOLDS"
    return "MET_FROZEN_THRESHOLDS"


def check_cohort(month, observed, sealed):
    if any(sealed.get(key) != value for key, value in observed.items()):
        raise ValueError(f"{month} evaluation cohort differs from its input seal")


def overlapping_windows(windows, compared_months):
    intervals = {
        month: (datetime.fromisoformat(windows[month]["entry_utc"]),
                datetime.fromisoformat(windows[month]["exit_utc"]))
        for month in sorted(compared_months)
    }
    overlaps = []
    for first, second in combinations(intervals, 2):
        start = max(intervals[first][0], intervals[second][0])
        end = min(intervals[first][1], intervals[second][1])
        if start < end:
            overlaps.append({"months": [first, second], "start_utc": start.isoformat(), "end_utc": end.isoformat()})
    return overlaps


def outcome_detail(panels, rank_rows, variant):
    """Retain unranked securities and coverage details without changing the comparison."""
    indexed = {(row["month"], row["security_id"]): row for row in rank_rows}
    details = list(rank_rows)
    coverage = defaultdict(lambda: defaultdict(lambda: {"total": 0, "observed": 0, "missing_reasons": Counter()}))
    for row in panels:
        month, sid = row["month"], row["security_id"]
        ranked = indexed.get((month, sid))
        if ranked is None:
            group = "outside_scoreable_pool"
            details.append({"month": month, "variant": variant, "security_id": sid,
                            "ticker": row["historical_ticker"], "rank": None, "score": None,
                            "third": "", "candidate": False, "historical_sic2": industry(row),
                            "return": row["gross_return"], "outcome_reason": row["outcome_reason"]})
        else:
            group = "candidate" if ranked["candidate"] else "other_scoreable"
        counts = coverage[month][group]
        counts["total"] += 1
        if row["gross_return"] is None:
            counts["missing_reasons"][row["outcome_reason"]] += 1
        else:
            counts["observed"] += 1
    details.sort(key=lambda row: (row["month"], row["rank"] is None, row["rank"] or 0, row["security_id"]))
    return details, coverage


def evaluate(schedule, monthly_root, outcome_root, output, *, verify=False):
    require_external_output(OUT, schedule, monthly_root, outcome_root, output)
    schedule_digest = sha(schedule)
    registered = load_schedule(schedule)
    if sha(schedule) != schedule_digest:
        raise ValueError("Registered sample schedule changed during verification")
    spec = registered["specification"]
    current = now()
    first_open = datetime.fromisoformat(spec["first_outcome_opening_utc"])
    if current < first_open:
        return {"status": "OUTCOMES_SEALED_UNTIL_REGISTERED_EXIT", "earliest_review_utc": first_open.isoformat(),
                "outcomes_read": False}
    ready, dispositions = {}, {}
    for month in spec["windows"]:
        board = monthly_root / f"{month}-月末归档" / "结果"
        if not (board / "独立复查输入封存.json").is_file():
            dispositions[month] = "INPUT_SEAL_ABSENT"
            continue
        checked = seal(month, board, schedule)
        dispositions[month] = checked["status"]
        if checked["status"] == "SEALED_INPUTS_READY":
            ready[month] = (board, checked)
    if len(ready) < spec["thresholds"]["minimum_months"]:
        return {"status": "INSUFFICIENT_SEALED_MONTHS", "sealed_months": len(ready),
                "month_status": dispositions, "outcomes_read": False}
    if verify and not output.is_dir():
        raise FileNotFoundError(f"Evaluation to verify is missing: {output}")
    if not verify and output.exists():
        raise FileExistsError(f"Evaluation already present: {output}")

    input_panels, cohorts, input_evidence = {}, {}, {}
    for month, (board, checked) in ready.items():
        if checked["schedule_sha256"] != schedule_digest:
            raise ValueError(f"{month} monthly input seal used a different sample schedule")
        seal_bytes = (board / "独立复查输入封存.json").read_bytes()
        if json.loads(seal_bytes) != checked:
            raise ValueError(f"{month} monthly input seal changed during verification")
        path = board / "已绑定月度输入.csv"
        rows, manifest, current_manifest = read_board_input(path, month, require_fiscal_evidence=True)
        current_input = manifest["history_csv_sha256"]
        if (current_input != checked["input_sha256"]
                or current_manifest != checked["input_manifest_sha256"]):
            raise ValueError(f"{month} monthly input changed after its seal was verified")
        input_evidence[month] = {"seal_sha256": sha256(seal_bytes).hexdigest(),
                                 "input_sha256": current_input, "input_manifest_sha256": current_manifest}
        ranked = ranks(rows, spec["variant"], trial=False)
        cohorts[month] = cohort_identity([sid for sid, _ in ranked], top_ids(ranked))
        check_cohort(month, cohorts[month], checked)
        input_panels[month] = rows

    outcomes_opened, panels = {}, []
    for month, rows in input_panels.items():
        _, checked = ready[month]
        window = spec["windows"][month]
        folder = outcome_root / month
        values = {}
        if folder.is_dir():
            values, digest = outcome_archive(folder, window, month, checked["input_sha256"], rows, current)
            outcomes_opened[month] = digest
        else:
            dispositions[month] = "OUTCOME_ARCHIVE_MISSING"
        for row in rows:
            change, reason = values.get(row["security_id"], (None, "OUTCOME_ARCHIVE_MISSING"))
            panels.append({**row, "entry_utc": window["entry_utc"], "exit_utc": window["exit_utc"],
                           "historical_sic": row.get("historical_sic", ""), "gp_archive_assumed_utc": "",
                           "gross_return": change, "outcome_reason": reason})
    stats, rank_rows = compare(panels, [spec["variant"]])
    by_month = defaultdict(list)
    for row in rank_rows:
        by_month[row["month"]].append(row)
    for month, cohort in cohorts.items():
        scores = by_month[month]
        actual = cohort_identity([r["security_id"] for r in scores], [r["security_id"] for r in scores if r["candidate"]])
        check_cohort(month, actual, cohort)
    usable = {r["month"] for r in stats if r["can_compare"]}
    for month in outcomes_opened:
        dispositions[month] = "OUTCOME_COMPARED" if month in usable else "OUTCOME_COVERAGE_INSUFFICIENT"
    result = summary(stats, spec["variant"], usable)
    status = screen(result, spec["thresholds"])
    detail_rows, outcome_coverage = outcome_detail(panels, rank_rows, spec["variant"])
    proof = {"status": status, "schedule_sha256": schedule_digest, "rule_sha256": spec["rule_sha256"],
             "sealed_months": len(ready), "month_status": dispositions, "compared_months": sorted(usable),
             "overlapping_compared_windows": overlapping_windows(spec["windows"], usable),
             "outcomes_read": bool(outcomes_opened), "outcome_receipts_sha256": outcomes_opened,
             "verified_input_evidence": input_evidence, "verified_cohorts": cohorts,
             "outcome_coverage": outcome_coverage, "metrics": result}
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent, prefix=".prospective-evaluation-") as folder:
        stage = Path(folder) / "result"
        stage.mkdir()
        write_csv(stage / "月度结果.csv", stats)
        write_csv(stage / "逐股结果.csv", detail_rows)
        proof["monthly_rows_sha256"] = sha(stage / "月度结果.csv")
        proof["ranks_sha256"] = sha(stage / "逐股结果.csv")
        write_json(stage / "汇总.json", proof)
        require_external_output(OUT, output)
        if verify:
            for name in ("月度结果.csv", "逐股结果.csv", "汇总.json"):
                saved = output / name
                if saved.is_symlink() or sha(saved) != sha(stage / name):
                    raise ValueError(f"Evaluation differs from replayed source evidence: {name}")
        else:
            os.rename(stage, output)
    if verify:
        return {**proof, "archive_verification": "REBUILT_AND_MATCHED"}
    return proof


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for parameter in ("schedule", "monthly-root", "outcome-root", "output"):
        parser.add_argument("--" + parameter, type=Path, required=True)
    parser.add_argument("--verify", action="store_true", help="Recompute an existing evaluation from source evidence")
    args = parser.parse_args()
    result = evaluate(args.schedule, args.monthly_root, args.outcome_root, args.output, verify=args.verify)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
