"""Monthly ranking and forward evaluation for normalized local snapshots."""

from bisect import bisect_left, bisect_right
from contextlib import contextmanager
import csv
from datetime import date, timedelta
import json
import math
from pathlib import Path
import re
import statistics
import tempfile

from . import pilot_core as core
from .io_contract import clock, day, number, read_calendar, read_inputs, read_json, records, sha_file, sid, status, validate_bundle

METHOD = "NEXT_OPEN_TO_OPEN20_TOTAL_RETURN_V1"
FACTOR_KEYS = (*core.SCORED_KEYS, "rsi14", "natr14")
FORMULA_FILE = Path(__file__).resolve().parent.parent / "contracts" / "公式来源.json"
MONTH_FIELDS = ("as_of", "cutoff", "eligible", "liquid", "selected", "scored", "state", "reason")
RAW_FIELDS = ("as_of", "cutoff", "security_id", "factor", "raw", "state", "reason", "formula_version")
RANK_FIELDS = ("as_of", "cutoff", "security_id", "turnover60", "score", "rank", "state", *core.SCORED_KEYS)
EVAL_FIELDS = ("as_of", "entry_session", "exit_session", "cohort", "chosen", "fee_bps", "state",
               "top20_net", "momentum_top20_net", "same_cohort_net", "spearman_ic", "reason")


def parse_config(path):
    config = read_json(path)
    if (config["market"], config["liquidity_sessions"], config["forward_sessions"], config["seed_session"],
            config["decision_delay_minutes"]) != ("NASDAQ_COMMON_USD", 60, 20, "2018-01-02", 240):
        raise ValueError("config conflicts with the fixed pilot contract")
    start, end = [day(config[key] + "-01") for key in ("start_month", "end_month")]
    if not day("2021-01-01") <= start <= end <= day("2025-12-01"):
        raise ValueError("month range must be inside 2021-01 through 2025-12")
    if type(config["pool_size"]) is not int or not 1 <= config["pool_size"] <= 400:
        raise ValueError("pool_size must be from 1 to 400")
    if not 0.8 <= config["minimum_complete_fraction"] <= 1:
        raise ValueError("minimum_complete_fraction must be from 0.8 to 1")
    weights = config["weights"]
    if (set(weights) != set(core.SCORED_KEYS)
            or any(type(w) not in (int, float) or not 0 < w <= 1 for w in weights.values())
            or not math.isclose(math.fsum(weights.values()), 1.0)):
        raise ValueError("positive weights for the four scored factors must sum to one")
    if config["diagnostics"] != list(FACTOR_KEYS[4:]) or config["fees_round_trip_bps"] != [0, 20, 50]:
        raise ValueError("diagnostics or cost sensitivity differ from the pilot contract")
    return config


def month_schedule(calendar, config):
    sessions = list(calendar)
    if day(config["seed_session"]) not in calendar:
        raise ValueError("calendar must contain the fixed seed, 2018-01-02")
    ends = {s.isoformat()[:7]: s for s in sessions}
    start, end = config["start_month"], config["end_month"]
    dates = []
    year, month = map(int, start.split("-"))
    while (key := f"{year:04d}-{month:02d}") <= end:
        d = ends.get(key)
        next_index = bisect_right(sessions, d) if d else len(sessions)
        if d is None or next_index == len(sessions) or sessions[next_index].month == d.month:
            raise ValueError(f"need complete calendar including the next trading month after {key}")
        cutoff = calendar[d][1] + timedelta(minutes=config["decision_delay_minutes"])
        if cutoff >= calendar[sessions[next_index]][0]:
            raise ValueError(f"signal cutoff must precede the next regular session on {key}")
        dates.append((d, cutoff, next_index))
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return sessions, dates


def factors(bars, sessions, reports, d, cutoff, seed, listed):
    post_listing = sessions[bisect_left(sessions, listed):]
    mom = core.momentum(bars, post_listing, d, cutoff)
    # Anchor expected coverage to the listing calendar. Claude's routine treats
    # dates before the first explicit observation as pre-coverage.
    horizon_year, horizon_month = divmod(d.year * 12 + d.month - 12, 12)
    high_start = date(horizon_year, horizon_month + 1, 1)
    high_sessions = post_listing[bisect_left(post_listing, high_start):]
    high = (core.Value(None, core.HELD, "MISSING_EXPECTED_WINDOW_START")
            if high_sessions and high_sessions[0] not in bars
            else core.high52(bars, post_listing, d, cutoff))
    expected = bisect_left(post_listing, max(seed, listed))
    if expected < len(post_listing) and post_listing[expected] not in bars:
        rsi = natr = core.Value(None, core.HELD, "MISSING_EXPECTED_SEED")
    else:
        rsi, natr = core.technical(bars, post_listing, d, cutoff, seed)
    gross, ocf = core.financial(reports, d, cutoff)
    return dict(zip(FACTOR_KEYS, (mom, high, gross, ocf, rsi, natr), strict=True))


def rank_month(d, cutoff, history, universe, market, financial, config, versions, *, raw_only=False):
    month = {"as_of": d, "cutoff": cutoff.isoformat(), "eligible": 0, "liquid": 0, "selected": 0,
             "scored": 0, "state": "HELD", "reason": ""}
    ranks, raws = [], []
    if d not in universe:
        month["reason"] = "MISSING_CENSUS"
        return month, ranks, raws
    members = universe[d]
    month["eligible"] = sum(eligible for eligible, _, _ in members.values())
    if any(at > cutoff for _, _, at in members.values()):
        month["reason"] = "LATE_CENSUS"
        return month, ranks, raws
    liquid, blocked = {}, 0
    for security, (eligible, listed, _) in members.items():
        if not eligible:
            continue
        start = max(bisect_left(history, listed), len(history) - config["liquidity_sessions"])
        median = core.liquidity_rank(market.get(security, {}), history[start:], cutoff)
        if median.state == core.FINITE:
            liquid[security] = median.raw
        elif median.state == core.HELD:
            blocked += 1
    month["liquid"] = len(liquid)
    if blocked:
        month["reason"] = f"UNKNOWN_LIQUIDITY_{blocked}"
        return month, ranks, raws
    chosen = sorted(liquid, key=lambda security: (-liquid[security], security))[:config["pool_size"]]
    seed = day(config["seed_session"])
    features = {}
    for security in chosen:
        result = factors(market.get(security, {}), history, financial.get(security, []), d, cutoff,
                         seed, members[security][1])
        features[security] = result
        for key, value in result.items():
            raws.append((d, cutoff.isoformat(), security, key, value.raw, value.state, value.reason, versions[key]))
    if raw_only:
        month.update(selected=len(chosen), state="RAW_ONLY",
                     reason="OK" if len(chosen) == config["pool_size"] else "POOL_BELOW_CONFIGURED_SIZE")
        return month, ranks, raws
    scores = core.score_features(features, config["weights"])
    complete = sum(value["state"] == core.FINITE for value in scores.values())
    month.update(selected=len(chosen), scored=complete)
    if len(chosen) < config["pool_size"]:
        month["reason"] = "POOL_BELOW_CONFIGURED_SIZE"
    elif complete / len(chosen) < config["minimum_complete_fraction"]:
        month["reason"] = "INSUFFICIENT_SCORE_COVERAGE"
    else:
        month.update(state="READY", reason="OK")
        for security in chosen:
            result = scores[security]
            ranks.append((d, cutoff.isoformat(), security, liquid[security], result["score"], result["rank"],
                          result["state"], *(result["contributions"].get(k) for k in core.SCORED_KEYS)))
    return month, ranks, raws


def write_rows(path, fields, rows):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(fields)
        writer.writerows(rows)


def write_json(path, obj):
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n",
                    encoding="utf-8")


def checked_receipt(directory, expected):
    receipt = read_json(directory / "receipt.json")
    digests = receipt["outputs"]
    if set(digests) != set(expected) or any(sha_file(directory / f) != digests[f] for f in expected):
        raise ValueError("output receipt digest mismatch")
    return receipt


@contextmanager
def new_output(root, run_id):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", run_id):
        raise ValueError("invalid run ID")
    root.mkdir(parents=True, exist_ok=True)
    target, lock = root / run_id, root / f".{run_id}.lock"
    try:
        lock.mkdir()
    except FileExistsError as exc:
        raise ValueError(f"run is locked: {run_id}") from exc
    try:
        if target.exists() or target.is_symlink():
            raise ValueError(f"run already exists: {run_id}")
        with tempfile.TemporaryDirectory(dir=root, prefix=f".{run_id}.") as tmp:
            stage = Path(tmp) / "results"
            stage.mkdir()
            yield stage
            stage.rename(target)
    finally:
        lock.rmdir()


def snapshot(root, *, outcomes=False):
    root = root.resolve()
    digest = sha_file(root / "manifest.json")
    manifest = validate_bundle(root, outcomes=outcomes)
    if sha_file(root / "manifest.json") != digest:
        raise ValueError("manifest changed during validation")
    return root, manifest, digest


def verify_unchanged(root, manifest, digest, tables):
    if sha_file(root / "manifest.json") != digest or any(
        sha_file(root / table) != manifest["files"][table] for table in tables
    ):
        raise ValueError("snapshot changed while it was being read")


def run_rank(input_root, output_root, run_id, config, *, raw_only=False):
    root, manifest, digest = snapshot(input_root)
    calendar, universe, market, financial = read_inputs(root, manifest)
    sessions, schedule = month_schedule(calendar, config)
    release = read_json(FORMULA_FILE)
    versions = {key: release["factors"][key]["pilot_version"] for key in FACTOR_KEYS}
    months, raw_rows, rank_rows = [], [], []
    for d, cutoff, next_index in schedule:
        month, ranks, raws = rank_month(d, cutoff, sessions[:next_index], universe, market, financial, config,
                                        versions, raw_only=raw_only)
        months.append([month[f] for f in MONTH_FIELDS])
        raw_rows.extend(raws)
        rank_rows.extend(ranks)
    verify_unchanged(root, manifest, digest, ("calendar.csv", "universe.csv", "market.csv", "fundamentals.csv"))
    with new_output(output_root, run_id) as stage:
        write_rows(stage / "months.csv", MONTH_FIELDS, months)
        write_rows(stage / "raw_factors.csv", RAW_FIELDS, raw_rows)
        output_names = ["months.csv", "raw_factors.csv"]
        if not raw_only:
            write_rows(stage / "ranks.csv", RANK_FIELDS, rank_rows)
            output_names.append("ranks.csv")
        outputs = {f: sha_file(stage / f) for f in output_names}
        write_json(stage / "receipt.json",
                   {"mode": "raw" if raw_only else "rank", "run_id": run_id, "config": config, "snapshot_id": manifest["snapshot_id"],
                    "manifest_sha256": digest,
                    "ranking_input": {**manifest, "files": {k: v for k, v in manifest["files"].items() if k != "outcomes.csv"}},
                    "formula_sha256": sha_file(FORMULA_FILE), "outputs": outputs,
                    "code_sha256": {p.name: sha_file(p) for p in sorted(Path(__file__).parent.glob("*.py"))},
                    "ready_months": sum(row[6] == "READY" for row in months), "planned_months": len(months)})
    return output_root / run_id


def read_outcomes(root):
    outcomes = {}
    for row in records(root, "outcomes.csv"):
        key = (day(row["as_of"]), sid(row["security_id"]))
        result = (day(row["entry_session"]), day(row["exit_session"]), clock(row["known_at"]),
                  status(row["status"]), number(row["forward_total_return"]))
        if (key in outcomes or row["method"] != METHOD or result[0] <= key[0] or result[1] <= result[0]
                or (result[3] != "VALID") != (result[4] is None)
                or result[4] is not None and result[4] < -1):
            raise ValueError(f"invalid or duplicate normalized forward outcome {key}")
        outcomes[key] = result
    return outcomes


def read_output_rows(path):
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def net_return(gross, bps):
    half_side = bps / 20_000
    return (1.0 + gross) * (1.0 - half_side) / (1.0 + half_side) - 1.0


def evaluate(input_root, ranking, output_root, run_id):
    ranking = ranking.resolve()
    ranking_digest = sha_file(ranking / "receipt.json")
    prior = checked_receipt(ranking, ("months.csv", "raw_factors.csv", "ranks.csv"))
    root, manifest, digest = snapshot(input_root, outcomes=True)
    if digest != prior["manifest_sha256"]:
        # Permit post-ranking delivery of labels, while proving the four ranking files match.
        rank_manifest = {**manifest, "files": {k: v for k, v in manifest["files"].items() if k != "outcomes.csv"}}
        original = prior.get("ranking_input")
        if original != rank_manifest:
            raise ValueError("evaluation bundle does not match the ranking inputs")
    config = prior["config"]
    calendar = read_calendar(root)
    sessions = list(calendar)
    outcomes = read_outcomes(root)
    ranks, momentum = {}, {}
    for row in read_output_rows(ranking / "ranks.csv"):
        if row["state"] == core.FINITE:
            ranks.setdefault(day(row["as_of"]), {})[row["security_id"]] = (int(row["rank"]), float(row["score"]))
    for row in read_output_rows(ranking / "raw_factors.csv"):
        if row["factor"] == "mom12_1" and row["state"] == core.FINITE:
            momentum.setdefault(day(row["as_of"]), {})[row["security_id"]] = float(row["raw"])
    rows = []
    for row in read_output_rows(ranking / "months.csv"):
        d = day(row["as_of"])
        start = bisect_right(sessions, d)
        end = start + config["forward_sessions"]
        cohort = ranks.get(d, {})
        reason = ""
        ent = sessions[start] if start < len(sessions) else None
        ext = sessions[end] if end < len(sessions) else None
        if row["state"] != "READY":
            reason = "RANKING_MONTH_HELD"
        elif not ent or not ext:
            reason = "FORWARD_CALENDAR_INCOMPLETE"
        returns = {}
        if not reason:
            for security in cohort:
                label = outcomes.get((d, security))
                if (not label or label[:2] != (ent, ext) or label[2] < calendar[ext][0] or label[3] != "VALID"):
                    reason = "UNVERIFIED_COHORT_OUTCOME"
                    break
                returns[security] = label[4]
        if reason:
            rows.append((d, ent, ext, len(cohort), 0, None, "HELD", None, None, None, None, reason))
            continue
        n = max(1, math.ceil(len(cohort) / 5))
        top = sorted(cohort, key=lambda s: cohort[s][0])[:n]
        baseline = sorted(cohort, key=lambda s: (-momentum[d][s], s))[:n]
        ic = None
        scores = {s: score for s, (_, score) in cohort.items()}
        if len(set(scores.values())) > 1 and len(set(returns.values())) > 1:
            pa, pb = core.percentile(scores), core.percentile(returns)
            ic = statistics.correlation([pa[s] for s in sorted(returns)], [pb[s] for s in sorted(returns)])
        for bps in config["fees_round_trip_bps"]:
            groups = (top, baseline, cohort)
            values = [statistics.mean(net_return(returns[s], bps) for s in group) for group in groups]
            rows.append((d, ent, ext, len(cohort), n, bps, "READY", *values, ic, "OK"))
    verify_unchanged(root, manifest, digest, ("calendar.csv", "outcomes.csv"))
    if sha_file(ranking / "receipt.json") != ranking_digest:
        raise ValueError("ranking receipt changed during evaluation")
    checked_receipt(ranking, ("months.csv", "raw_factors.csv", "ranks.csv"))
    with new_output(output_root, run_id) as stage:
        write_rows(stage / "evaluation.csv", EVAL_FIELDS, rows)
        write_json(stage / "receipt.json",
                   {"mode": "evaluate", "run_id": run_id, "ranking_receipt_sha256": ranking_digest,
                    "manifest_sha256": digest, "method": METHOD,
                    "outputs": {"evaluation.csv": sha_file(stage / "evaluation.csv")}})
    return output_root / run_id
