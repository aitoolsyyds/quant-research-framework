"""Reuse published daily6 raw values only after cohort, clock and independent checks."""

import argparse
from collections import Counter
from datetime import datetime, timedelta
from decimal import localcontext
import gzip
import json
import math
from pathlib import Path
import subprocess
from tempfile import NamedTemporaryFile, TemporaryDirectory

from audit_first_fiscal_reuse import ROOT, hash_file
from cross_reference_audit import month_roster
from fiscal_independent_202503 import checked
from formulaic_daily6_cohort import expects_hold, market_leaf, oracle_class, read_scope


def accepted_slots():
    events = ROOT.parent / "因子研究与量化选股/中控/新中控接手_2026-12-01/验收记录.jsonl"
    result = {}
    with events.open() as stream:
        for event in map(json.loads, stream):
            if event.get("event") != "OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1":
                continue
            for name in event["slots"]:
                _, bucket, year = name.split(".")
                if 2021 <= int(year) <= 2025:
                    k = int(year), int(bucket)
                    assert k not in result
                    result[k] = name, event["evidence"]
    return result


def legacy_result(acceptance_pin, task):
    acceptance = json.loads(checked(acceptance_pin).read_text())
    assert acceptance["task_id"] == task and not acceptance["effects"]
    isolated = acceptance.get("isolated_v12_validation")
    if isolated is not None:
        assert checked(isolated["actual_exit"]).read_text().strip() == "0"
        check_pin = isolated["receipt"]
    else:
        check_pin = acceptance.get("receipt") or acceptance.get("B_receipt")
        if check_pin is None:
            check_pin = acceptance["independent_B"]["receipt"]
    check = json.loads(checked(check_pin).read_text())
    books = check["observed"]["counts"]
    assert check["status"] == "passed" and check["complete"] and not check["effects"]
    _, bucket, year = task.split(".")
    assert (check["scope"]["serial"]["year"], check["scope"]["serial"]["bucket"]) == (year, int(bucket))
    if isolated is None:
        assert check["task_id"] == task
        if "identity" in acceptance:
            assert check["task_identity"] == acceptance["identity"]
    assert books["structure"]["checked"] == acceptance["keys"] and not books["structure"]["differences"]
    assert books["numeric"]["checked"] == acceptance["samples"] and not books["numeric"]["differences"]
    pins = {Path(p["path"]).name: p for p in check["observed"]["pins"]}
    old_pin = pins["RESULT_READY.json"]
    assert any(artifact["path"] == old_pin["path"] and artifact["sha256"] == old_pin["sha256"]
               for artifact in check["artifacts"])
    ready = json.loads(checked(old_pin).read_text())
    assert ready["keys"] == acceptance["keys"] and ready["request"] == pins["REQUEST.json"]
    if "canonical_key_sha256" in acceptance:
        assert ready["canonical_key_sha256"] == acceptance["canonical_key_sha256"]
    extra_manifest = acceptance.get("manifest") or acceptance.get("production", {}).get("manifest")
    if extra_manifest is not None:
        assert extra_manifest["sha256"] == old_pin["sha256"]
    assert ready["scope"]["basis"] == "next_XNAS_close_plus_one_second"
    prior = json.loads(checked(pins["EXPECTED_READY.json"]).read_text())
    sample_keys = {tuple(v["key"]) for v in prior["values"]}
    assert len(sample_keys) == prior["sample_count"] == books["numeric"]["checked"]
    return ready, sample_keys, old_pin


def compare_row(row, day, native, source, leaf, cal, point, by_date, old_samples, ctx):
    oracle, formula = ctx
    signal = cal[point]["input_ready_at"]
    ready = datetime.fromisoformat(signal)
    last = row["latest_input_available_at"]
    last_required = row["latest_required_at"]
    if (datetime.fromisoformat(row["signal_available_at"]) != ready + timedelta(seconds=1)
            or row["qualification_model_at"] != signal
            or (last and datetime.fromisoformat(last) > ready)
            or (last_required and datetime.fromisoformat(last_required) > ready)
            or row["actual_available_at"] is not None or row["actual_published_at"] is not None):
        return "CLOCK_MISMATCH"
    for dep in row["dependencies"]:
        _, state, at, loc = leaf(native, by_date[dep["observation"]], dep["field"])
        original = dep["locator"]
        if (datetime.fromisoformat(at) > ready
                or (isinstance(original, int) and original != loc)
                or (not isinstance(original, int) and not (
                    isinstance(original, list) and original[0] == "NO_OBSERVATION_IN_ACCEPTED_CENSUS"
                    and isinstance(loc, list) and state == "SOURCE_NULL"))):
            return "LEAF_CLOCK_OR_LOCATOR_MISMATCH"
    if (day, int(native.split(":")[1]), source, row["component_id"]) in old_samples:
        return "PRESPECIFIED_SAMPLE_REUSED"
    held = expects_hold(source.rsplit(":", 1)[-1], leaf, native, point)
    expected = None if held else oracle.ev(formula, native, point)
    state = "HELD" if held else "SOURCE_NULL" if expected is None else "FINITE"
    if state != row["state"]:
        return "INDEPENDENT_STATE_MISMATCH"
    got = row["raw"]
    if (got is None) != (expected is None) or (got is not None and
            not math.isclose(got, float(expected), rel_tol=1e-12, abs_tol=1e-12)):
        return "INDEPENDENT_NUMBER_MISMATCH"
    return "INDEPENDENT_CURRENT_TAPE"


def adopt_bucket(year, bucket, evidence, scope, rosters):
    (capsule_pin, _, _, runtime, arrays, output, _, position, columns, calendar, by_date,
     versions, scope_path, unsigned) = scope
    assert bucket not in unsigned
    task, authority = evidence
    dest = ROOT / "runs" / f"formulaic-daily6-adopted-{year}-{bucket:02d}"
    roster_hashes = {month: data[1] for month, data in rosters.items()}
    if dest.exists():
        receipt = json.loads((dest / "receipt.json").read_text())
        assert receipt["acceptance"] == authority and receipt["input_capsule"] == capsule_pin
        assert receipt["roster_sha256"] == roster_hashes
        assert receipt["adopted_sha256"] == hash_file(dest / "adopted.jsonl.gz")
        assert receipt["issues_sha256"] == hash_file(dest / "issues.json")
        return receipt
    old, prior_samples, result_pin = legacy_result(authority, task)
    expected = {}
    for day, state in output.items():
        roster = rosters[day[:7].replace("-", "")][0]
        for n in roster:
            if n % 64 == bucket and n in position and int(state[position[n]]) == 1:
                expected.setdefault(n, set()).add(day)
    leaf = market_leaf(arrays, columns, calendar)
    oracles = {}
    oracle_pins = {}
    for source in versions:
        kind = source.rsplit(":", 1)[-1]
        evaluator, pin = oracle_class(kind, leaf, len(calendar))
        oracles[source] = evaluator, runtime.c.SPECS[source]["exact_formula"]["expression_tree"]
        oracle_pins[source] = pin
    parts = {p["native"]: p["pin"] for p in old["partitions"]}
    proofs = {str(n): parts[n] for n in expected if n in parts}
    adopted, states, issues = Counter(), Counter(), []
    with TemporaryDirectory(dir=dest.parent, prefix=".daily6-adopt-") as scratch:
        stage = Path(scratch) / "result"
        stage.mkdir()
        raw = stage / "adopted.jsonl.gz"
        with gzip.open(raw, "wt", compresslevel=3) as stream, localcontext() as decimal:
            decimal.prec = 100
            for n, days in sorted(expected.items()):
                wanted = {(day, source) for day in days for source in versions}
                native = f"SHARADAR:{n}"
                assert native in columns
                for oracle, _ in oracles.values():
                    oracle.memo.clear()
                source_pin = parts.get(n)
                if source_pin is not None:
                    matched = set()
                    with gzip.open(checked(source_pin), "rt") as previous:
                        for row in map(json.loads, previous):
                            day, source = row["period_id"], row["source_id"]
                            if (day, source) not in wanted:
                                continue
                            assert (day, source) not in matched
                            assert row["security_id"] == native and row["native_security_id"] == n
                            matched.add((day, source))
                            if row["project_version"] != versions[source]:
                                disposition = "OLDER_FORMULA_VERSION"
                            else:
                                assert row["origin"] == "REAL" and row["component_id"] == "raw"
                                disposition = compare_row(row, day, native, source, leaf, calendar, by_date[day],
                                                          by_date, prior_samples, oracles[source])
                            if disposition not in ("PRESPECIFIED_SAMPLE_REUSED", "INDEPENDENT_CURRENT_TAPE"):
                                issues.append([day, native, source, disposition])
                                continue
                            adopted[disposition] += 1
                            states[row["state"]] += 1
                            stream.write(json.dumps({"period_id": day, "security_id": native, "source_id": source,
                                                     "component_id": "raw", "raw": row["raw"], "state": row["state"],
                                                     "exact_fraction": row["exact_fraction"],
                                                     "project_version": versions[source],
                                                     "original_signal_at": row["signal_available_at"],
                                                     "archive_signal_at": calendar[by_date[day]]["input_ready_at"],
                                                     "latest_input_available_at": row["latest_input_available_at"],
                                                     "method": disposition}, ensure_ascii=False, allow_nan=False) + "\n")
                    wanted -= matched
                issues.extend([day, native, source, "MISSING_OLD_KEY"] for day, source in sorted(wanted))
        target = sum(map(len, expected.values())) * len(versions)
        assert target == adopted.total() + len(issues) and adopted.total() == states.total()
        issue_path = stage / "issues.json"
        issue_path.write_text(json.dumps(issues, ensure_ascii=False, indent=2) + "\n")
        receipt = {"task": task, "target_keys": target, "adopted_keys": adopted.total(), "open_keys": len(issues),
                   "methods": dict(adopted), "states": dict(states),
                   "issues": dict(Counter(r[-1] for r in issues)), "acceptance": authority,
                   "legacy_result": result_pin, "legacy_partitions": proofs, "input_capsule": capsule_pin,
                   "roster_sha256": roster_hashes, "oracle_pins": oracle_pins,
                   "original_axis_sha256": hash_file(scope_path), "adopted_sha256": hash_file(raw),
                   "issues_sha256": hash_file(issue_path), "actual_historical_publication_verified": False}
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        stage.rename(dest)
    return receipt


def run(years, only_bucket):
    authority = accepted_slots()
    for year in years:
        scope = read_scope(year)
        rosters = {f"{year}{m:02d}": month_roster(f"{year}{m:02d}") for m in range(1, 13)}
        totals, states, records, failed = Counter(), Counter(), {}, {}
        for (y, bucket), evidence in sorted(authority.items()):
            if y != year or (only_bucket is not None and only_bucket != bucket):
                continue
            if int(subprocess.check_output(["sysctl", "-n", "kern.memorystatus_vm_pressure_level"])) > 1:
                raise SystemExit(f"Resume daily6 adoption when memory pressure falls ({year}/{bucket})")
            try:
                row = adopt_bucket(year, bucket, evidence, scope, rosters)
            except (AssertionError, KeyError, OSError, ValueError) as error:
                if only_bucket is not None:
                    raise
                failed[str(bucket)] = {"error": f"{type(error).__name__}: {error}", "acceptance": evidence[1]}
                print({"task": evidence[0], "failure": failed[str(bucket)]["error"]}, flush=True)
                continue
            p = ROOT / "runs" / f"formulaic-daily6-adopted-{year}-{bucket:02d}/receipt.json"
            records[str(bucket)] = {"receipt": str(p.relative_to(ROOT)), "sha256": hash_file(p)}
            totals.update({k: row[k] for k in ("target_keys", "adopted_keys", "open_keys")})
            states.update(row["states"])
            print({k: row[k] for k in ("task", "adopted_keys", "open_keys", "issues")}, flush=True)
        if only_bucket is None:
            folder = ROOT / "handoff"
            path = folder / f"Formulaic日频六项旧值采用_{year}.json"
            with NamedTemporaryFile(mode="w", dir=folder, delete=False) as stream:
                json.dump({"year": year, "buckets": records, "totals": dict(totals), "states": dict(states),
                           "failed_buckets": failed},
                          stream, ensure_ascii=False, indent=2)
                stream.write("\n")
            Path(stream.name).replace(path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--year", type=int, choices=range(2021, 2026))
    parser.add_argument("--bucket", type=int, choices=range(64))
    args = parser.parse_args()
    if args.bucket is not None and args.year is None:
        parser.error("specify --year with --bucket")
    run([args.year] if args.year else range(2021, 2026), args.bucket)
