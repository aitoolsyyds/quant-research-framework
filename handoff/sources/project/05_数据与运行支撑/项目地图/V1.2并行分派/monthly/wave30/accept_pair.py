"""Independently verify the native daily/monthly pair and post both events together."""
from collections import Counter
from datetime import datetime, timezone
import fcntl
from fractions import Fraction
import gzip
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import sys
import time

from bind_pair import DAY, DAY_OWNER, MONTH, MONTH_OWNER, PROOF
from follow_technical import CONTROLLER_CHAT, RUN
from pair_journal import HERE, LANES, original, recover_owned, transaction, writers


pin, read, checked, save = original.pin, original.read, original.checked, original.save
LOCK = LANES / "v12-heavy.lock"


def native_waits(job, scopes):
    pair_ref = pin(job / "RESULT.json")
    pair = checked(pair_ref)
    parent_ref = pin(job / "WAIT.json")
    parent = checked(parent_ref)
    lease = checked(pair["acquisition"])
    launch = checked(parent["launch"])
    assert parent["source"] == "ACTUAL_PARENT_WAIT" and parent["native_exit"] == 0
    assert parent["controller_result"] == pair_ref and parent["pid"] == launch["pid"] == lease["pid"]
    assert launch["argv"][4] == str(job.parents[1] / "controller.py")
    assert pair["status"] == "PASS_PAIR" and pair["production"] and not pair["problems"]
    assert pair["shared_fd_closed"] and not pair["explicit_unlock"] and not pair["formal_write"]
    assert pair["drain"]["all_other_openers_gone"] and not pair["drain"]["other_openers"]
    assert pair["daily_plan"]["task"] == scopes["daily"]
    assert lease["lock"] == str(LOCK)
    assert set(pair["waits"]) == set(pair["business"]) == set(scopes)
    for role, scope in scopes.items():
        wait = read(job / f"{role}.exit.json")
        started = checked(wait["launch"])
        assert wait == pair["waits"][role] and wait["source"] == "OWN_SUBPROCESS_WAIT"
        assert wait["native_exit"] == 0 and not wait["interruption"]
        assert started["pid"] == wait["pid"] and started["parent"] == parent["pid"]
        assert started["inherited_fd"] == lease["fd"]
        assert datetime.fromisoformat(lease["at"]) <= datetime.fromisoformat(wait["at"])
        assert datetime.fromisoformat(wait["at"]) <= datetime.fromisoformat(pair["drain"]["at"])
        check_receipt = checked(pair["business"][role]["receipt"])
        assert check_receipt["task_id"] == scope
    assert datetime.fromisoformat(pair["drain"]["at"]) <= datetime.fromisoformat(parent["at"])
    return pair, parent_ref, pair_ref, lease


def release_record(path, pair_ref, parent_ref, lease):
    identity = {"path": str(LOCK), "device": lease["device"], "inode": lease["inode"]}
    link = dict(pair_result=pair_ref, parent_actual_wait=parent_ref, **identity)
    if path.is_file():
        found = read(path)
        assert all(found[key] == val for key, val in link.items())
        assert found["acquired"] and found["closed"] and found["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
        return pin(path)
    with LOCK.open("rb") as handle:
        stat = os.fstat(handle.fileno())
        assert (stat.st_dev, stat.st_ino) == (identity["device"], identity["inode"])
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        acquired = datetime.now(timezone.utc)
    closed = datetime.now(timezone.utc)
    assert datetime.fromisoformat(checked(parent_ref)["at"]) <= acquired <= closed
    return save(path, dict(**link, source="EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",
                           acquired=True, closed=True, acquired_at=acquired.isoformat(), closed_at=closed.isoformat()))


def evidence(business, keys, samples):
    native = checked(business["result"])
    receipt = checked(business["receipt"])
    counts = {"structure": dict(mode="full", checked=keys, expected=keys, differences=0),
              "numeric": dict(mode="prespecified_sample", checked=samples, expected=samples, differences=0)}
    assert native["status"] == "PASS" and receipt["status"] == "passed" and receipt["complete"]
    assert receipt["comparison"]["passed"] and not receipt["scope"]["efficacy_authorized"]
    assert receipt["observed"]["counts"] == counts == business["coverage"]
    phases = {}
    for phase, ref in zip(("compute", "check"), business["exits"], strict=True):
        ended = checked(ref)
        assert ended["phase"] == phase and ended["native_exit"] == ended["supervisor_exit"] == 0
        assert ended["reason"] is None and not ended["reconciled_orphan"]
        phases[phase] = {"exit": ref, "pid": ended["pid"]}
        if "wall_seconds" in ended:
            phases[phase]["wall_seconds"] = ended["wall_seconds"]
    for ref in receipt["observed"]["pins"]:
        assert pin(Path(ref["path"])) == ref
    return native, receipt, phases


def verify_daily(business, scope, owner, keys, samples, release, job, out):
    native, receipt, phases = evidence(business, keys, samples)
    ready = checked(native["ready"])
    expected_ref, = [ref for ref in receipt["observed"]["pins"] if Path(ref["path"]).name == "EXPECTED_READY.json"]
    expected = checked(expected_ref)
    assert native["scope_id"] == scope and native["receipt"] == business["receipt"]
    assert ready["keys"] == keys and ready["pid"] == phases["compute"]["pid"]
    assert ready["origin"] == expected["origin"] == "REAL" and not ready["effects"] and not expected["effects"]
    assert ready["scope"] == expected["scope"] == receipt["scope"]["serial"]
    assert set(expected["tolerance"]) == {"abs", "rel"}
    assert expected["sample_count"] == len(expected["values"]) == samples
    requested = {tuple(row["key"]): row for row in expected["values"]}
    assert len(requested) == samples and native["partitions"] == [part["pin"] for part in ready["partitions"]]
    originals, states, errors = set(), Counter(), []
    ordered_keys = sha256()
    for part in ready["partitions"]:
        path = Path(part["pin"]["path"])
        assert path.is_relative_to(owner / "outputs") and pin(path) == part["pin"]
        part_rows = 0
        with gzip.open(path, "rt") as stream:
            for line in stream:
                row = json.loads(line)
                key = (row["period_id"], row["native_security_id"], row["source_id"], row["component_id"])
                state, raw = row["state"], row["raw"]
                assert key not in originals and key[1] == part["native"] and key[0].startswith(scope[-4:] + "-")
                assert (state == "FINITE") == (raw is not None) and (raw is None or math.isfinite(raw))
                originals.add(key)
                ordered_keys.update(json.dumps(key, ensure_ascii=False, separators=(",", ":")).encode() + b"\n")
                states[state] += 1
                part_rows += 1
                if key in requested:
                    exemplar = requested.pop(key)
                    assert exemplar["state"] == state
                    if raw is None:
                        assert exemplar["raw"] is None
                        continue
                    if "exact" in exemplar:
                        value = Fraction(exemplar["exact"])
                        assert Fraction(row["exact_fraction"]) == value and raw == float(value)
                        errors.append(0)
                        continue
                    value = exemplar["raw"]
                    assert math.isclose(raw, value, abs_tol=receipt["comparison"]["abs"],
                                        rel_tol=receipt["comparison"]["rel"])
                    errors.append(abs(raw - value))
        assert part_rows == part["keys"]
    assert not requested and len(originals) == keys and dict(states) == ready["states"] == receipt["observed"]["states"]
    digest = ordered_keys.hexdigest()
    assert digest == ready["canonical_key_sha256"]
    proof = save(out / "DAILY_PHYSICAL.json", dict(keys=keys, samples=samples, max_abs_error=max(errors, default=0),
                 finite_comparisons=len(errors), canonical_key_sha256=digest, native_result=business["result"],
                 receipt=business["receipt"], manifest=native["ready"], expected=expected_ref, release=release))
    return dict(status="CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION", task_id=scope, keys=keys, samples=samples,
                provenance_route=original.DAY_ROUTE, calculate_only=True, effects=False, efficacy_authorized=False,
                receipt=business["receipt"], native=phases, manifest=native["ready"], canonical_key_sha256=digest,
                product=proof, outer_wait=pin(job / "daily.exit.json"), pair=pin(job / "RESULT.json"),
                lock_release=release, all_keys_independent_arithmetic=False)


def verify_month(business, scope, owner, keys, samples, release, out):
    native, receipt, phases = evidence(business, keys, samples)
    ready, year, report = (checked(native[key]) for key in ("ready", "year_readset", "B_report"))
    bucket, annual = map(int, scope.split(".")[1:])
    assert native["scope"] == ready["scope"] == year["scope"] == scope and native["B_receipt"] == business["receipt"]
    assert ready["input_io"]["pid"] == phases["compute"]["pid"] and report["pid"] == phases["check"]["pid"]
    assert not any(report[key] for key in ("A73_quote_payload_opens", "labels_or_effects", "raw_market_opens",
                                           "not_released_results_opened"))
    assert not native["formal_write"] and not ready["effects"] and not year["effects"]
    comp_ref = pin(Path(native["B_report"]["path"]).with_name(f"comparison_{annual}.json"))
    comp = checked(comp_ref)
    assert comp["year"] == annual and comp["difference_counts"] == {"structure": 0, "sample": 0}
    assert report["years"][str(annual)] == native["B_summary"]
    assert native["B_summary"]["result_sha256"] == comp_ref["sha256"]
    signed = checked(year["frozen_B_expected"])
    scope_ref, = [ref for ref in signed["files"] if Path(ref["path"]).name == "prespecified_scope.json"]
    oracle, = [ref for ref in year["B_payloads"] if Path(ref["path"]).name == "expected_rows.jsonl.gz"]
    fixed = checked(scope_ref)["years"][str(annual)]
    sample = {tuple(key) for key in fixed["sample"]}
    product = owner / "runs" / scope
    assert Path(native["ready"]["path"]).is_relative_to(product)
    parser = original.module("_existing_annual_decoder", HERE.with_name("wave28") / "formal_receive_candidate/readback.py")
    parser.OUT, parser.PARTS, parser.KEYS, parser.YEAR = product, len(year["expected_parts"]), keys, annual
    parser.ORACLE, parser.ORACLE_SHA = Path(oracle["path"]), oracle["sha256"]
    parser.YEAR_ROW = re.compile(rb'"key"\s*:\s*\[\s*"' + str(annual).encode() + rb'[0-9]{2}"\s*,')
    rebuilt, parts, coordinates, digest, decoder = parser.decode_structural(
        native, ready, year, {part["part"]: part for part in comp["part_receipts"]})
    full_hash, sample_hash = digest(rebuilt), digest(sample)
    assert full_hash == native["full_key_sha256"] == fixed["full_key_sha256"]
    assert len(sample) == samples and sample_hash == native["sample_key_sha256"] == fixed["sample_key_sha256"]
    assert len(rebuilt) == keys and (bucket, annual) == (year["exact_annual_row"]["bucket"], year["exact_annual_row"]["year"])
    numeric = parser.compare_samples(rebuilt, sample, {oracle["path"]: oracle},
                                     receipt["comparison"]["abs"], receipt["comparison"]["rel"])
    assert numeric["maximum_absolute_error"] == comp["maximum_sample_abs_error"] == receipt["comparison"]["max_abs_error"]
    proof = save(out / "MONTH_PHYSICAL.json", dict(keys=keys, samples=samples, max_abs_error=numeric["maximum_absolute_error"],
                 full_key_sha256=full_hash, sample_key_sha256=sample_hash, native_result=business["result"],
                 receipt=business["receipt"], decoder=decoder, parts=len(parts), coordinates=len(coordinates),
                 inventory=year["exact_annual_row"], oracle=oracle, scope=scope_ref, release=release))
    return dict(scope=scope, formal_keys=keys, independent_samples=samples, acceptance=business["receipt"],
                receipt=business["receipt"], native=phases, inventory=proof, full_key_sha256=full_hash,
                sample_key_sha256=sample_hash, all_keys_independent_arithmetic=False, effects=False)


def post(job, records, out):
    month, day = writers()
    ledger = month.L
    control, journal = month.shared.CTL, month.shared.WORK
    apply = transaction(month, day, records[1])
    pair = read(job / "RESULT.json")
    formal = checked(pair["business"]["daily"]["result"])["formal_readback"]
    sequence = checked(formal["queue"])["tasks"]
    tasks = [MONTH, DAY]
    with ledger.writer(journal):
        recovered = recover_owned(month, control, journal, records)
        start = month.shared.snapshot(control)
        entries = [json.loads(line) for line in start["raw"][ledger.EVENTS].splitlines()]
        daily_rows = [row for row in entries if row.get("event") == original.DAY_EVENT]
        accepted = {row["task_id"] for row in daily_rows}
        if DAY not in accepted:
            assert next(task for task in sequence if task not in accepted) == DAY
            assert daily_rows[-1] == formal["previous_event"]
        added = apply(control, journal, start, records)
        assert added in ([], tasks) and recovered in ([], tasks) and not (added and recovered)
        end = month.shared.snapshot(control)
        assert apply(control, journal, end, records) == [] and month.shared.snapshot(control) == end
        events = [row for line in end["raw"][ledger.EVENTS].splitlines() if (row := json.loads(line)).get("slots") in ([DAY], [MONTH])]
        assert [row["slots"] for row in events] == [[MONTH], [DAY]]
        assert events[0]["evidence"] == records[0] and events[1]["evidence"] == records[1]
        receipt = dict(status="NATIVE_PAIR_FORMAL_READBACK_PASSED", events=events, pair=pin(job / "RESULT.json"),
                       counts=original.totals(end, ledger, month.shared.AXIS, day.S.AXIS), repeat_added=0)
        return save(out / "FORMAL_POST.json", receipt)


def main(mode):
    binding = read(PROOF)
    assert binding["pair"] == [DAY, MONTH] and binding["daily_owner"] == str(DAY_OWNER)
    assert binding["monthly_owner"] == str(MONTH_OWNER)
    if not (RUN / "WAIT.json").is_file():
        print("NATIVE_PAIR_PARENT_WAIT_PENDING")
        return 75
    pair, parent_ref, pair_ref, lease = native_waits(RUN, {"daily": DAY, "month": MONTH})
    out = HERE / "accepted_native_pair"
    out.mkdir(exist_ok=True)
    release = release_record(out / "SAME_INODE_RELEASE.json", pair_ref, parent_ref, lease)
    daily = verify_daily(pair["business"]["daily"], DAY, DAY_OWNER, 62598, 72, release, RUN, out)
    monthly = verify_month(pair["business"]["month"], MONTH, MONTH_OWNER, 27267, 1464, release, out)
    records = [monthly, save(out / "DAILY_CANDIDATE.json", daily)]
    save(out / "MONTH_CANDIDATE.json", monthly)
    print(post(RUN, records, out) if mode == "post" else {"status": "NATIVE_PAIR_INDEPENDENTLY_VERIFIED"})
    return 0


def follow(predecessor_pid):
    assert os.environ.get("CODEX_THREAD_ID") == CONTROLLER_CHAT
    with (HERE / "accept_pair.lock").open("a") as owner:
        try:
            fcntl.flock(owner.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("PAIR_ACCEPTANCE_FOLLOWER_ALREADY_RUNNING", flush=True)
            return 75
        print(f"WAITING_FOR_PAIR_PARENT pid={os.getpid()} dispatch_pid={predecessor_pid}", flush=True)
        deadline = time.monotonic() + 7200
        while time.monotonic() < deadline:
            wait_path = RUN / "WAIT.json"
            if wait_path.is_file():
                try:
                    status = read(wait_path)["native_exit"]
                except (json.JSONDecodeError, KeyError):
                    time.sleep(1)
                    continue
                assert status == 0, f"NATIVE_PAIR_TERMINAL_EXIT_{status}"
                try:
                    return main("post")
                except BlockingIOError:
                    time.sleep(5)
                    continue
            try:
                os.kill(predecessor_pid, 0)
            except ProcessLookupError:
                if not wait_path.is_file():
                    raise RuntimeError("ORIGINAL_PAIR_DISPATCH_GONE_WITHOUT_WAIT_RECEIPT")
            time.sleep(5)
    raise TimeoutError("ORIGINAL_PAIR_TERMINAL_UNOBSERVED")


if __name__ == "__main__":
    assert __debug__
    args = sys.argv[1:]
    if len(args) == 2 and args[0] == "follow":
        raise SystemExit(follow(int(args[1])))
    assert args in (["verify"], ["post"])
    raise SystemExit(main(args[0]))
