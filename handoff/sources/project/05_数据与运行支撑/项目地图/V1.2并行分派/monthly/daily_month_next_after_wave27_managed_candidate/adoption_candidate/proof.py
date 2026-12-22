"""Read the actual paired parents, fixed A/B, close, and replay physical receipts."""
import ast
from collections import Counter
from contextlib import contextmanager
from datetime import datetime
from fractions import Fraction
import gzip
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory

import transaction as T
from contract import (CLAIM, DAY, DAY_OWNER, FROZEN, HERE as NATIVE_HOME, ISSUER, MONTH, MONTH_OWNER,
                      PAIR, REAL_LOCK, checked, contract, need, pin, read, read_pin, rebind)
from controller import DECISION, open_job
import fiscal_gate as F
import release as R

HERE = T.HERE
OUTPUT = HERE / "accepted_native_pair"
META = F.LANES / "monthly/daily_month_next_after_wave27_preview/HANDOFF.json"
META_SHA = "7812cc74b380410a68c87d460b225321a4a016ee944040809cb73270e649657d"


def actual_historical_fiscal(lock, formal):
    # During a legitimate recovery the real event book may already be replaced.
    # Recheck the inherited fiscal/Cross receipts without demanding pre-post daily/month totals.
    before = {name: pin(F.CONTROL / name) for name in F.NAMES}
    state = read_pin(before[F.BOOK])
    events = [json.loads(line) for line in checked(before[F.EVENTS]).read_bytes().splitlines()]
    index = read_pin(before[F.INDEX])
    reader = F.load_source(F.CROSS / "preflight.py", "_original_pair_admission_fiscal130",
                           F.CROSS_PREFLIGHT_SHA)
    original = reader.fiscal_custody(state, events, index, {"fiscal_index": before[F.INDEX]}, lock)
    if original.get("status","").startswith("WAIT_"):
        raise F.Pending(original["status"])
    need(original["formal"] == formal and Path(formal["path"]) == F.FISCAL_FINAL,
         "WAVE27_WRONG_ACTUAL_FISCAL130_REFERENCE")
    fiscal = original | {"final": original["formal"], "actual_native": original["native_terminal"],
                         "actual_native_wait": original["native_wait"]}
    cross = F.intervening_cross(lock, fiscal)
    if cross is None:
        raise F.Pending("WAIT_ACTUAL_CROSS2017_016_024_PREDECESSOR")
    expected = fiscal | {"cross_if_preceded": cross, "last_predecessor_released_at": cross["closed_at"]}
    need(F.fiscal_gate(lock, formal, sealed=True) == expected
         and before == {name: pin(F.CONTROL / name) for name in F.NAMES},
         "WAVE27_CROSS_ACTUAL_CHAIN_OR_THREE_BOOK_SNAPSHOT_DRIFT")
    return expected


def actual(name):
    job = open_job(name)
    if not (job / "WAIT.json").is_file():
        raise F.Pending("WAITING_FOR_ACTUAL_DAY02_MONTH33_PARENT_WAIT")
    want = job / "NATIVE_TERMINAL_READBACK.json"
    if not want.is_file():
        val = read(job / "WAIT.json")
        need(val["source"] == "ACTUAL_PARENT_WAIT" and F.zero(val["native_exit"]), "ACTUAL_PAIR_NATIVE_FAILED_PRESERVE")
        raise F.Pending("WAITING_FOR_ACTUAL_ORIGINAL_PAIR_RELEASE_AND_READBACK")
    receipt = pin(want)
    result = read_pin(receipt)
    current = rebind(R.actual, fiscal_gate=lambda lock, formal, **_: actual_historical_fiscal(lock, formal))
    parent, pair, lease, phases = current(job)
    same_ref = result["same_inode_release"]
    released = R.exact(same_ref, job / "SAME_INODE_RELEASE.json")
    lock = {field: released[field] for field in ("path", "device", "inode")}
    clock = F.timestamp
    need(result["status"] == "ACTUAL_PAIR_DAY02_MONTH33_RELEASED" and result["pair"] == PAIR
         and result["formal_write"] is False and (result["actual_parent_wait"], result["original_result"],
                                                  result["original_A_B_phases"]) == (parent, pair, phases)
         and released["parent_actual_wait"] == parent and released["pair_result"] == pair
         and (lock["path"], lock["device"], lock["inode"]) == (lease["lock"], lease["device"], lease["inode"])
         and released["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and released["acquired"] is released["closed"] is True
         and clock(read_pin(parent)["at"]) <= clock(released["acquired_at"]) <= clock(released["closed_at"]),
         "ORIGINAL_PAIR_REPORT_OR_EXCLUSIVE_RELEASE_DRIFT")
    runtime = contract()
    c, digest, sources, *_, queue = runtime
    claim_ref = pin(CLAIM)
    claim = read_pin(claim_ref)
    slot = R.exact(claim["slot"], job / "JOINT_SLOT.json")
    stage = read_pin(sources["custody"])
    prior = pin(F.PREVIOUS)
    need(prior["sha256"] == F.PREVIOUS_SHA and stage["previous_pair"] == prior
         and all([queue[k]["axis"]["accepted_bucket_years"], queue[k]["axis"]["accepted_keys"]] == T.BEFORE[axis]
                 for k,axis in (("daily", T.DAY_AXIS), ("monthly", T.MONTH_AXIS))),
         "EXACT_PREVIOUS_ACTUAL_PAIR_AND_904_662_BOOK_BASELINE_REQUIRED")
    fiscal = actual_historical_fiscal(lock, slot["fiscal_formal"])
    need(c["shared_lock"] == slot["shared_lock"] == lock and F.handoff(stage) == fiscal
         and stage["books"] == queue["formal_three_books"] and queue["fiscal130"] == fiscal["final"]
         and slot["contract_sha256"] == digest and slot["issuer_chat"] == ISSUER and slot["decision"] == DECISION
         and claim["fiscal"]["posted_at"] == read_pin(fiscal["final"])["at"]
         and max(clock(fiscal["last_predecessor_released_at"]), clock(claim["fiscal"]["posted_at"])) <= clock(slot["start_at"])
         <= clock(lease["at"]) < clock(slot["end_at"]), "PAIR_ORIGINAL_WAVE27_CROSS_STAGE_SLOT_AND_CLOCKS_CHANGED")
    paired = read_pin(pair)
    T.validate_pair_coverage(paired["business"])
    day = read_pin(paired["business"]["daily"]["result"])
    expected = {"previous_event": queue["daily"]["previous_event"], "queue": queue["daily"]["original_queue"],
                "current_earliest": DAY, "axis": queue["daily"]["axis"], "formal_books": claim["fiscal"]}
    need(day["formal_readback"] == expected
         and all(expected["formal_books"][key] == queue["formal_three_books"][Path(expected["formal_books"][key]["path"]).name]
                 for key in ("index", "progress", "events")), "NATIVE_DAILY_ORIGINAL_BOOKS_DO_NOT_MATCH_SIGNED_STAGE")
    return job, {"native_readback": receipt, "pair": pair, "parent_wait": parent, "same_inode_release": same_ref,
                 "claim": claim_ref, "fiscal130": fiscal, "formal_three_books_before": queue["formal_three_books"],
                 "previous_daily_event": queue["daily"]["previous_event"], "daily_queue": queue["daily"]["original_queue"],
                 "projected_counts": T.AFTER}


@contextmanager
def guard(frozen_b=None, mask=None):
    allowed = {path for path in (frozen_b, mask) if path is not None}
    active = True
    def audit(event, args):
        if not active:
            return
        if event.startswith("socket.") or event in ("fcntl.flock", "fcntl.lockf"):
            raise PermissionError("NO_NETWORK_OR_LOCK_OPEN_IN_REVIEW")
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        need(path.suffix != ".lock", "NO_PRODUCTION_OR_FORMAL_LOCK_OPEN_IN_REVIEW")
        if args[2] & (os.O_CREAT | os.O_APPEND | os.O_TRUNC | os.O_WRONLY | os.O_RDWR):
            need(path.is_relative_to(HERE) or path == Path(os.devnull), "ONLY_PRIVATE_REVIEW_WRITES")
        if path.suffix.lower() in {".gz", ".zip", ".parquet", ".npz", ".npy", ".zst", ".arrow", ".feather"}:
            need(path in allowed or path.is_relative_to(DAY_OWNER / "outputs") or path.is_relative_to(MONTH_OWNER / "runs"),
                 "NO_RAW_OR_PRODUCER_INPUT_BODY_REOPEN:" + str(path))
    sys.addaudithook(audit)
    try:
        yield
    finally:
        active = False


def physical_verifier():
    src = T.original_source(T.PHYSICAL, T.PHYSICAL_SHA)
    old = 'assert key not in originals and key[1] == part["native"] and key[0].startswith(scope[-4:] + "-")'
    new = old + '\n                assert int(key[1]) % 64 == int(scope.split(".")[1]), "DAILY_BUCKET_02_NATIVE_MEMBERSHIP_REQUIRED"'
    need(src.count(old) == 1, "DAILY_ORIGINAL_DECODER_SCOPE_CHANGED")
    src = src.replace(old, new, 1)
    names = {"evidence","verify_daily","verify_month"}
    wanted = [fn for fn in ast.parse(src).body if isinstance(fn, ast.FunctionDef) and fn.name in names]
    need(len(wanted) == len(names), "ORIGINAL_WAVE33_PHYSICAL_READER_ENTRY_DRIFT")
    original = T.journal_module().original
    scope = {"Counter": Counter, "datetime": datetime, "Fraction": Fraction, "gzip": gzip, "math": math, "Path": Path,
             "sha256": sha256, "json": json, "re": re, "original": original, "HERE": T.PREVIOUS,
             "pin": original.pin, "read": original.read, "checked": original.checked, "save": original.save}
    exec(compile(ast.Module(body=wanted, type_ignores=[]), str(T.PHYSICAL), "exec"), scope)
    return scope


def validate_records(month, day):
    T.validate_records(month, day)
    need(day["calculate_only"] is True and day["efficacy_authorized"] is False
         and day["effects"] is month["effects"] is False
         and day["all_keys_independent_arithmetic"] is month["all_keys_independent_arithmetic"] is False,
         "BOTH_RECORDS_ONLY_ORIGINAL_FROZEN_SCOPE_AND_SAMPLES")
    staged = R.exact(pin(META), META)
    need(pin(META)["sha256"] == META_SHA and staged["daily"]["scope"] == DAY
         and staged["monthly"]["scope"] == MONTH, "ORIGINAL_PAIR_METADATA_RELEASE_CHANGED")
    controlled = read_pin(read_pin(staged["plans"]["monthly"])["control"])
    need(month["full_key_sha256"] == controlled["full_key_sha256"]
         and month["sample_key_sha256"] == controlled["sample_key_sha256"], "MONTH33_REAL_FIXED_KEY_OR_B_SCOPE_DRIFT")


def physical(name, *, retain=False):
    job, evidence = actual(name)
    pair = read_pin(evidence["pair"])
    frozen = read_pin(read(FROZEN / "READY.json")["first_bucket_plan"])
    monthly = read_pin(read_pin(pair["business"]["month"]["result"])["year_readset"])
    sealed = R.exact(pin(META), META)
    approved_daily = read_pin(sealed["plans"]["daily"])
    approved_month = read_pin(sealed["plans"]["monthly"])
    frozen_month = read_pin(approved_month["control"])["month"]["year_readset"]
    original_year = read_pin(frozen_month)
    native_day = read_pin(pair["business"]["daily"]["receipt"])
    stamped, = [ref for ref in native_day["observed"]["pins"] if Path(ref["path"]).name == "EXPECTED_READY.json"]
    approved_b = read_pin(stamped)
    desired = read_pin(approved_daily["sample_plan"])
    actual_month = read_pin(pair["business"]["month"]["result"])
    need(approved_b["plan"] == approved_daily["original_version_plan"]
         and approved_b["samples"] == approved_daily["sample_plan"]
         and approved_b["production_operators_imported"] is approved_b["production_results_opened"] is False
         and {tuple(x["key"]) for x in approved_b["values"]} == {tuple(x["key"]) for x in desired["samples"]}
         and actual_month["year_readset"] == frozen_month and monthly == original_year,
         "EXACT_APPROVED_DAILY_FROZEN_SAMPLE_AND_MONTH_YEAR_READSET_REQUIRED")
    b, = [ref for ref in monthly["B_payloads"] if Path(ref["path"]).name == "expected_rows.jsonl.gz"]
    need(b in original_year["B_payloads"] and pin(META)["sha256"] == META_SHA,
         "EXACT_ORIGINAL_FROZEN_MONTH_B_PAYLOAD_REQUIRED")
    original = physical_verifier()
    with TemporaryDirectory(prefix="paired-physical-", dir=HERE) as directory, \
         guard(Path(b["path"]), Path(frozen["qual_npz"]["path"])):
        tmp = Path(directory)
        release = evidence["same_inode_release"]
        day = original["verify_daily"](pair["business"]["daily"], DAY, DAY_OWNER, T.KEYS[DAY], T.SAMPLES[DAY], release, job, tmp)
        month = original["verify_month"](pair["business"]["month"], MONTH, MONTH_OWNER, T.KEYS[MONTH], T.SAMPLES[MONTH], release, tmp)
        validate_records(month, day)
        out = OUTPUT / job.name
        if retain:
            out.mkdir(parents=True, exist_ok=True)
        refs = {}
        for role, value, field in (("daily", day, "product"), ("month", month, "inventory")):
            old = value[field]
            product = out / (role.upper() + "_PHYSICAL.json")
            target = out / (role.upper() + "_CANDIDATE.json")
            body = checked(old).read_bytes()
            if retain and not product.is_file():
                with product.open("xb") as stream:
                    stream.write(body)
            need(product.is_file() and product.read_bytes() == body, "ORIGINAL_PHYSICAL_EVIDENCE_CHANGED_PRESERVE:" + role)
            normalized = value | {field: pin(product)}
            if retain and not target.is_file():
                original["save"](target, normalized)
            need(target.is_file() and read(target) == normalized, "ORIGINAL_CANDIDATE_EVIDENCE_CHANGED_PRESERVE:" + role)
            refs[role] = pin(target)
    return evidence | {"job": name, "daily": refs["daily"], "month": refs["month"]}
