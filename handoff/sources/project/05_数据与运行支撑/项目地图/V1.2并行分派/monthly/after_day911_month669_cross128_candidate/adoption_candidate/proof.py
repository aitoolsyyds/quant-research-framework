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
from custody import actual
from custody import approved_previews

HERE = T.HERE
OUTPUT = HERE / "accepted_native_pair"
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
    new = old + '\n                assert int(key[1]) % 64 == int(scope.split(".")[1]), "DAILY_BUCKET_10_NATIVE_MEMBERSHIP_REQUIRED"'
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
    _, _, approved_month, _ = approved_previews()
    controlled = read_pin(approved_month["control"])
    need(month["full_key_sha256"] == controlled["full_key_sha256"]
         and month["sample_key_sha256"] == controlled["sample_key_sha256"], "MONTH43_REAL_FIXED_KEY_OR_B_SCOPE_DRIFT")


def physical(name, *, retain=False):
    job, evidence = actual(name)
    pair = read_pin(evidence["pair"])
    frozen = read_pin(read(FROZEN / "READY.json")["first_bucket_plan"])
    monthly = read_pin(read_pin(pair["business"]["month"]["result"])["year_readset"])
    _, approved_daily, approved_month, _ = approved_previews()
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
    need(b in original_year["B_payloads"],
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
