"""Accept or recover only the exact completed Wave32 physical products."""

import argparse
import json
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))
from borrow import original, replace
from contract import DAY, DAY_OWNER, HERE, LANES, MONTH, MONTHLY, MONTH_OWNER, checked, load, need, pin, read
from fiscal_gate import Pending, exact, inode as lock_identity, no_shared_access, timestamp
from prepare_pair import publish, publish_bytes


PREVIOUS = MONTHLY / "wave30"
old = original("review.py")
start = old.index("from handoff import ")
end = old.index("from pair_parent import seal", start)
old = old[:start] + old[end:]
old = replace(old, (('if __name__ == "__main__":', 'if False:'),))
exec(compile(old, str(Path(__file__).resolve()), "exec"), globals())


def recover_candidates(out, rebuilt, day, month):
    products = {"DAILY_PHYSICAL.json": day["product"], "MONTH_PHYSICAL.json": month["inventory"]}
    records = {}
    for filename, document in products.items():
        current = out / filename
        prior = rebuilt / filename
        need(checked(document) == prior, "CURRENT_PHYSICAL_PROOF_PATH_DRIFT")
        expected = prior.read_bytes()
        if current.is_file():
            need(current.resolve() == current and current.read_bytes() == expected,
                 f"PRESERVE_EXISTING_DIFFERENT:{filename}")
        records[filename] = expected
    paths = [out / role for role in ("DAILY_CANDIDATE.json", "MONTH_CANDIDATE.json")]
    for path, candidate, field, filename in zip(paths, (day, month), ("product", "inventory"), products, strict=True):
        if path.is_file():
            evidence = read(path)
            expected = candidate | {field: pin(out / filename)}
            need(path.resolve() == path and expected == evidence, f"PRESERVE_EXISTING_DIFFERENT:{path.name}")
    out.mkdir(parents=True, exist_ok=True)
    products_done = {name: publish_bytes(out / name, record) for name, record in records.items()}
    pick = []
    for path, candidate, field, filename in zip(paths, (day, month), ("product", "inventory"), products, strict=True):
        expected = candidate | {field: products_done[filename]}
        if path.is_file():
            need(path.resolve() == path and read(path) == expected, f"PRESERVE_EXISTING_DIFFERENT:{path.name}")
            pick.append(pin(path))
        else:
            pick.append(publish(path, expected))
    return dict(zip(("daily", "monthly"), pick, strict=True))


def replay(job):
    need(re.fullmatch(r"[A-Za-z0-9_-]{1,55}", job.name) is not None
         and job.parent == HERE / "controller_runs" and job.resolve() == job, "WRONG_WAVE32_NATIVE_JOB_OWNER")
    receipt = job / "SAME_INODE_RELEASE.json"
    if not (job / "WAIT.json").is_file():
        raise Pending("WAITING_FOR_REAL_WAVE32_PAIR_PARENT")
    ended = read(job / "WAIT.json")
    need(ended["source"] == "ACTUAL_PARENT_WAIT" and type(ended["native_exit"]) is int and ended["native_exit"] == 0,
         "WAVE32_PARENT_FAILED_PRESERVE_WITHOUT_REVIEW")
    if not receipt.is_file():
        raise Pending("WAITING_FOR_REAL_WAVE32_PAIR_SAME_INODE_RELEASE")
    native = original_functions()
    pair, wait_ref, result_ref, lease = native["native_waits"](job, {"daily": DAY, "month": MONTH})
    release = pin(receipt)
    settled = exact(release, receipt)
    shared = {"path": lease["lock"], "device": lease["device"], "inode": lease["inode"]}
    need(lock_identity(settled) == shared and settled["pair_result"] == result_ref
         and settled["parent_actual_wait"] == wait_ref and settled["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and settled["acquired"] is settled["closed"] is True
         and timestamp(read(checked(wait_ref))["at"]) <= timestamp(settled["acquired_at"]) <= timestamp(settled["closed_at"]),
         "WAVE32_REAL_PAIR_SAME_INODE_RELEASE_REQUIRED")
    out = HERE / "accepted_native_pair" / job.name
    need(out.resolve() == out, "WAVE32_PHYSICAL_REVIEW_OWNER_ALIAS")
    with TemporaryDirectory(prefix="physical-recheck-", dir=HERE) as temporary:
        temp = Path(temporary)
        day = native["verify_daily"](pair["business"]["daily"], DAY, DAY_OWNER, 65790, 72, release, job, temp)
        month = native["verify_month"](pair["business"]["month"], MONTH, MONTH_OWNER, 27084, 1464, release, temp)
        candidates = recover_candidates(out, temp, day, month)
    return dict(status="ORIGINAL_PHYSICAL_PAIR_CANDIDATES_VERIFIED", pair=result_ref, parent_wait=wait_ref,
                release=release, candidates=candidates, formal_write=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--job", required=True)
    args = parser.parse_args()
    no_shared_access()
    try:
        print(json.dumps(replay(HERE / "controller_runs" / args.job), ensure_ascii=False))
    except Pending as error:
        print(json.dumps({"status": "PENDING_NO_REVIEW", "reason": str(error)}))
        raise SystemExit(75)
    except (AssertionError, KeyError, OSError, RuntimeError, TypeError, ValueError) as error:
        print(json.dumps({"status": "REFUSED_NO_REVIEW", "reason": str(error)}))
        raise SystemExit(2)
