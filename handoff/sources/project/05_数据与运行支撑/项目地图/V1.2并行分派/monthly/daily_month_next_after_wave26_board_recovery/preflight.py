"""Replay original daily/monthly queue and frozen controls after formal Wave33."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import inspect
import json
import os
from pathlib import Path
import sys

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
MONTHLY, LANES = HERE.parent, HERE.parents[1]
W33 = MONTHLY / "wave33_candidate"
SOURCE = MONTHLY / "wave33_next_pair_preview/preview.py"
SOURCE_SHA = "d1f3f54302f5748565cd6d6fc9e2b426665822cedaacf8303f535ea587322a45"
FORMAL = W33 / "accepted_native_pair/FORMAL_POST.json"
FINAL = W33 / "moderator_follow_candidate/moderator-after-fiscal124/FINAL_READBACK.json"
PAST = ("other39-daily6.00.2024", "month61.43.2017")


def origin():
    assert sha256(SOURCE.read_bytes()).hexdigest() == SOURCE_SHA
    spec = spec_from_file_location("_wave33_accepted_plan_search", SOURCE)
    prior = module_from_spec(spec)
    spec.loader.exec_module(prior)
    prior.HERE, prior.FORMAL, prior.FINAL, prior.PAST = HERE, FORMAL, FINAL, PAST
    result = prior.initial()
    assert result.HERE == HERE and result.PAIR_POST == FORMAL
    return result


def read_guard(allowed_binary):
    def audit(event, args):
        if event.startswith("socket.") or event in ("fcntl.flock", "fcntl.lockf"):
            raise PermissionError("ONLY_OFFLINE_READONLY_PREVIEW:" + event)
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        if path.name.endswith(".lock"):
            raise PermissionError("LOCK_BODY_OPEN_FORBIDDEN:" + str(path))
        if args[2] & (os.O_CREAT | os.O_TRUNC | os.O_APPEND | os.O_WRONLY | os.O_RDWR):
            if not path.is_relative_to(HERE) and path != Path(os.devnull):
                raise PermissionError("OUTSIDE_OWN_PREVIEW:" + str(path))
        if path.suffix.lower() in {".parquet", ".npz", ".npy", ".csv", ".gz", ".zip", ".zst", ".arrow", ".feather"}:
            if path not in allowed_binary:
                raise PermissionError("PRICE_BODY_OUTSIDE_PINNED_PUBLIC_METADATA:" + str(path))
    sys.addaudithook(audit)


def metadata_day(original, owner):
    fn = original.day.prior.frozen_contract
    source = inspect.getsource(fn)
    edits = (
        ("hash_cache=True", "hash_cache=False"),
        ('validation["verified_references"] == len(manifest)', 'validation["verified_references"] == len({r["path"] for r in refs})'),
        ('validation["verified_prepared_parquet_hashes"] == len(plan["parts"])',
         'validation["verified_prepared_parquet_hashes"] == 0'),
        ('oracle = S.load(', 'for ref in plan["parts"]:\n        check_stat(ref)\n    oracle = S.load('),
    )
    for old, new in edits:
        assert source.count(old) == 1, old
        source = source.replace(old, new)
    scope = fn.__globals__ | {"HERE": owner, "check_stat": check_stat}
    exec(compile(source, inspect.getsourcefile(fn), "exec"), scope)
    original.day.prior.frozen_contract = scope[fn.__name__]


def check_stat(ref):
    path = Path(ref["path"])
    stamp = path.stat()
    assert path.resolve() == path and path.is_file() and stamp.st_size == ref["bytes"], path
    return {"path": str(path), "bytes": stamp.st_size, "device": stamp.st_dev,
            "inode": stamp.st_ino, "mtime_ns": stamp.st_mtime_ns, "declared_sha256": ref["sha256"]}


def metadata_month(original):
    fn = original.monthly.admitted
    source = inspect.getsource(fn)
    edits = (
        ('(control,body_hash=True)', '(control,body_hash=False)'),
        ("need(len(opens)==len(refs)==gate['exact_payload_hashes'] and set(opens)==set(refs)\n"
         "         and set(refs)<=checked_controls.keys(),'YEAR_BODY_HASH_OPEN_COVERAGE')",
         "need(not opens and gate['exact_payload_hashes']==0,'PREVIEW_BODY_OPEN_FORBIDDEN')"),
        ("'body_bytes':sum(r['bytes'] for r in refs.values())", "'body_bytes':0,'licensed_encoded_bytes':sum(r['bytes'] for r in refs.values())"),
    )
    for old, new in edits:
        assert source.count(old) == 1, old
        source = source.replace(old, new)
    scope = fn.__globals__.copy()
    exec(compile(source, inspect.getsourcefile(fn), "exec"), scope)
    original.monthly.admitted = scope[fn.__name__]


def main():
    assert __debug__ and 2 <= len(sys.argv) <= 3 and sys.argv[1] in ("scan", "daily", "monthly")
    action = sys.argv[1]
    owner = HERE if len(sys.argv) == 2 else HERE / sys.argv[2]
    assert owner.resolve() == owner and (owner == HERE or owner.parent == HERE)
    owner.mkdir(exist_ok=True)
    original = origin()
    original.HERE = owner
    if action == "scan":
        read_guard(set())
        return original.queue_scan()
    queue = original.baseline()
    assert (queue["daily"]["first_unposted"], queue["monthly"]["unowned_in_frozen_order"][0]) == (
        "other39-daily6.01.2024", "month61.31.2018")
    if action == "daily":
        plan = original.read(original.checked(original.read(original.S.FROZEN / queue["daily"]["first_unposted"]
            / "execution_v1/READY.json")["first_bucket_plan"]))
        calendar = plan["calendar"]
        mask = Path(plan["qual_npz"]["path"])
        assert Path(calendar["path"]).name == "XNAS_alias_schedule_1971_2026.csv.gz"
        assert calendar["sha256"] == "da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14"
        assert mask.name == "roster.npz" and mask.parent.name == "2024"
        public = {Path(plan[k]["path"]) for k in ("calendar", "qual_npz")}
        read_guard(public)
        metadata_day(original, owner)
        return original.daily_preflight()
    read_guard({original.monthly.ELIGIBILITY})
    metadata_month(original)
    return original.monthly_preflight()


if __name__ == "__main__":
    main()
