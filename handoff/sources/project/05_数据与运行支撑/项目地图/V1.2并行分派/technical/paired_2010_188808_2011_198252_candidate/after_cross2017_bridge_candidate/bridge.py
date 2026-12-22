"""Read the original Cross26 handoff, then obtain unsigned coordinates from the original pair."""
import argparse
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import time

HOME = Path(__file__).resolve().parent
PAIR = HOME.parent
LANES = PAIR.parents[1]
PROJECT = LANES.parents[2]
FACTOR = PROJECT / "因子研究与量化选股"
CROSS_ROOT = LANES / "cross26"
CROSS = CROSS_ROOT / "wave17_2017_00_after_daily_month_candidate/managed_first_segment_candidate"
OWNER = FACTOR / "V1.2全量验收/cross26_2017_00_offsets000_008_run_001"
BOOKS = FACTOR / "中控/新中控接手_2026-12-01"
LOCK = LANES / "v12-heavy.lock"
NATIVE = PROJECT / ".venv-qlib/bin/python"
ATTEMPT = "attempt-001"
ISSUER = "REF_REDACTED"
SCOPE = "cross26.00.2017"
SEGMENT = "000_008"
TASK = f"{SCOPE}.segment.{SEGMENT}"
CLOSED = "ACTUAL_CROSS26_2017_00_000_008_PARENT_AND_AB_SAME_INODE_CLOSED"
RESULT = "CROSS26_2017_00_000_008_ORIGINAL_NATIVE_A_B_PASSED"
AXIS = "OTHER39_cross26_formal_state_axis_current"
EVENT = "OTHER39_CROSS26_REAL_BUCKETYEAR_PROGRAM_STATE_ACCEPTED_V1"
SCOPES = {"188808": "tech265.8.2010.188808", "198252": "tech265.44.2011.198252"}
DAYS = [f"2017-01-{day:02d}" for day in (3, 4, 5, 6, 9, 10, 11, 12, 13, 17, 18, 19, 20, 23, 24, 25)]
SOURCES = {
    CROSS / "follow.py": "dcb0a5f70220a35c9bd6af3545f492cc06b23471fa448f6eded99a7ea121cfc4",
    CROSS / "managed.py": "be879a76f31e50fe90be95db0812ab039c2fe1cb0b59dc0f00baef7e0edcccdd",
    PAIR / "pair.py": "8dffd0e3cb9b4cf1ce4c8acc508e9e40f395229ccca3484a9a49a7d3519a92d5",
}


class Pending(ValueError):
    pass


class Rejected(ValueError):
    def __init__(self, message, **evidence):
        super().__init__(message)
        self.evidence = evidence


def need(condition, reason):
    if not condition:
        raise Rejected(reason)


def pin_bytes(path, expected=None):
    need(path.resolve() == path and path.is_file() and path.stat().st_size <= 32 << 20,
         "EXACT_BOUNDED_METADATA_PATH_REQUIRED:" + str(path))
    with path.open("rb") as source:
        raw = source.read((32 << 20) + 1)
    need(len(raw) <= 32 << 20, "METADATA_SIZE_LIMIT")
    ref = {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}
    need(expected is None or expected == ref, "SEALED_EVIDENCE_DRIFT:" + str(path))
    return ref, raw


def read(path, expected=None):
    ref, raw = pin_bytes(path, expected)
    return ref, json.loads(raw)


def required(ref, path):
    need(isinstance(ref, dict), "ACTUAL_EVIDENCE_PIN_REQUIRED:" + str(path))
    return read(path, ref)[1]


def stamp(value):
    t = datetime.fromisoformat(value)
    need(t.utcoffset() is not None, "TIMEZONE_REQUIRED_ON_RECEIPT")
    return t


def zero(value):
    return type(value) is int and value == 0


def timestamp_order(*values):
    parsed = list(map(stamp, values))
    need(parsed == sorted(parsed), "ORIGINAL_CAUSAL_RECEIPT_ORDER_DRIFT")


def lock_identity(path):
    info = path.lstat()
    need(path.resolve() == path and stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
         "EXACT_ORIGINAL_INODE_METADATA_REQUIRED")
    return {"path": str(path), "device": info.st_dev, "inode": info.st_ino}


def extract_inode(row):
    return {k: row[k] for k in ("path", "device", "inode")}


def read_guard():
    def audit(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0]))
            forbidden = (".lock", ".parquet", ".gz", ".npz", ".npy", ".csv", ".zip", ".arrow")
            need(not path.name.endswith(forbidden) and not args[2] & (
                os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND),
                "BRIDGE_METADATA_ONLY:" + str(path))
        if event in ("fcntl.flock", "os.mkdir", "os.rmdir", "os.rename", "os.remove",
                     "os.link", "os.symlink", "os.chmod") or event.startswith("socket."):
            raise Rejected("READ_ONLY_BRIDGE:" + event)

    sys.addaudithook(audit)


class Readback:
    def __init__(self, cross, owner, books, lock, pair, native, sources, cwd):
        self.cross, self.owner, self.books, self.lock = cross, owner, books, lock
        self.pair, self.native, self.sources, self.cwd = pair, native, sources, cwd
        self.board, self.attempt = cross / "moderator_follow", cross / ATTEMPT
        self.final = self.board / "FINAL_READBACK.json"
        self.slot = cross / f"SLOT-{ATTEMPT}.json"
        self.order = self.pair.parent / "next_2011_198252_readonly_recovery_candidate" / ATTEMPT / "ORDER.json"
        self.pair_slot = self.pair / ATTEMPT / "SLOT.json"

    def actual_parent(self):
        path = self.attempt / "WAIT.json"
        if not path.exists():
            if (self.board / "DISPATCH_WAIT.json").exists():
                dispatch_ref, dispatch = read(self.board / "DISPATCH_WAIT.json")
                expected = [str(self.native), "-I", "-B", str(self.cross / "managed.py"), "dispatch",
                            pin_bytes(self.slot)[0]["sha256"]]
                need(dispatch["source"] == "OWN_SUBPROCESS_WAIT" and dispatch["argv"] == expected
                     and type(dispatch["actual_exit"]) is int, "ORIGINAL_DISPATCH_WAIT_REQUIRED")
                if dispatch["actual_exit"] != 0:
                    raise Rejected("ACTUAL_CROSS_DISPATCH_FAILED", actual_exit=dispatch["actual_exit"],
                                   actual_dispatch_wait=dispatch_ref)
            raise Pending("WAIT_ACTUAL_CROSS2017_NATIVE_PARENT")
        ref, wait = read(path)
        launch = required(wait["launch"], self.attempt / "LAUNCH.json")
        slot_ref, slot = read(self.slot)
        _, claim = read(self.board / "CLAIM.json")
        ready = required(claim["preflight"], self.board / "READY_PREFLIGHT.json")
        need(ready["source"] == "OWN_SUBPROCESS_WAIT" and zero(ready["actual_exit"])
             and ready["argv"] == [str(self.native), "-I", "-B", str(self.cross / "managed.py"), "preflight"]
             and ready["result"]["status"] == "STAGE_TEMPLATE_ONLY_READY_FOR_ORIGINAL_COORDINATOR"
             and claim["slot"] == slot_ref
             and slot == ready["result"]["slot_fields"] | {"start_at": slot["start_at"], "end_at": slot["end_at"]}
             and slot["issuer_chat"] == ISSUER
             and wait["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
             and wait["scope"] == launch["scope"] == slot["scope"] == SCOPE
             and wait["segment"] == launch["segment"] == slot["segment"] == SEGMENT
             and type(wait["pid"]) is int and wait["pid"] > 1 and wait["pid"] == launch["pid"] == launch["identity"][0]
             and launch["slot"] == slot_ref and type(wait["native_exit"]) is int
             and launch["argv"] == [str(self.native), "-I", "-B", str(self.cross / "managed.py"),
                                    "native-child", slot_ref["sha256"]]
             and wait["stdout"] == pin_bytes(self.attempt / "native.stdout")[0]
             and wait["stderr"] == pin_bytes(self.attempt / "native.stderr")[0],
             "ACTUAL_CROSS_PARENT_WAIT_NOT_BOUND_TO_ORIGINAL_CLAIM")
        timestamp_order(ready["at"], claim["issued_at"], launch["at"], wait["at"])
        if not zero(wait["native_exit"]):
            raise Rejected("ACTUAL_CROSS_NATIVE_PARENT_FAILED", actual_exit=wait["native_exit"], actual_native_wait=ref)
        return ref, wait, launch, slot_ref, slot

    def verify_phases(self, phases, completion):
        path = self.attempt / "native" / TASK
        evidence = [phases[k] for k in ("compute_launch", "compute_exit", "check_launch", "check_exit")]
        compute_launch, compute_exit, check_launch, check_exit = [
            required(ref, path / filename) for ref, filename in zip(
                evidence, ("compute.launch.json", "compute.exit.json", "check.launch.json", "check.exit.json"), strict=True)
        ]
        for launched, waited in ((compute_launch, compute_exit), (check_launch, check_exit)):
            need(waited["source"] == "OWN_SUBPROCESS_WAIT" and zero(waited["native_exit"])
                 and type(launched["pid"]) is int and launched["pid"] > 1 and waited["pid"] == launched["pid"]
                 and launched["identity"] == waited["identity"] and launched["identity"][0] == launched["pid"]
                 and waited["reason"] is None and launched["rss_cap"] == 1 << 30
                 and 0 <= waited["peak_sampled_rss"] <= launched["rss_cap"], "CROSS_ORIGINAL_PHASE_WAIT_OR_RSS_INVALID")
        need(compute_launch["identity"] != check_launch["identity"], "CROSS_A_B_MUST_BE_SEPARATE_ACTUAL_CHILDREN")
        group = completion["validated_group"]
        proof = required(group["proof"], self.owner / "validation_output/PAIR_VALIDATION.json")
        partial = required(phases["original_partial_check"], self.owner / "validation_output/PARTIAL_CHECK.json")
        need(completion["status"] == "SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE"
             and [proof["launch"], proof["exit"], group["check_launch"], group["check_exit"]] == evidence
             and proof["partial_check"] == phases["original_partial_check"]
             and proof["validation_launch_argv"] == group["expected_validation_argv"] == check_launch["argv"]
             and proof["validation_pid"] == check_launch["pid"]
             and proof["status"] == "ORIGINAL_ASSERTIONS_PASSED_FOR_FIXED_BLOCKS"
             and proof["full_year_pass"] is proof["all_key_arithmetic"] is False
             and proof["scope"] == partial["scope"] and partial["scope"]["year"] == "2017" and partial["scope"]["bucket"] == 0
             and (proof["keys"], proof["offsets"], proof["kind"], proof["formal_credit"]) ==
             (16484, [0, 8], "NEW_NATIVE_SEGMENT", 0)
             and partial["status"] == "PARTIAL_ORIGINAL_ASSERTIONS_PASSED_NOT_FULL_SCOPE"
             and partial["complete"] is False and zero(partial["differences"])
             and partial["selected_days"] == DAYS and partial["states"] == {"HELD": 16484}
             and partial["full_keys"] == 16484
             and partial["independent_samples"] == 46, "EXACT_2017_FIRST_SEGMENT_PARTIAL_CHECK_REQUIRED")
        return dict(zip(("A", "B"), (compute_exit["native_exit"], check_exit["native_exit"]), strict=True))

    def formal_state(self, completion_ref, released_at):
        book = self.books / "阶段进度百分比_当前.json"
        events = self.books / "验收记录.jsonl"
        progress_ref, progress = read(book)
        events_ref, raw = pin_bytes(events)
        axis = progress[AXIS]
        ids = axis["accepted_scopes"]
        cross_events = [r for line in raw.splitlines() if EVENT.encode() in line and (r := json.loads(line)).get("event") == EVENT]
        cross_ids = [r["task_id"] for r in cross_events]
        need(len(set(ids)) == len(ids) and len(set(cross_ids)) == len(cross_ids), "DUPLICATE_CROSS_FORMAL_SCOPE")
        if set(ids) != set(cross_ids):
            raise Pending("WAIT_ATOMIC_CROSS_FORMAL_INDEX_AND_EVENTS")
        chain = {"progress": progress_ref, "events": events_ref}
        if SCOPE not in ids:
            return {"status": "LIMITED_FIRST_SEGMENT_NATIVE_ACCEPTANCE", "keys": 16484, "fixed_HELD_samples": 46,
                    "full_bucket_year_formally_accepted": False, "formal_credit": 0, "books": chain}
        row = next(r for r in cross_events if r["task_id"] == SCOPE)
        ref = row["evidence"]
        path = Path(ref["path"])
        need(path.is_relative_to(self.cross.parent.parent) and path.name == "ROOT_ACCEPTANCE.json",
             "EXACT_YEAR_FORMAL_ACCEPTANCE_OWNER_REQUIRED")
        root = required(ref, path)
        need(row["slots"] == [SCOPE] and row["keys"] == 247442 and row["samples"] == 312
             and row["states"] == root["states"] == {"HELD": 247442} and zero(row["finite_arithmetic_samples"])
             and row["effects"] is row["efficacy_authorized"] is False
             and root["issuer_chat"] == ISSUER and root["scope"] == SCOPE and root["keys"] == 247442
             and root["all_keys_independent_arithmetic"] is root["efficacy_authorized"] is False
             and root["prespecified_state_samples"] == 312 and zero(root["finite_arithmetic_sample_cases"])
             and completion_ref in root["segment_completions"], "WRONG_2017_FORMAL_BUCKET_YEAR_EVIDENCE")
        timestamp_order(released_at, root["at"], row["at"])
        return {"status": "OFFICIAL_BUCKET_YEAR_OBSERVED", "full_bucket_year_formally_accepted": True,
                "keys": 247442, "fixed_HELD_samples": 312, "formal_credit": 0, "books": chain, "event": row}

    def cross_readback(self, inode):
        wait_ref, wait, launch, slot_ref, slot = self.actual_parent()
        need(slot["shared_lock"] == inode, "CROSS_SLOT_HAS_DIFFERENT_ORIGINAL_INODE")
        if not self.final.is_file():
            refusal = self.board / "FIRST_CLOSE_REFUSAL.json"
            if refusal.is_file():
                refusal_ref, report = read(refusal)
                expected = [str(self.native), "-I", "-B", str(self.cross / "managed.py"), "read-and-close", slot_ref["sha256"]]
                need(report["source"] == "OWN_SUBPROCESS_WAIT" and report["argv"] == expected
                     and type(report["actual_exit"]) is int, "ORIGINAL_CLOSE_SUBPROCESS_WAIT_REQUIRED")
                if report["actual_exit"] not in (0, 75):
                    raise Rejected("ACTUAL_CROSS_CLOSE_FAILED", actual_exit=report["actual_exit"], original_close_wait=refusal_ref)
            raise Pending("WAIT_CROSS2017_FINAL_READBACK_AND_SAME_INODE_RELEASE")
        final_ref, final = read(self.final)
        independent = required(final["native_terminal_readback"], self.attempt / "NATIVE_TERMINAL_READBACK.json")
        result = required(final["result"], self.attempt / "RESULT.json")
        release = required(final["same_inode_release"], self.attempt / "SAME_INODE_RELEASE.json")
        got = required(result["acquisition"], self.attempt / "LOCK_ACQUIRED.json")
        completion = required(final["completion"], self.owner / "COMPLETED.json")
        phases = self.verify_phases(final["native_phases"], completion)
        daily_release = slot["daily_month"]["refs"]["same_inode_release"]
        need(final == independent | {"native_terminal_readback": final["native_terminal_readback"]}
             and final["status"] == CLOSED and result["status"] == RESULT
             and final["scope"] == result["scope"] == release["scope"] == SCOPE
             and final["segment"] == result["segment"] == release["segment"] == SEGMENT
             and result == required(wait["stdout"], self.attempt / "native.stdout")
             and (final["keys"], final["fixed_HELD_samples"], final["full_bucket_year"], final["formal_credit"]) ==
                 (16484, 46, False, 0)
             and (result["keys"], result["fixed_HELD_samples"], result["full_bucket_year"], result["formal_credit"]) ==
                 (16484, 46, False, 0)
             and result["descriptor_closed"] is True and result["native_phases"] == final["native_phases"]
             and release["parent_wait"] == final["native_wait"] == wait_ref and release["result"] == final["result"]
             and release["completion"] == result["completion"] == final["completion"]
             and got["slot"] == result["slot"] == slot_ref and got["pid"] == wait["pid"]
             and extract_inode(got) == extract_inode(release) == inode
             and got["daily_month_real_release"] == daily_release
             and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
             and release["acquired"] is release["closed"] is True,
             "EXACT_CROSS_TERMINAL_RESULT_AND_SAME_INODE_RELEASE_REQUIRED")
        timestamp_order(launch["at"], got["at"], result["at"], wait["at"], release["acquired_at"], release["closed_at"])
        accepted = self.formal_state(final["completion"], release["closed_at"])
        return {"final": final_ref, "original_result": final["result"], "actual_native_parent": wait_ref,
                "original_phases": final["native_phases"], "phase_exits": phases, "same_inode_release": final["same_inode_release"],
                "closed_at": release["closed_at"], "completion": final["completion"], "acceptance": accepted,
                "original_daily_month_release": daily_release, "original_daily_month_formal": slot["daily_month"]["refs"]["adoption"]}

    def original_coordinates(self, proof, inode, pair_source):
        if any(os.path.lexists(p) for p in (self.order.parent, self.pair_slot.parent)):
            raise Rejected("EXISTING_ORIGINAL_PAIR_OR_2011_ATTEMPT_PRESERVED")
        argv = [str(self.native), "-I", "-B", str(self.pair / "pair.py"), "order-fields", "--attempt", ATTEMPT]
        with subprocess.Popen(argv, cwd=self.cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
            try:
                stdout, stderr = child.communicate(timeout=45)
            except subprocess.TimeoutExpired as error:
                child.kill()
                child.communicate()
                raise Rejected("ORIGINAL_ORDER_FIELDS_PREVIEW_TIMEOUT") from error
        if child.returncode == 75:
            raise Pending("WAIT_ORIGINAL_PAIR_PREVIEW:" + json.loads(stdout)["reason"])
        if child.returncode != 0:
            raise Rejected("ACTUAL_ORIGINAL_ORDER_FIELDS_FAILED", actual_exit=child.returncode, stderr=stderr[:2000])
        out = json.loads(stdout)
        pair, order = out["pair_slot"], out["lane11_order"]
        earlier = pair["predecessor"]
        need(set(out) == {"pair_slot", "lane11_order"} and pair["scopes"] == SCOPES
             and pair["decision"] == "CONTINUE_2010_188808_AND_2011_198252_ON_ONE_INHERITED_LEASE"
             and order["decision"] == "CONTINUE_TECH265_44_2011_198252_FROM_56_BLOCKS_ONLY"
             and pair["issuer"] == ISSUER and pair["attempt"] == order["attempt"] == ATTEMPT
             and pair["maximum_minutes"] == 30 and pair["combined_worker_rss_cap"] == 2 << 30
             and order["binding"]["scope"] == SCOPES["198252"] and order["binding"]["issuer"] == ISSUER
             and order["binding"]["lease_path"] == str(self.lock) and order["binding"]["max_minutes"] >= pair["maximum_minutes"]
             and order["predecessor"] == earlier and earlier["lease"] == inode
             and earlier["paired_release"] == proof["original_daily_month_release"]
             and earlier["paired_formal"] == proof["original_daily_month_formal"]
             and pair_source in pair["sources"] and "lane11_order" not in pair
             and all(k not in x for x in (pair, order) for k in ("start_at", "end_at")),
             "ORIGINAL_PAIR_FIELDS_OR_PREDECESSOR_DRIFT")
        timestamp_order(earlier["formal_at"], proof["closed_at"])
        return out

    def preview(self):
        sources = [pin_bytes(path)[0] for path in self.sources]
        for ref in sources:
            need(ref["sha256"] == self.sources[Path(ref["path"])], "SEALED_ORIGINAL_SOURCE_DRIFT:" + ref["path"])
        inode = lock_identity(self.lock)
        proof = self.cross_readback(inode)
        pair_source = next(ref for ref in sources if ref["path"] == str(self.pair / "pair.py"))
        fields = self.original_coordinates(proof, inode, pair_source)
        if self.cross_readback(inode) != proof or lock_identity(self.lock) != inode:
            raise Pending("WAIT_FOR_STABLE_PREDECESSOR_AFTER_ORIGINAL_PREFLIGHT")
        need(not any(os.path.lexists(p) for p in (self.order.parent, self.pair_slot.parent)),
             "ORIGINAL_PAIR_OR_2011_ATTEMPT_APPEARED_DURING_PREFLIGHT")
        need(all(pin_bytes(Path(ref["path"]))[0] == ref for ref in sources), "SOURCE_CHANGED_DURING_ORIGINAL_PREFLIGHT")
        formal_event = proof["acceptance"].get("event")
        earliest = formal_event["at"] if formal_event else proof["closed_at"]
        return {"status": "TECH265_COORDINATES_READY_AFTER_CROSS2017_SEGMENT", "cross2017": proof,
                "coordinates": fields, "signed_paths": {"pair_slot": str(self.pair_slot), "lane11_order": str(self.order)},
                "must_issue_from": ISSUER, "earliest_slot_start": earliest, "maximum_minutes": 30,
                "lease": inode, "sources": sources}


def observe(context, seconds):
    deadline = time.monotonic() + seconds
    constants = {"signed": False, "production_started": False, "production_lock_opened": False, "formal_credit": 0}
    while True:
        try:
            return context.preview() | constants, 0
        except Pending as error:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return constants | {"status": "WAITING_NO_SLOTS", "reason": str(error),
                                    "expected_cross_readback": str(context.final)}, 75
            time.sleep(min(10, remaining))
        except (Rejected, OSError, KeyError, TypeError, ValueError, IndexError) as error:
            return constants | {"status": "REFUSED_PRESERVE_NO_SLOTS", "reason": str(error)} | getattr(error, "evidence", {}), 1


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("mode", choices=("preview", "watch"))
    cli.add_argument("--wait-seconds", type=int, default=0)
    args = cli.parse_args()
    if not 0 <= args.wait_seconds <= 14400 or (args.mode == "preview" and args.wait_seconds):
        cli.error("bounded watch only, up to 14400 seconds")
    read_guard()
    context = Readback(CROSS, OWNER, BOOKS, LOCK, PAIR, NATIVE, SOURCES, PROJECT)
    out, code = observe(context, args.wait_seconds)
    print(json.dumps(out, ensure_ascii=False, indent=2, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
