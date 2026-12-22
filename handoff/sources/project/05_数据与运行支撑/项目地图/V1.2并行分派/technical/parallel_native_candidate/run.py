"""Single PRICE265 lease owner supervising two original native lanes."""

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
from tempfile import NamedTemporaryFile
import time

import prepare


P, WORK, launch = prepare.P, prepare.WORK, prepare.launch
ENTRY = Path(__file__).resolve()
WAVE19 = prepare.WAVE19
ATTEMPTS = WORK / "attempts"
RELEASE = WORK / "RELEASE.json"
PROTOCOL = WORK.with_name("wave18_next_coverage") / "run.py"
COORDINATOR = "REF_REDACTED"


class Pending(Exception):
    pass


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def now():
    return datetime.now(timezone.utc)


def clock(instant):
    parsed = datetime.fromisoformat(instant)
    require(parsed.utcoffset() is not None, "UTC_OFFSET_REQUIRED")
    return parsed


def publish(path, record):
    with NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as stream:
        pending = Path(stream.name)
        try:
            json.dump(record, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
            os.link(pending, path)
        finally:
            pending.unlink()
    return P.pin(path)


def runtime():
    release = P.read(RELEASE)
    for reference in release["pins"]:
        prepare.check_pin(reference)
    spec = spec_from_file_location("_price265_single_lane_protocol", PROTOCOL)
    protocol = module_from_spec(spec)
    spec.loader.exec_module(protocol)
    worker = protocol.worker
    require(Path(worker.__file__).resolve() == launch.WAVE7 / "run_wave7.py"
            and Path(worker.one.__code__.co_filename).resolve() == WORK.parent / "wave5/run_wave5.py"
            and worker.one.__globals__["launch"] is launch
            and worker.one.__globals__["WORK"] == WORK,
            "ORIGINAL_WAVE19_WORKER_BINDING_CHANGED")
    return protocol


def predecessor():
    waited, started, result, checks, slot = [
        WAVE19 / name for name in ("NATIVE_WAIT.json", "NATIVE_LAUNCH.json", "NATIVE_RESULT.json",
                                   "SUPPLEMENT_RESULT.json", "COORDINATOR_SLOT.json")
    ]
    if not waited.is_file():
        raise Pending("WAVE19_ACTUAL_WAIT_PENDING")
    terminal = P.read(waited)
    require(terminal["native_exit"] == 0, "WAVE19_ORIGINAL_FAILURE_PRESERVED")
    if not checks.is_file():
        raise Pending("WAVE19_SUPPLEMENT_TERMINAL_PENDING")
    native, supplement, acquisition = P.read(result), P.read(checks), P.read(started)
    require(terminal["source"] == "ACTUAL_PARENT_WAIT" and terminal["launch"] == P.pin(started)
            and terminal["pid"] == acquisition["pid"]
            and acquisition["slot_sha256"] == P.pin(slot)["sha256"]
            and acquisition["argv"][3:] == [str(WAVE19 / "run.py"), "run", "--slot-sha256",
                                           acquisition["slot_sha256"]]
            and native["scope"] == P.SCOPE_ID and native["slot"] == P.pin(slot)
            and native["status"] == "PASS_NATIVE_STRUCTURE_AND_ORIGINAL_CHECKS"
            and native["own_descriptor_closed"] is True and terminal["pid"] not in native["post_close_openers"]
            and native["formal_credit"] == 0, "WAVE19_EXACT_NATIVE_TERMINAL_REQUIRED")
    natives = [195587, 195971]
    require(supplement["native_wait"] == P.pin(waited) and supplement["native_result"] == P.pin(result)
            and supplement["native_exit"] == 0 and supplement["status"] == "PASS_BOTH_SUPPLEMENTS"
            and supplement["formal_credit_delta"] == 0
            and [row["native"] for row in native["completed"]] == natives
            and [row["native"] for row in supplement["checks"]] == natives, "EXACT_WAVE19_SUPPLEMENT_PAIR_REQUIRED")
    for row, verified in zip(native["completed"], supplement["checks"], strict=True):
        owner = WAVE19 / f"2010_03_{row['native']}"
        actual = owner / "native" / f"{row['native']}_isolated_check" / "check.exit.json"
        summary = owner / "independent_arithmetic/SUMMARY.json"
        require(row["readback"] == P.pin(owner / "READBACK.json") and row["native_check_exit"] == P.pin(actual)
                and P.read(actual)["native_exit"] == 0 and P.read(actual)["reason"] is None
                and verified["passed"] is True and verified["exit"] == 0 and verified["summary"] == P.pin(summary),
                "WAVE19_PER_OWNER_READBACK_DRIFT")
        arithmetic = P.read(summary)
        require(arithmetic["native"] == row["native"] and arithmetic["readback"] == row["readback"]
                and arithmetic["target_comparisons"] == 5292 and not arithmetic["failures"]
                and arithmetic["formal_credit_delta"] == 0, "WAVE19_SUPPLEMENT_OUTPUT_DRIFT")
    shared = native["same_inode"]
    require(shared["path"] == str(P.LOCK) and native["fiscal"]["same_inode"] == shared,
            "WAVE19_PRODUCTION_INODE_LINK_CHANGED")
    return dict(wait=P.pin(waited), native=P.pin(result), supplement=P.pin(checks), same_inode=shared)


def binding():
    previous = predecessor()
    if not prepare.RESULT.is_file():
        raise Pending("FROZEN_NEXT_PAIR_NOT_STAGED")
    runtime()
    return dict(schema="PRICE265_TWO_NATIVE_SUPERVISORS_V1", issuer=COORDINATOR, scope=P.SCOPE_ID,
                pair=P.pin(launch.PAIR), order=list(launch.CANDIDATES), staged=prepare.verify(),
                predecessor=previous, release=P.pin(RELEASE))


def read_slot(slot, digest):
    require(os.environ.get("CODEX_THREAD_ID") == COORDINATOR, "EXACT_COORDINATOR_CHAT_REQUIRED")
    require(slot is not None and digest and slot.is_absolute() and slot.resolve() == slot
            and slot.parent == WORK / "slots" and slot.is_file()
            and P.pin(slot)["sha256"] == digest, "EXACT_PARALLEL_COORDINATOR_SLOT_REQUIRED")
    return P.read(slot)


def authorize(slot, digest):
    document = read_slot(slot, digest)
    start, end = clock(document["start_at"]), clock(document["end_at"])
    expected = binding()
    passed = P.read(Path(expected["predecessor"]["supplement"]["path"]))
    require({k: v for k, v in document.items() if k not in {"start_at", "end_at"}} == expected
            and clock(passed["at_finished"]) <= start <= now() < end and P.pin(slot)["sha256"] == digest,
            "PARALLEL_SLOT_SCOPE_OR_TIME_CHANGED")
    return document


def descriptor(fd, lock_path, expected):
    held, named = os.fstat(fd), lock_path.stat()
    require((held.st_dev, held.st_ino) == (named.st_dev, named.st_ino)
            and expected == dict(path=str(lock_path), device=held.st_dev, inode=held.st_ino),
            "EXACT_INHERITED_LEASE_REQUIRED")
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return dict(**expected, descriptor=fd)


@contextmanager
def lane_journal(attempt):
    def append(event, **fields):
        with (attempt / "events.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(dict(at=now().isoformat(), event=event, **fields), ensure_ascii=False) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
    yield append


def collect_lane(protocol, lease, native, attempt):
    with lane_journal(attempt) as append:
        owner = launch.configure(native)
        manifest = launch.check_manifest(native)
        worker = protocol.worker
        sys.path.append(str(WORK.with_name("wave3")))
        import resume_wave3
        require(Path(resume_wave3.__file__).resolve() == WORK.with_name("wave3") / "resume_wave3.py"
                and resume_wave3.WORK == WORK and (WORK / "check_wave3.py").is_file(),
                "ORIGINAL_INDEPENDENT_CHECK_ENTRY_MISSING")
        # These bindings are local to this independent interpreter.
        worker.one.__globals__["append"] = append
        resume_wave3.append = append
        readback = protocol.checked_candidate(native, owner, manifest)
        if readback is None:
            worker.one(lease, native)
            readback = protocol.checked_candidate(native, owner, manifest)
        else:
            append("COMPLETED_NATIVE_REUSED", native=native, evidence=readback)
        require(readback is not None, "EXACT_ORIGINAL_NATIVE_READBACK_REQUIRED")
        check = P.pin(owner / "native" / f"{native}_isolated_check" / "check.exit.json")
        return dict(native=native, readback=readback, native_check_exit=check)


def lane(slot, digest, attempt, native, fd):
    document = read_slot(slot, digest)
    require(native in launch.CANDIDATES and attempt is not None and attempt.resolve() == attempt
            and attempt.parent.parent == ATTEMPTS and attempt.name == str(native)
            and attempt.is_dir(), "EXACT_ONE_LANE_ATTEMPT_REQUIRED")
    parent = P.read(attempt.parent / "STARTED.json")
    identity = P.process_identity(parent["pid"])
    require(parent["pid"] == os.getppid() and identity is not None and parent["identity"] == list(identity)
            and parent["slot"] == P.pin(slot) and parent["slot"]["sha256"] == digest
            and parent["order"] == document["order"] == list(launch.CANDIDATES)
            and document["pair"] == P.pin(launch.PAIR) and document["release"] == P.pin(RELEASE)
            and parent["lease"]["descriptor"] == fd and type(fd) is int,
            "EXACT_PARENT_AND_SLOT_REQUIRED")
    lease_pin = descriptor(fd, P.LOCK, document["predecessor"]["same_inode"])
    protocol = runtime()

    def stopped(signum, _):
        raise InterruptedError(f"LANE_SIGNAL_{signum}")

    signal.signal(signal.SIGTERM, stopped)
    signal.signal(signal.SIGINT, stopped)
    with os.fdopen(fd, "a") as lease:
        row = collect_lane(protocol, lease, native, attempt)
    return dict(**row, lease=lease_pin, pid=os.getpid(), identity=list(P.process_identity(os.getpid())),
                formal_credit=0)


def host_pressure():
    status = subprocess.check_output(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"],
                                     text=True, timeout=5)
    return int(status.strip())


def sample_rss(active):
    output = subprocess.check_output(["ps", "-axo", "pid=,ppid=,rss="], text=True, timeout=5)
    rows = [tuple(map(int, line.split())) for line in output.splitlines()]
    descendants = set(active)
    while extra := {pid for pid, parent, _ in rows if parent in descendants} - descendants:
        descendants.update(extra)
    return sum(rss * 1024 for pid, _, rss in rows if pid in descendants)


def supervise(lease, attempt, commands, monitor):
    started = {}
    ended = {}
    try:
        for native, command in commands.items():
            home = attempt / str(native)
            home.mkdir()
            try:
                with (home / "stdout.log").open("xb") as stdout, (home / "stderr.log").open("xb") as stderr:
                    child = subprocess.Popen(command, stdout=stdout, stderr=stderr, pass_fds=(lease.fileno(),),
                                             start_new_session=True)
            except OSError as error:
                ended[native] = dict(native=native, spawn_error=repr(error), source="SUBPROCESS_SPAWN_ERROR")
                publish(home / "WAIT.json", ended[native])
            else:
                started[native] = child
                publish(home / "LAUNCH.json", dict(pid=child.pid, argv=command,
                                                  identity=P.process_identity(child.pid)))
        while any(native not in ended for native in started):
            monitor(started)
            for native, child in started.items():
                if native not in ended and child.poll() is not None:
                    ended[native] = dict(native=native, pid=child.pid, native_exit=child.wait(),
                                         source="ACTUAL_PARENT_WAIT", at=now().isoformat())
                    publish(attempt / str(native) / "WAIT.json", ended[native])
            if any(native not in ended for native in started):
                time.sleep(0.1)
    finally:
        for native, child in started.items():
            if native in ended:
                continue
            if child.poll() is None:
                child.terminate()
            code = child.wait()
            publish(attempt / str(native) / "WAIT.json", dict(native=native, pid=child.pid, native_exit=code,
                                                            source="ACTUAL_PARENT_WAIT", at=now().isoformat()))
    return [ended[native] for native in commands]


def run(slot, digest):
    document = authorize(slot, digest)
    require(host_pressure() == 1 and shutil.disk_usage(WORK).free >= (8 << 30) + 2 * (256 << 20),
            "HOST_PRESSURE_OR_DISK_RESERVE")
    interrupted = None

    def stop(signum, _):
        nonlocal interrupted
        interrupted = signum

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    peak_rss = 0
    next_poll = 0

    def monitor(started):
        nonlocal next_poll, peak_rss
        if interrupted:
            raise InterruptedError(f"PARENT_SIGNAL_{interrupted}")
        if time.monotonic() >= next_poll:
            peak_rss = max(peak_rss, sample_rss({child.pid for child in started.values() if child.poll() is None}))
            require(host_pressure() < 4 and shutil.disk_usage(WORK).free >= 8 << 30, "HOST_RESOURCE_STOP")
            next_poll = time.monotonic() + 1

    with launch.compute_lease() as lease:
        require(authorize(slot, digest) == document, "PARALLEL_SLOT_CHANGED_WHILE_ACQUIRING")
        lease_pin = descriptor(lease.fileno(), P.LOCK, document["predecessor"]["same_inode"])
        attempt = ATTEMPTS / f"{time.time_ns()}_{os.getpid()}"
        attempt.mkdir(parents=True)
        publish(attempt / "STARTED.json", dict(pid=os.getpid(), identity=P.process_identity(os.getpid()),
                                             slot=P.pin(slot), order=list(launch.CANDIDATES), lease=lease_pin))
        commands = {native: [sys.executable, "-B", "-u", str(ENTRY), "lane", "--slot", str(slot),
                            "--slot-sha256", digest, "--attempt", str(attempt / str(native)),
                            "--native", str(native), "--fd", str(lease.fileno())]
                    for native in launch.CANDIDATES}
        outcomes = supervise(lease, attempt, commands, monitor)
        for row in outcomes:
            if row.get("native_exit") == 0:
                lane_result = attempt / str(row["native"]) / "LANE_RESULT.json"
                end = P.read(lane_result)
                require(end["pid"] == row["pid"] and end["native"] == row["native"]
                        and end["lease"] == lease_pin and end["formal_credit"] == 0, "LANE_RESULT_BINDING_MISMATCH")
                row["result"] = P.pin(lane_result)
    return publish(attempt / "NATIVE_RESULT.json", dict(
        status="PASS_TWO_ORIGINAL_NATIVE_LANES" if all(row.get("native_exit") == 0 for row in outcomes)
        else "PARTIAL_OR_FAILED_LANES_PRESERVED", outcomes=outcomes, own_descriptor_closed=True,
        same_inode=document["predecessor"]["same_inode"], aggregate_sampled_worker_tree_rss=peak_rss,
        slot=P.pin(slot), formal_credit=0))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preflight", "stage", "run", "lane"))
    parser.add_argument("--pair-sha256")
    parser.add_argument("--slot", type=Path)
    parser.add_argument("--slot-sha256")
    parser.add_argument("--attempt", type=Path)
    parser.add_argument("--native", type=int)
    parser.add_argument("--fd", type=int)
    args = parser.parse_args()
    try:
        if args.action == "stage":
            require(os.environ.get("CODEX_THREAD_ID") == COORDINATOR and args.pair_sha256
                    and launch.PAIR.is_file() and P.pin(launch.PAIR)["sha256"] == args.pair_sha256,
                    "EXACT_STAGE_PAIR_AND_COORDINATOR_REQUIRED")
            predecessor()
            runtime()
            result = prepare.stage()
        elif args.action == "preflight":
            result = binding()
        elif args.action == "lane":
            result = lane(args.slot, args.slot_sha256, args.attempt, args.native, args.fd)
            publish(args.attempt / "LANE_RESULT.json", result)
        else:
            result = run(args.slot, args.slot_sha256)
            if P.read(Path(result["path"]))["status"] != "PASS_TWO_ORIGINAL_NATIVE_LANES":
                print(json.dumps(result, ensure_ascii=False))
                return 2
    except (Pending, BlockingIOError) as error:
        print(json.dumps(dict(status="PENDING_NO_COMPUTE", reason=str(error)), ensure_ascii=False))
        return 75
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(json.dumps(dict(status="REJECTED_OR_FAILED", reason=str(error)), ensure_ascii=False))
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    assert __debug__
    raise SystemExit(main())
