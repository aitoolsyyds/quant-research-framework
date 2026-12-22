"""Private stage and controlled dual PRICE265 dispatch after Cross26 Wave15."""
from datetime import timedelta

from borrow import PRIOR, rebind
import cross_proof


rebind("run.py", globals())
original_main, original_runtime, original_run = main, runtime, run
BOARD = WORK / "controller_launch"
WINDOW_MINUTES = 10
STAGE_KEYS = ("FROZEN_PRECHECK.json", "NATIVE_STAGING.json", "SUPPLEMENTAL_SCOPE.json")
LOCAL_CODE = ("borrow.py", "launch.py", "prepare.py", "cross_proof.py", "run.py",
              "managed.py", "supplement.py", "check_wave3.py", "PAIR.json")


def predecessor():
    try:
        return cross_proof.predecessor()
    except cross_proof.Pending as error:
        raise Pending(str(error)) from error


def runtime():
    release = P.read(RELEASE)
    older = P.read(PRIOR / "RELEASE.json")
    require(release["pair"] == list(prepare.PAIR) and release["scope"] == P.SCOPE_ID
            and release["prior_release"] == P.pin(PRIOR / "RELEASE.json")
            and len(release["pins"]) == len({row["path"] for row in release["pins"]})
            and {row["path"] for row in release["pins"]} == (
                {ref["path"] for ref in older["pins"]} | {str(WORK / name) for name in LOCAL_CODE}
                | {str(cross_proof.ENTRY), str(cross_proof.GATE)}),
            "EXACT_NEW_DUAL_NATIVE_RELEASE_INVENTORY_REQUIRED")
    return original_runtime()


def authorize(slot, digest):
    document = read_slot(slot, digest)
    start, end = clock(document["start_at"]), clock(document["end_at"])
    expected = binding()
    require({key: value for key, value in document.items() if key not in {"start_at", "end_at"}} == expected
            and clock(expected["predecessor"]["latest_at"]) <= start <= now() < end
            and end - start <= timedelta(minutes=WINDOW_MINUTES) and P.pin(slot)["sha256"] == digest,
            "CROSS15_SLOT_SCOPE_TIME_OR_PREDECESSOR_DRIFT")
    return document


def exact_dispatch(slot, digest):
    if not BOARD.is_dir():
        raise Pending("ACTUAL_TECHNICAL_DISPATCH_REQUIRED_BEFORE_PRODUCTION_LOCK")
    path = BOARD / "LAUNCH.json"
    end = time.monotonic() + 8
    while not path.is_file() and time.monotonic() < end:
        time.sleep(0.05)
    if not path.is_file():
        raise Pending("ACTUAL_TECHNICAL_DISPATCH_LAUNCH_REQUIRED")
    observed = cross_proof.exact(path, cross_proof.pin(path))
    attempted = cross_proof.exact(BOARD / "DISPATCH_INTENT.json", observed["intent"])
    expected = [sys.executable, "-B", "-u", str(ENTRY), "run", "--slot", str(slot), "--slot-sha256", digest]
    require(observed["source"] == "ACTUAL_CHILD_LAUNCH" and observed["argv"] == attempted["argv"] == expected
            and observed["slot"] == attempted["slot"] == P.pin(slot)
            and observed["pid"] == os.getpid() and observed["parent"] == os.getppid()
            and observed["birth_identity"] == list(P.process_identity(os.getpid())),
            "EXACT_REAL_TECHNICAL_DISPATCH_IDENTITY_REQUIRED")


def run(slot, digest):
    # Record refusal before the original run can open its shared lease.
    read_slot(slot, digest)
    exact_dispatch(slot, digest)
    return original_run(slot, digest)


def stage_only():
    runtime()
    prepare.preview()
    # The isolated staging adapter opens neither the shared production lock nor numerical inputs.
    return prepare.stage()


def entry(argv):
    if argv == ["frozen-preflight"]:
        runtime()
        return prepare.preview()
    if argv == ["stage"]:
        return stage_only()
    if argv == ["slot-template"]:
        return {"status": "UNSIGNED_SCOPE_ONLY", "binding": binding(), "max_minutes": WINDOW_MINUTES,
                "production_started": False, "authorization_issued": False}
    return original_main()


if __name__ == "__main__":
    try:
        require(__debug__, "UNOPTIMIZED_PYTHON_REQUIRED")
        report = entry(sys.argv[1:])
        if isinstance(report, int):
            raise SystemExit(report)
        print(json.dumps(report, ensure_ascii=False, indent=2))
    except (Pending, BlockingIOError) as error:
        print(json.dumps(dict(status="PENDING_NO_COMPUTE", reason=str(error)), ensure_ascii=False))
        raise SystemExit(75)
    except (AssertionError, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        print(json.dumps(dict(status="REJECTED_OR_FAILED_PRESERVE", reason=str(error)), ensure_ascii=False))
        raise SystemExit(2)
