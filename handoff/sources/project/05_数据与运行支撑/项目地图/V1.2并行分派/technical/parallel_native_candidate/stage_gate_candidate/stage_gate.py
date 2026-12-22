"""Wait for the exact Wave19 proofs and invoke only the frozen next-pair stage."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time


HOME = Path(__file__).resolve().parent
OWNER = HOME.parent
sys.path.insert(0, str(OWNER))
import run as original


P = original.P
PAIR = (196163, 196419)
FINISHED = (195587, 195971)
PAIR_SHA = "6c2e2b63240416832bae5aa5e520f82aef6e0e040b4e91e7126977f45040023a"
RELEASE_SHA = "9361db86eeed12f33bc7f991174e0143e2802bc4684355ea2762ec6949f93282"
PARTITION_SOURCE = OWNER.with_name("generic_full_bucket_admission_candidate") / "RESULT.json"
PARTITION = HOME / "RETAINED_PARTITION_15.json"
PARTITION_SHA = "a785fc051e6f0503d538681bc690f8b7bf3391767d0473b8df3cea90842fec5f"
WAVE19 = OWNER.with_name("wave19_next_coverage")
WAVE19_PRECHECK_SHA = "4e38b93cd07064d4cb53cf1e75a6daba29e1ed438e79202c068cedd0ffbf279e"
CROSS14 = OWNER.parents[1] / "cross26/wave14"
CROSS14_HANDOFF_SHA = "7c033c12239070f3e888aa03199fc6aad00875d3db7e75ac65acbf1a41424cc4"
READY_PATHS = {"wait": "NATIVE_WAIT.json", "native": "NATIVE_RESULT.json", "supplement": "SUPPLEMENT_RESULT.json"}
CONTROLS = ("FROZEN_PRECHECK.json", "SUPPLEMENTAL_SCOPE.json", "NATIVE_STAGING.json")
EXPECTED_OWNER_FILES = frozenset((*P.CONTROLS, "recover.py", "PREFLIGHT.json"))
CMD = [str(P.ROOT / ".venv-qlib/bin/python"), "-B", str(OWNER / "run.py"), "stage", "--pair-sha256", PAIR_SHA]
STAGE_CAP_SECONDS = 120
TERMINAL_CHECK = """
import json
from pathlib import Path
import sys

validator = Path(sys.argv[1])
sys.path.insert(0, str(validator.parent))
import handoff144

if Path(handoff144.__file__).resolve() != validator:
    raise ValueError("EXACT_WAVE19_TERMINAL_VALIDATOR_REQUIRED")
inputs = json.load(sys.stdin)
try:
    result = handoff144.technique_terminal(inputs["binding"], inputs["lease"])
except handoff144.prior.NotReady as error:
    print(str(error))
    raise SystemExit(75)
print(json.dumps(result))
"""


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def canonical(path, directory=False):
    need(path.resolve() == path and (path.is_dir() if directory else path.is_file()),
         f"NONCANONICAL_STAGE_OR_RECEIPT:{path.name}")
    return path


def exact_pin(path, digest):
    reference = P.pin(canonical(path))
    need(reference["sha256"] == digest, f"SEALED_SOURCE_DRIFT:{path.name}")
    return reference


def frozen_order(targets, partition, wave19_plan, proposed):
    selected = tuple(row["native"] for row in wave19_plan["candidates"])
    verified = [row["native"] for row in partition["verified_candidate_owners"]]
    need(partition["scope_id"] == wave19_plan["scope"] == P.SCOPE_ID
         and len(targets) == 38 and len(verified) == len(set(verified)) == 15
         and set(verified) <= set(targets) and not partition["rejected_evidence"]
         and not partition["unexpected_parallel_owners"], "EXACT_RETAINED_PARTITION_EVIDENCE_REQUIRED")
    missing = [native for native in sorted(targets) if native not in verified]
    need(missing == partition["missing_natives"] and len(missing) == 23
         and tuple(missing[:2]) == selected == FINISHED, "EXACT_WAVE19_FIRST_TWO_REQUIRED")
    next_pair = tuple(missing[2:4])
    need(next_pair == tuple(proposed) == PAIR, "NEXT_ADJACENT_FROZEN_PAIR_REQUIRED")
    return dict(preceding=list(selected), next=list(next_pair), after=list(missing[4:6]))


def check_plan():
    pair_ref = exact_pin(OWNER / "PAIR.json", PAIR_SHA)
    release = exact_pin(OWNER / "RELEASE.json", RELEASE_SHA)
    partition_ref = exact_pin(PARTITION, PARTITION_SHA)
    wave19_ref = exact_pin(WAVE19 / "FROZEN_PRECHECK.json", WAVE19_PRECHECK_SHA)
    validator = exact_pin(CROSS14 / "handoff144.py", CROSS14_HANDOFF_SHA)
    wave19 = P.read(Path(wave19_ref["path"]))
    targets = original.launch.E.original.doc(wave19["frozen_targets"])["targets"]
    pairs = frozen_order({int(k): v for k, v in targets.items()}, P.read(PARTITION), wave19,
                         P.read(Path(pair_ref["path"]))["natives"])
    original.runtime()
    return dict(pair=pair_ref, release=release, partition=partition_ref, frozen_wave19=wave19_ref,
                retained_partition_original_path=str(PARTITION_SOURCE),
                original_terminal_validator=validator, adjacency=pairs)


def exact_terminal_refs(refs):
    for name, filename in READY_PATHS.items():
        path = WAVE19 / filename
        need(refs[name]["path"] == str(path), f"FOREIGN_OR_TEMPORARY_WAVE19_RECEIPT:{name}")
        need(refs[name] == P.pin(canonical(path)), f"WAVE19_RECEIPT_DRIFT:{name}")


def independent_terminal(validator, binding, lease):
    # Cross26 and PRICE265 both have a top-level prepare module. Use a fresh interpreter for Cross26.
    check = subprocess.run([sys.executable, "-B", "-c", TERMINAL_CHECK, validator["path"]], cwd=CROSS14,
                           input=json.dumps(dict(binding=binding, lease=lease)), text=True,
                           capture_output=True, timeout=60, check=False)
    if check.returncode == 75:
        raise original.Pending(check.stdout.strip())
    need(check.returncode == 0, "ORIGINAL_WAVE19_TERMINAL_VALIDATOR_FAILED: " + check.stderr.strip())
    need(P.pin(Path(validator["path"])) == validator, "ORIGINAL_WAVE19_TERMINAL_VALIDATOR_CHANGED")
    return json.loads(check.stdout)


def actual_terminal():
    for name in (*READY_PATHS.values(), "NATIVE_LAUNCH.json", "COORDINATOR_SLOT.json"):
        path = WAVE19 / name
        if os.path.lexists(path):
            canonical(path)
    preliminary = original.predecessor()
    exact_terminal_refs(preliminary)
    terminal = P.read(canonical(WAVE19 / "NATIVE_WAIT.json"))
    supplemental = P.read(canonical(WAVE19 / "SUPPLEMENT_RESULT.json"))
    need(terminal["source"] == "ACTUAL_PARENT_WAIT"
         and type(terminal["native_exit"]) is int and terminal["native_exit"] == 0
         and type(supplemental["native_exit"]) is int and supplemental["native_exit"] == 0
         and all(type(row["exit"]) is int and row["exit"] == 0 for row in supplemental["checks"]),
         "EXACT_INTEGER_WAVE19_WAIT_AND_SUPPLEMENT_EXITS_REQUIRED")
    # The original Cross14 consumer also verifies all twelve exact compute waits and both B/supplement paths.
    validator = exact_pin(CROSS14 / "handoff144.py", CROSS14_HANDOFF_SHA)
    native = P.read(canonical(WAVE19 / "NATIVE_RESULT.json"))
    slot = P.read(canonical(WAVE19 / "COORDINATOR_SLOT.json"))
    binding = {key: value for key, value in slot.items() if key not in {"start_at", "end_at"}}
    lease = {**preliminary["same_inode"], "observed_open_pids": native["post_close_openers"]}
    independent = independent_terminal(validator, binding, lease)
    need((independent["parent_wait"], independent["native_result"], independent["supplement_result"]) ==
         tuple(preliminary[name] for name in ("wait", "native", "supplement")),
         "ORIGINAL_WAVE19_TERMINAL_BINDINGS_DIFFER")
    exact_terminal_refs(preliminary)
    return preliminary | {"independent_phase_and_supplement": independent}


def stage_state(root):
    controls = {}
    owner_files = {}
    for name in CONTROLS:
        path = root / name
        if os.path.lexists(path):
            controls[name] = P.pin(canonical(path))
    for native in PAIR:
        directory = root / f"2010_03_{native}"
        if os.path.lexists(directory):
            files = list(canonical(directory, directory=True).iterdir())
            known = {path.name: P.pin(canonical(path)) for path in files if path.name in EXPECTED_OWNER_FILES}
            extras = sorted(path.name for path in files if path.name not in EXPECTED_OWNER_FILES)
            owner_files[str(native)] = dict(files=known, other_entries=extras)
    def populated(path):
        return os.path.lexists(path) and (
            path.is_symlink() or not path.is_dir() or next(path.iterdir(), None) is not None)
    if any(populated(root / name) for name in ("slots", "attempts")) or any(
        value["other_entries"] for value in owner_files.values()
    ):
        status = "PRODUCTION_OR_FOREIGN_OWNER_MATERIAL_PRESENT"
    elif not controls and not owner_files:
        status = "FRESH"
    elif set(controls) == set(CONTROLS) and len(owner_files) == 2 and all(
        set(value["files"]) == EXPECTED_OWNER_FILES for value in owner_files.values()
    ):
        status = "PUBLISHED_REQUIRES_ORIGINAL_VERIFY"
    else:
        status = "PARTIAL_STAGE_PRESERVED_NO_AUTORETRY"
    return dict(status=status, controls=controls, owners=owner_files)


def probe():
    sources = check_plan()
    state = stage_state(OWNER)
    need(state["status"] in ("FRESH", "PUBLISHED_REQUIRES_ORIGINAL_VERIFY"), state["status"])
    terminal = actual_terminal()
    verified = original.prepare.verify() if state["status"] == "PUBLISHED_REQUIRES_ORIGINAL_VERIFY" else None
    return dict(status="STAGED_ORIGINAL_VERIFIED" if verified else "READY_FOR_ORIGINAL_STAGE",
                frozen=sources, predecessor=terminal, original_stage=verified, state=state)


def append(record):
    path = HOME / "STAGE_INVOCATIONS.jsonl"
    need(path.resolve() == path, "NONCANONICAL_STAGE_GATE_JOURNAL")
    with path.open("a", encoding="utf-8") as out:
        out.write(json.dumps(dict(at=original.now().isoformat(), **record), ensure_ascii=False) + "\n")
        out.flush()
        os.fsync(out.fileno())


def stage_when_ready(wait_seconds, poll_seconds):
    need(os.environ.get("CODEX_THREAD_ID") == original.COORDINATOR, "EXACT_COORDINATOR_CHAT_REQUIRED")
    lock = HOME / "stage_follower.lock"
    need(lock.resolve() == lock, "NONCANONICAL_STAGE_GATE_PRIVATE_LOCK")
    with lock.open("a") as lease:
        fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        deadline = time.monotonic() + wait_seconds
        while True:
            try:
                proof = probe()
                break
            except original.Pending:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(remaining, poll_seconds))
        if proof["status"] == "STAGED_ORIGINAL_VERIFIED":
            return proof | {"stage_invoked": False, "reused": True}
        need(stage_state(OWNER)["status"] == "FRESH", "STAGED_SCOPE_CHANGED_BEFORE_START")
        need(actual_terminal() == proof["predecessor"], "WAVE19_PROOF_CHANGED_BEFORE_START")
        append(dict(event="ORIGINAL_STAGE_INVOCATION", argv=CMD, predecessor=proof["predecessor"]["wait"]))
        started = time.monotonic()
        try:
            child = subprocess.run(CMD, cwd=P.ROOT, capture_output=True, text=True, check=False,
                                   timeout=STAGE_CAP_SECONDS)
        except (OSError, subprocess.SubprocessError) as error:
            append(dict(event="ORIGINAL_STAGE_INVOCATION_FAILED", detail=str(error), state=stage_state(OWNER)))
            raise
        append(dict(event="ORIGINAL_STAGE_RETURN", exit=child.returncode, stdout=child.stdout,
                    stderr=child.stderr, seconds=time.monotonic() - started))
        need(child.returncode == 0, "ORIGINAL_STAGE_FAILED_PRESERVE_ACTUAL_ATTEMPT")
        returned = json.loads(child.stdout)
        verification = original.prepare.verify()
        need(returned == verification and stage_state(OWNER)["status"] == "PUBLISHED_REQUIRES_ORIGINAL_VERIFY",
             "ORIGINAL_STAGE_READBACK_CHANGED")
        return proof | dict(status="STAGED_ORIGINAL_VERIFIED", stage_invoked=True, reused=False,
                            original_stage=verification)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("state", "preflight", "stage", "wait-stage"))
    parser.add_argument("--wait-seconds", type=int, default=7200)
    parser.add_argument("--poll-seconds", type=int, default=15)
    args = parser.parse_args()
    try:
        if args.action == "state":
            result = stage_state(OWNER)
        elif args.action == "preflight":
            result = probe()
        else:
            need(0 <= args.wait_seconds <= 7200 and 1 <= args.poll_seconds <= 60, "BOUNDED_WAIT_ARGUMENTS_REQUIRED")
            result = stage_when_ready(args.wait_seconds if args.action == "wait-stage" else 0, args.poll_seconds)
    except (BlockingIOError, original.Pending) as error:
        print(json.dumps(dict(status="PENDING_NO_STAGE", reason=str(error) or "STAGE_FOLLOWER_ALREADY_RUNNING")))
        return 75
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(json.dumps(dict(status="REFUSED_OR_FAILED", reason=str(error)), ensure_ascii=False))
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    assert __debug__
    raise SystemExit(main())
