"""Reconcile the frozen queues, then rerun the released plan-only entry points."""
from collections import Counter, defaultdict
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import mkdtemp
from types import SimpleNamespace
from datetime import datetime
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
W28 = MONTHLY / "wave28"
D17 = LANES / "daily6/wave17"
sys.path.insert(0, str(W28))
import prepare as monthly

load, read, pin, checked, seal, need = (monthly.load, monthly.read, monthly.pin, monthly.checked,
                                        monthly.seal, monthly.need)
day = load("_wave17_daily_readonly", D17 / "preflight59.py")
S, W, H, R = day.S, day.W, day.H, day.R
FILES = set(H.L.NAMES)
CROSS = LANES / "cross26/wave11"
FISCAL = LANES / "fiscal/wave18/production_candidate"
DAY_RECEIPT = D17 / "formal_receive_candidate/MODERATOR_FORMAL_ACCEPTANCE.json"
MONTH_RECEIPT = W28 / "formal_receive_candidate/MODERATOR_FORMAL_ACCEPTANCE.json"
SCOPE_TOKEN = re.compile(r"(?<![\w-])(?:other39-daily6|month61)\.\d\d\.20\d\d(?!\d)")


def now():
    return datetime.now(ZoneInfo("Australia/Melbourne")).isoformat()


def formal_pins(snapshot):
    return {name: dict(path=str(S.CTL / name), bytes=len(data), sha256=sha256(data).hexdigest())
            for name, data in snapshot["raw"].items() if name in FILES}


def install_guard(allowed):
    guarded = monthly.bind(monthly.guard, HERE=HERE)(allowed, [])
    def audit(event, args):
        need(event not in ("fcntl.flock", "fcntl.lockf", "os.link", "os.symlink"), "WAVE29_NO_LOCK_OR_LINK")
        guarded(event, args)
        if event != "open" or isinstance(args[0], int):
            return
        p = Path(os.fsdecode(args[0])).resolve()
        need(p.suffix != ".lock", "WAVE29_NO_LOCK_OPEN")
        if p.suffix.lower() in {".npy"}:
            need(str(p) in allowed, "WAVE29_UNAPPROVED_PAYLOAD " + str(p))
    sys.addaudithook(audit)


def processes():
    lines = subprocess.check_output(["/bin/ps", "-ww", "-axo", "pid=,ppid=,stat=,command="], text=True)
    return [line.strip().split(maxsplit=3) for line in lines.splitlines()]


def day_queue(snapshot, ps):
    matrix_file, queue_file, progress_file = (S.FROZEN / "ALL_SCOPE_READY.json",
                                               H.QUEUE / "QUEUE.json", H.QUEUE / "PROGRESS.json")
    matrix = H.frozen_matrix()
    axis = json.loads(snapshot["raw"][H.L.PROGRESS])[S.AXIS]
    queue = read(queue_file)["tasks"]
    old = [row["task"] for row in read(progress_file)]
    need(len(queue) == len(set(queue)) and set(queue) <= matrix.keys() and queue[:len(old)] == old,
         "DAILY_FROZEN_QUEUE_OR_ORIGINAL_PREFIX_DRIFT")
    booked = {}
    for line in snapshot["raw"][H.L.EVENTS].splitlines():
        event = json.loads(line)
        task = event.get("task_id")
        slots = event.get("slots") or []
        if event.get("event") != S.EVENT:
            need(task not in matrix and set(slots).isdisjoint(matrix), "DAILY_FOREIGN_SLOT")
            continue
        need(task in matrix and task not in booked and slots == [task], "DAILY_DUPLICATE_OR_UNKNOWN_SLOT")
        need((event["keys"], event["samples"]) == (matrix[task]["keys"], matrix[task].get("samples", 72)),
             "DAILY_FROZEN_EVENT_DRIFT " + task)
        booked[task] = event
    need((len(booked), sum(e["keys"] for e in booked.values())) == (axis["accepted_bucket_years"], axis["accepted_keys"])
         and (len(matrix), sum(r["keys"] for r in matrix.values())) == (axis["planned_bucket_years"], axis["planned_keys"]),
         "DAILY_AXIS_DRIFT")
    pending = [task for task in queue if task not in booked]
    need(set(pending) == matrix.keys() - booked.keys(), "DAILY_PENDING_SET_DRIFT")
    latest = next(reversed(booked.values()))
    accept = read(DAY_RECEIPT)
    need(accept["first"]["event"] == latest == booked[queue[queue.index(pending[0])-1]]
         and accept["candidate"] == latest["evidence"] and accept["first"]["progress"] == axis
         and accept["repeat_added"] == 0 and accept["unique_formal_events"] == 1
         and axis["receipt"] == latest["evidence"]["path"], "DAILY_PREVIOUS_FORMAL_NOT_CLOSED")
    candidate = W.checked(latest["evidence"])
    pair = W.checked(candidate["pair"])
    terminal = candidate["pair_terminal"]
    wait = W.checked(terminal["parent_wait"])
    release = W.checked(terminal["same_lock_release"])
    identity = R.LOCK.stat()
    need(pair["status"] == "PASS_PAIR" and pair["shared_fd_closed"] and pair["drain"]["all_other_openers_gone"]
         and pair["business"]["daily"]["result"] == candidate["result"]
         and pair["business"]["daily"]["exits"] == candidate["native_exits"]
         and pair["waits"]["daily"] == W.checked(candidate["outer_wait"])
         and all(entry["native_exit"] == 0 and entry["source"] == "OWN_SUBPROCESS_WAIT" for entry in pair["waits"].values())
         and wait["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == 0 and wait["controller_result"] == candidate["pair"]
         and release["native_parent_wait"] == terminal["parent_wait"] and release["acquired"] and release["closed"]
         and (release["device"], release["inode"]) == (identity.st_dev, identity.st_ino),
         "DAILY_FORMAL_PREVIOUS_NATIVE_TERMINAL_DRIFT")
    for role, ref in zip(("compute", "check"), candidate["native_exits"], strict=True):
        exit_record = W.checked(ref)
        need(exit_record["phase"] == role and exit_record["native_exit"] == exit_record["supervisor_exit"] == 0,
             "DAILY_PREVIOUS_NATIVE_CHILD_NOT_CLOSED")
    return matrix, pending, dict(axis=axis, frozen_matrix=pin(matrix_file), original_queue=pin(queue_file),
                                 original_paused_progress=pin(progress_file), previous_event=latest,
                                 previous_formal=pin(DAY_RECEIPT), previous_pair=candidate["pair"],
                                 previous_pair_terminal=terminal)


def daily_retention(matrix, pending, ps):
    by_coordinate = {(r["bucket"], r["year"]): task for task, r in matrix.items()}
    bare = re.compile(r"daily6_wave\d+_(\d\d)_(20\d\d)_run_\d+")
    legacy = re.compile(r"other6_native_(\d\d)_(20\d\d)_v\d+")
    marker_names = {"RESULT_READY.json", "SEGMENT_READY.json", "OWNER.json", "EXPECTED_READY.json",
                    "PROJECTION.json", "EXPECTED_CANDIDATE.json", "COMPUTE_RECEIPT.json", "CHECK_RECEIPT.json"}
    files = subprocess.check_output(["rg", "--files", "--hidden", "--no-ignore", "-g", "!**/.venv*/**",
                                     str(S.BOARD), str(LANES / "daily6")], text=True, timeout=40).splitlines()
    keep = set(pending)
    controls, named = defaultdict(list), defaultdict(set)
    for name in files:
        path = Path(name)
        if path.name in marker_names:
            row = read(path)
            if isinstance(row, dict):
                identifiers = [row.get(k) for k in ("task", "task_id", "scope_id", "scope")]
                scopes = {x for x in identifiers if isinstance(x, str)} & keep
                if isinstance(row.get("scope"), dict) and row.get("origin") == "REAL":
                    x = row["scope"]
                    scopes |= {by_coordinate.get((x.get("bucket"), str(x.get("year"))))} & keep
                for scope in scopes:
                    controls[scope].append(pin(path))
        for part in path.parts:
            scope = part
            if m := bare.fullmatch(part) or legacy.fullmatch(part):
                scope = by_coordinate.get((int(m[1]), m[2]))
            if scope in keep:
                named[scope].add(str(Path(*path.parts[:path.parts.index(part)+1])))
    rows = []
    for task in pending:
        owned = S.owned_native(task)
        old_prep = S.GOAL / "other6_ordinary_scope_batch_v1/native" / task
        frozen = S.FROZEN / task
        owners = [path for source in sorted(named[task]) if not (path := Path(source)).is_relative_to(frozen)
                  and path != old_prep]
        matches = [{"pid": int(pid), "state": state} for pid, _, state, argv in ps
                   if "python" in argv.split(maxsplit=1)[0].lower() and task in argv]
        prior_meta = sorted(x.name for x in old_prep.iterdir()) if old_prep.is_dir() else []
        state = ("OWNER_OR_RETAINED_OUTPUT" if owners or owned.exists() or controls[task] or matches
                 else "SPECIAL_OPEN_UNAUTHORIZED" if matrix[task]["special_open_input_required"]
                 else "NO_FOUND_OWNER_CONTROL_OR_WORKER")
        rows.append(dict(scope=task, state=state, keys=matrix[task]["keys"], historical_owner_exists=owned.exists(),
                         matching_control_pins=controls[task], named_roots=[str(p) for p in owners],
                         old_preparation_files=prior_meta, processes=matches))
    return rows, dict(files_scanned=len(files), marker_names=sorted(marker_names),
                      scope="Original board, original historical owner and prepared candidate paths, daily lane and process inventory")


def month_queue(ps):
    scan_module = monthly.scan_existing
    inventory_ref = pin(scan_module.INVENTORY)
    inventory = read(checked(inventory_ref))
    probe = monthly.read(W28 / "WHOLE_HORIZON_RETAINED_SCAN.json")["other_retained_partial_controls"][0]["scope"]
    _, live = monthly.reconcile(probe, inventory)
    scan_module.THIS = probe
    scan = scan_module.scan()
    need(scan["formal_baseline"]["formal_event_file"] == live["events"], "MONTH_FORMAL_CHANGED_DURING_SCAN")
    rows = monthly.bind(monthly.priority, YEAR=max(row["year"] for row in inventory["rows"]))(
        inventory["rows"], set(live["accepted_scopes"]), scan)
    for row in rows:
        scope = row["scope"]
        wave_paths = sorted(str(p) for p in MONTHLY.glob(f"wave*/{scope}") if not p.is_relative_to(HERE))
        matches = [{"pid": int(pid), "state": state} for pid, _, state, argv in ps
                   if "python" in argv.split(maxsplit=1)[0].lower() and scope in argv]
        row.update(wave_scope_directories=wave_paths, exact_scope_processes=matches)
        if row["status"] == "FROZEN_RELEASED_UNOWNED" and (wave_paths or matches):
            row["status"] = "OTHER_WAVE_OR_PROCESS_OWNER"
    event, = [e for line in monthly.EVENTS.read_bytes().splitlines()
              if (e := json.loads(line)).get("slots") == ["month61.36.2016"]]
    receipt = read(MONTH_RECEIPT)
    need(receipt["unique_formal_events"] == 1 and receipt["repeat_added"] == 0
         and read(checked(receipt["actual_evidence"])) == event["evidence"]
         and (receipt["official_bucket_years"], receipt["official_keys"]) ==
             (live["axis"]["accepted_bucket_years"], live["axis"]["accepted_keys"]),
         "MONTH_PREVIOUS_FORMAL_SCOPE_OR_TERMINAL_DRIFT")
    return rows, scan, dict(inventory=inventory_ref, axis=live["axis"], formal_event_pin=live["events"],
                            formal_progress_pin=live["progress"], previous_event=event, previous_formal=pin(MONTH_RECEIPT),
                            frozen_release_audit=pin(monthly.select_earliest.AUDIT),
                            original_native_registry=pin(monthly.select_earliest.NODES))


def queue_scan():
    allowed = {}
    install_guard(allowed)
    formal = H.raw_formal()
    ps = processes()
    matrix, pending, daily = day_queue(formal, ps)
    daily_rows, coverage = daily_retention(matrix, pending, ps)
    monthly_rows, retained, monthly_base = month_queue(ps)
    need(H.raw_formal() == formal, "THREE_BOOKS_CHANGED_DURING_SCAN")
    daily.update(pending=daily_rows, coverage=coverage, first_unposted=pending[0],
                 original_first_ordinal=read(H.QUEUE / "QUEUE.json")["tasks"].index(pending[0])+1)
    monthly_base.update(pending=monthly_rows, retained=retained,
                        unowned_in_frozen_order=[r["scope"] for r in monthly_rows if r["status"] == "FROZEN_RELEASED_UNOWNED"])
    out = seal(HERE / "QUEUE_SCAN.json", dict(at=now(), formal_three_books=formal_pins(formal),
                                            daily=daily, monthly=monthly_base))
    print(json.dumps(dict(queue=out, daily=[(r["scope"], r["state"]) for r in daily_rows[:8]],
                          daily_status=Counter(r["state"] for r in daily_rows),
                          monthly=monthly_base["unowned_in_frozen_order"][:8],
                          monthly_status=Counter(r["status"] for r in monthly_rows),
                          retained_counts=retained["status_counts"],
                          retained_complete=[r["scope"] for r in retained["read_only_adoption_candidates"]]),
                     ensure_ascii=False))


def baseline():
    scan = read(HERE / "QUEUE_SCAN.json")
    need(formal_pins(H.raw_formal()) == scan["formal_three_books"], "THREE_BOOKS_CHANGED_SINCE_QUEUE_SCAN")
    return scan


def daily_preflight():
    scan = baseline()
    first = scan["daily"]["pending"][0]
    need(first["state"] == "NO_FOUND_OWNER_CONTROL_OR_WORKER", "DAILY_FIRST_HAS_EARLIER_OWNER_OR_OUTPUT")
    task = first["scope"]
    record = H.frozen_matrix()[task]
    frozen = S.FROZEN / task / "execution_v1"
    ready = read(frozen / "READY.json")
    plan = read(checked(ready["first_bucket_plan"]))
    projection = read(frozen / "PROJECTION_SCOPE.json")
    other = [record["scope"], ready["targets"], *projection["code"].values()]
    references = plan["controls"] + list(plan["code"].values()) + list(plan["source_bindings"].values())
    references += [plan[k] for k in ("calendar", "qual_commit", "qual_index", "qual_npz", "census", "native_index")]
    allowed = {ref["path"]: ref for ref in (*plan["parts"], *references, *other)}
    install_guard(allowed)
    root = Path(mkdtemp(prefix="daily-readonly-", dir=HERE))
    board = root / "unclaimed_preview_owner"
    owner = day.bind(day.prior.empty_owner, {"HERE": HERE})(record, frozen, board)
    scope, pins = day.bind(day.prior.frozen_contract, {"HERE": HERE})(record, frozen)
    source = D17.with_name("wave3") / "run50.py"
    original = day.bind(H.preflight_control, {"RUN50_SOURCE": source},
                        ('HERE.parent / "wave3/run50.py"', "RUN50_SOURCE"))
    run = day.bind(day.prior.orig_plan, {"HERE": HERE, "W14": D17, "H": SimpleNamespace(preflight_control=original),
                                        "write": day.bind(day.prior.write, {"HERE": HERE})})
    result = run(scope, frozen, board, pins, root)
    need(not board.exists() and not (root / "owner/state").exists() and not (root / "owner/outputs").exists(),
         "DAILY_PREVIEW_CREATED_OWNER_STATE_OR_OUTPUT")
    legacy = result["original"]["dry_runs"]["legacy_registry"]
    need(legacy["native_exit"] == 2 and legacy["body"]["status"] == "REJECTED",
         "DAILY_VIOLATION_REFUSAL_CHANGED")
    need(formal_pins(H.raw_formal()) == scan["formal_three_books"], "THREE_BOOKS_CHANGED_DURING_DAILY_PLAN")
    out = seal(HERE / "DAILY_PREFLIGHT.json",
               dict(status="PASS_ORIGINAL_DAILY_EXACT_READ_ONLY", at=now(), scope=task, queue=pin(HERE / "QUEUE_SCAN.json"),
                    source_programs=[pin(D17 / "preflight59.py"), pin(D17 / "launch59.py"),
                                     pin(day.W16 / "preflight58.py"), pin(day.W16.with_name("wave15") / "preflight_next.py"),
                                     pin(D17.with_name("wave7") / "handoff52.py"), pin(source)],
                    ownership=owner, frozen=scope, input_permission_passed=True, original_plan=result,
                    sample_plan=ready["sample_plan"], original_version_plan=ready["first_bucket_plan"],
                    three_books_unchanged=True, production_started=False, production_lock_opened=False))
    print(json.dumps(out, ensure_ascii=False))


def monthly_preflight():
    scan = baseline()
    queue = scan["monthly"]
    need(not queue["retained"]["read_only_adoption_candidates"], "RETAINED_COMPLETE_MONTH_HAS_PRIORITY")
    scope = queue["unowned_in_frozen_order"][0]
    bucket, year = map(int, scope.split(".")[1:])
    selected = next(row for row in queue["pending"] if row["scope"] == scope)
    owner_root = Path(mkdtemp(prefix="monthly-readonly-", dir=HERE)) / scope
    fixture = owner_root.parent
    allowed, opens = {}, []
    install_guard(allowed)
    native_guard = monthly.bind(monthly.guard, HERE=HERE)
    sys.addaudithook(native_guard(allowed, opens))
    need(not any(p.exists() for p in monthly.historical_paths(scope))
         and not [p for p in MONTHLY.glob(f"wave*/{scope}") if not p.is_relative_to(HERE)],
         "MONTH_PRIOR_OWNER_OR_OUTPUT_APPEARED")
    lease = monthly.recovery.LANE / f"bucket_leases/bucket_{bucket:02d}.lock"
    from pair_parent import observed_openers
    holders = observed_openers(lease)
    need(lease.is_file() and not holders, "MONTH_ORIGINAL_PRIVATE_LEASE_BUSY_OR_MISSING")
    old_processes = monthly.bind(monthly.prior.process_check, MONTH=scope, HIST=monthly.HIST)()
    runner = checked(read(MONTHLY / "wave7/RESULT.json")["runner"])
    sys.path.insert(0, str(MONTHLY / "wave7"))
    import entry as native_entry
    node, row, _ = monthly.prepare(owner_root, scope, selected, persist=False)
    binder = monthly.prepare_month
    binder.SCOPE, binder.BUCKET, binder.YEAR = scope, bucket, year
    annual = binder.controlled_readset(runner, node, row, owner_root, native_entry)
    annual["native_date_caps"] = {str(k): v for k, v in annual["native_date_caps"].items()}
    frozen_b = annual["frozen_B_states"]
    need(sum(x["keys"] for x in annual["expected_parts"].values()) == row["keys"] == frozen_b["full_keys"]
         and frozen_b["sample_keys"] == row["source_expectation_keys"] == 1464
         and not annual["original_quote_ok"] and not annual["effects"], "MONTH_EXACT_FROZEN_YEAR_DRIFT")

    owner_root.mkdir()
    source = checked(read(MONTHLY / "wave19/NEXT_SCOPE.json")["sources"]["entry"])
    adapter = fixture / "next_entry.py"
    with adapter.open("xb") as out:
        out.write(source.read_bytes())
    need(pin(adapter)["sha256"] == pin(source)["sha256"], "MONTH_PINNED_ADAPTER_COPY_DRIFT")
    yr = seal(owner_root / "YEAR_READSET.json", annual)
    target = owner_root / "runs" / scope
    task = node["task"] | {"cwd": str(owner_root), "outputs": [str(target)]}
    for label, phase in (("command", "compute"), ("check_command", "check")):
        task[label] = task[label][:3] + [str(adapter), str(owner_root), phase, scope]
    from contracts import digest
    binding = node["isolated_binding"] | {"task": task, "adapter": pin(adapter), "year_readset": yr}
    full = node | {"task": task, "isolated_binding": binding, "identity": digest(binding)}
    node_ref = seal(owner_root / f"{scope}.native_plan.json", full)
    previous = read(W28 / "MONTH_CONTROL.json")
    installed = previous["installed"]
    for field in ("scheduler", "manifest", "entry"):
        checked(installed[field])
    empty = monthly.bind(monthly.prior.preview, HERE=fixture, OWNER=owner_root, MONTH=scope)(
        installed, node_ref, yr, task)
    control = dict(status="READ_ONLY_CONTROL_ONLY", month=dict(scope=scope, owner=str(owner_root),
                   state=str(owner_root / "native_state"), output=str(target),
                   private_lock=str(lease), identity=full["identity"], keys=row["keys"],
                   samples=row["source_expectation_keys"], node=node_ref, year_readset=yr,
                   inventory=queue["inventory"], source=pin(HERE / "QUEUE_SCAN.json")),
                   installed=installed, receipt_code=previous["receipt_code"],
                   resource={k: node[k] for k in ("work_resource", "check_resource")},
                   native_empty_plan=empty, timeout_seconds=task["timeout_seconds"], shared_lock_path=str(R.LOCK),
                   full_key_sha256=row["full_key_sha256"], sample_key_sha256=row["source_expectation_keys_sha256"],
                   year_counts=dict(parts=len(annual["expected_parts"]), frames=len(annual["prepared_frames"]),
                                    native_caps=len(annual["native_date_caps"])))
    control_ref = seal(fixture / "MONTH_CONTROL.json", control)
    admission = monthly.bind(monthly.admitted, HERE=fixture, MONTH=scope)(control, annual, allowed, opens)
    need(formal_pins(H.raw_formal()) == scan["formal_three_books"] and not any(
        (owner_root / name).exists() for name in monthly.FILES), "MONTH_PLAN_CHANGED_FORMAL_OR_OWNER_STATE")

    native_entry_source = admission["checked_native_gate"]
    native_gate = load("_wave29_original_month_gate", checked(native_entry_source))
    gate = monthly.bind(native_gate.month_preflight, HERE=fixture, CONTRACT=fixture/"MONTH_CONTROL.json", MONTH=scope)
    tests = {}
    for name, change, message in (("owner_mismatch", {"owner": str(owner_root / "unauthorized")}, "MONTH_EXACT_OWNER"),
                                  ("identity_mismatch", {"identity": "0" * 64}, "MONTH_ANNUAL_IDENTITY")):
        try:
            gate(control | {"month": control["month"] | change}, body_hash=False)
        except ValueError as error:
            need(str(error) == message, "MONTH_WRONG_NATIVE_REJECTION " + str(error))
            tests[name] = dict(result="REFUSED", message=str(error), original_entry=native_entry_source)
        else:
            raise AssertionError("MONTH_VIOLATION_NOT_REFUSED " + name)
    deny = owner_root / "deny_control_child.py"
    need(empty and read(checked(empty))["inert_child_exit"] == 78, "MONTH_INERT_WORKER_DID_NOT_REFUSE")
    out = seal(HERE / "MONTH_PREFLIGHT.json",
               dict(status="PASS_ORIGINAL_MONTH_PLAN_AND_EXACT_ANNUAL_ADMISSION", at=now(), scope=scope,
                    queue=pin(HERE / "QUEUE_SCAN.json"), control=control_ref, owner_evidence=selected,
                    original_month_private_lease_holders=holders, old_stopped_processes=old_processes,
                    frozen_B=frozen_b, adapter_source=pin(source), frozen_runner=pin(runner),
                    wave28_precedent=pin(W28 / "prepare.py"), prior_installed_control=pin(W28 / "MONTH_CONTROL.json"),
                    exact_qualification_axis=pin(monthly.ELIGIBILITY), denied_worker=pin(deny),
                    native_refusals=tests, admission=admission, raw_quotes_opened=False, payload_rows_decoded=False,
                    three_books_unchanged=True, production_started=False, production_lock_opened=False))
    print(json.dumps(out, ensure_ascii=False))


if __name__ == "__main__":
    action, = sys.argv[1:] or ["scan"]
    {"scan": queue_scan, "daily": daily_preflight, "monthly": monthly_preflight}[action]()
