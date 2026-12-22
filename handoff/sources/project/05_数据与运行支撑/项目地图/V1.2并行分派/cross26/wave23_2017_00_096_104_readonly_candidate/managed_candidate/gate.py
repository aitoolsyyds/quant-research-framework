"""Read-only Cross26 096_104 admission against the selected actual Fiscal Wave32."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import shutil
import sys
from types import FunctionType


HERE = Path(__file__).resolve().parent
CROSS = HERE.parents[1]
W22 = CROSS / "wave22_2017_00_080_088_readonly_candidate"
FISCAL_HOME = CROSS.parent / "fiscal/wave32_202107_202108_readonly_candidate"
FISCAL_BOARD = FISCAL_HOME / "managed_candidate/attempt-001/controller_launch"
FISCAL_RUN = FISCAL_BOARD.parent / "run-001"
DRIVER = FISCAL_HOME / "managed_candidate/managed.py"
FISCAL_FINAL = FISCAL_HOME / "adoption_candidate/FINAL_READBACK.json"
FISCAL_PUBLISHER = FISCAL_FINAL.with_name("adopt.py")
FISCAL_PUBLISHER_SHA = "265d5b5b2d80abf9ea28b4ae7a9fb31a60d74470b040591dca2d3769f81993bd"
FISCAL_SCOPE = "fiscal162.202107.202108"
FISCAL_COUNTS = (140, 54_624_132)
FISCAL_KEYS, FISCAL_SAMPLES = 980_262, 5_832
PERIODS = ["202107", "202108"]
SCOPE, SEGMENT = "cross26.00.2017", "096_104"
PLAN_SHA = "8ceff04915a2e0ef02fd17b6a70cc6442605395e4298e53a1644d60474598c1a"
PREFIX = ["000_008", "016_024", "032_040", "048_056", "064_072", "080_088"]
PENDING = "WAIT_ACTUAL_WAVE32_FORMAL140_AND_SAME_INODE_RELEASE"
FISCAL_READY = "ORIGINAL_WAVE32_FORMAL140_AND_SIX_CROSS_RELEASES_VERIFIED"


def load(path, digest, name):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("EXACT_PRIOR_SOURCE_CHANGED:" + str(path))
    module = module_from_spec(spec_from_file_location(name, path))
    sys.modules[name] = module
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


G = load(W22 / "managed_candidate/gate.py", "7b168b08b522a09d971ebebc5f3407bf7205a65e46569cd6f1abf75ea379cf7f",
         "_cross080_approved_gate")
Q, O, R, C = G.Q, G.O, G.R, G.C
need, pin, exact, at_path, zero = G.need, G.pin, G.exact, G.at_path, G.zero
sealed = Q.sealed
LOCK, PROJECT, ACTIVE_JOURNAL, YEAR_QUEUE, QUEUE_SHA, READY = (
    G.LOCK, G.PROJECT, G.ACTIVE_JOURNAL, G.YEAR_QUEUE, G.QUEUE_SHA, G.READY)
SECOND_OWNER, THIRD_OWNER, FOURTH_OWNER, FIFTH_OWNER, SIXTH_OWNER = (
    G.SECOND_OWNER, G.THIRD_OWNER, G.FOURTH_OWNER, G.FIFTH_OWNER, G.FUTURE_OWNER)
FUTURE_OWNER = R.R.OWNER_ROOT / R.R.OWNER_PATTERN.format(part=SEGMENT)
VENV = PROJECT / ".venv-qlib/bin/python"


def fence(event, args):
    if event == "open" and isinstance(args[0], (str, bytes, Path)):
        path = Path(args[0]) if not isinstance(args[0], bytes) else Path(args[0].decode())
        need(path.suffix != ".npz", "WAVE23_NO_NUMERIC_BODY")
    O.audit(event, args)


def original_manifest():
    queue_ref = sealed(YEAR_QUEUE, QUEUE_SHA)
    release = sealed(O.SOURCE / "RELEASE.json", O.ROOT_RELEASE_SHA)
    queue = exact(queue_ref)
    prior_manifest = exact(sealed(W22 / "INPUT_MANIFEST.json", "473cedec243413cb0661171ed11751bd5795401dbe2238f7db5799a5d62bae22"))
    need(prior_manifest["original_queue"] == queue_ref and prior_manifest["original_release"] == release,
         "ORIGINAL_APPROVED_METADATA_NOT_BOUND")
    authority, caps = prior_manifest["frozen_input_authority"], prior_manifest["original_caps"]
    plans = [exact(row["plan"]) for row in queue["jobs"]]
    grid = [{"id": row["id"], "offsets": row["offsets"], "keys": row["expected_keys"],
             "fixed_HELD_samples": row["sample_count"]} for row in queue["jobs"]]
    i = len(PREFIX)
    need([r["id"] for r in grid[: i + 2]] == [*PREFIX, SEGMENT, "112_120"]
         and queue["scope"] == SCOPE and queue["formal_credit"] == 0,
         "EXACT_ORIGINAL_SEVENTH_QUEUE_ROW_REQUIRED")
    row, plan, segment = queue["jobs"][i], plans[i], grid[i]
    need(row["plan"]["sha256"] == PLAN_SHA
         and (row["offsets"], segment["offsets"], row["expected_keys"], row["sample_count"],
              segment["keys"], segment["fixed_HELD_samples"]) == ([96, 104], [96, 104], 15392, 18, 15392, 18),
         "EXACT_ORIGINAL_096_PLAN_SCOPE_CHANGED")
    days, samples = plan["selected_endpoint_dates"], list(map(tuple, plan["prespecified_sample_keys"]))
    older_days = {d for original in plans[:i] for d in original["selected_endpoint_dates"]}
    older_samples = {tuple(k) for original in plans[:i] for k in original["prespecified_sample_keys"]}
    need((len(days), days[0], days[-1], len(set(samples))) == (16, "2017-05-22", "2017-06-13", 18)
         and not older_days.intersection(days) and not older_samples.intersection(samples),
         "ORIGINAL_096_FROZEN_DATE_OR_SAMPLE_DOMAIN_CHANGED")
    request, gold, carrier = (exact(ref) for ref in (queue["request"], queue["gold"], plan["shared_manifest"]))
    witnesses = {tuple(entry["key"]): entry for entry in gold["values"] if entry["key"][0] in days}
    need(len(witnesses) == 18 and all(r["state"] == "HELD" and r["raw"] is r["exact"] is None for r in witnesses.values())
         and set(witnesses) == set(samples) and plan["expected_keys"] == row["expected_keys"]
         and plan["source_pins"] == plans[5]["source_pins"]
         and plan["request"] == queue["request"] and plan["gold"] == authority["gold"]
         and plan["shared_manifest"] == authority["capsule"]
         and plan["original_input_closure"] == plans[5]["original_input_closure"]
         and authority["raw_price_body_opens"] == authority["prepared_carrier_body_opens"] == 0,
         "FROZEN_HELD_SAMPLE_OR_ORIGINAL_METADATA_AUTHORITY_DRIFT")
    closure = exact(plan["original_input_closure"])
    licensing = O.read(Path(queue["request"]["path"]).with_name("INPUT_BINDING.json"))
    licensed = [part for bucket in licensing["readset"] for part in bucket["parts"]]
    need(closure["input_source_binding"] == authority["input_binding"] == queue["input_source_binding"]
         and closure["declared_shared_files"] == carrier["files"]
         and len(licensed) == 731 and len(licensing["readset"]) == 64
         and {r["path"]: r for r in licensed} == {r["path"]: r for r in carrier["read_ledger"]}
         and len(carrier["files"]) == 3 and len(request["sources"]) == 26,
         "APPROVED_LICENSED_CARRIER_METADATA_DRIFT")
    for entry in licensed + carrier["files"]:
        path = Path(entry["path"])
        need(path.resolve() == path and path.stat().st_size == entry["bytes"],
             "ORIGINAL_LICENSED_SOURCE_PATH_OR_LENGTH_CHANGED:" + str(path))
    plan_ref = pin(Path(row["directory"]) / "PLAN_REF.json")
    need(exact(plan_ref) == row["plan"] and plan["execution_invocation"]["plan_ref_file"] == plan_ref["path"],
         "ORIGINAL_096_PLAN_REFERENCE_CHANGED")
    sys.path.insert(0, str(O.V6))
    import receipts
    bind = FunctionType(O.native_template.__code__, O.native_template.__globals__ | {"FUTURE_OWNER": FUTURE_OWNER})
    route = bind(receipts, queue | {"jobs": [row]}, plan)
    return {"scope": SCOPE, "segment": SEGMENT, "exact_segment": segment | {
        "exact_dates": days, "date_blocks": {"96": days[:8], "104": days[8:]}},
        "original_queue": queue_ref, "original_release": release, "original_plan": row["plan"], "original_plan_ref": plan_ref,
        "ordinal": 7, "next_segment": "112_120", "native_template": route, "original_caps": caps,
        "original_licensed_authority": authority, "source_control_count": len(plan["source_pins"]),
        "window": R.capsule_window(request, carrier, days),
        "fixed_original_HELD_samples": [witnesses[k] for k in samples],
        "prefix": grid[:i], "prefix_keys": sum(r["keys"] for r in grid[:i]),
        "prefix_HELD": sum(r["fixed_HELD_samples"] for r in grid[:i]),
        "formal_credit": 0, "finite_arithmetic_samples": 0, "strict_historical_PIT": False}


def retained_six(inode, frozen):
    home = W22 / "managed_candidate"
    board = home / "attempt-001"
    source = sealed(home / "terminal_readback.py", "f85d20276dc15418098f9e96833b434809deb8d30a9f74576bd8cb9b06f38145")
    receipt_ref = sealed(home / "controller_after_fiscal138_001/INDEPENDENT_TERMINAL_READBACK_V2.json",
                         "868fcf46e81dfd5e3c0ae5d1442ed6c1d0a0db1dc1bad2d235a46430867fe7b2")
    report = exact(receipt_ref)
    sixth = at_path(report["terminal"], board / "NATIVE_TERMINAL_READBACK.json")
    parent = at_path(sixth["native_wait"], board / "WAIT.json")
    launch = at_path(parent["launch"], board / "LAUNCH.json")
    slot_ref = sealed(home / "SLOT-attempt-001.json", "520737eb7e1247642f4646e4278a52d33dfea01fb3bcd6683c3c29c7cf3640d1")
    slot = exact(slot_ref)
    parent_result = at_path(sixth["result"], board / "RESULT.json")
    acquired = at_path(parent_result["acquisition"], board / "LOCK_ACQUIRED.json")
    release = at_path(report["same_inode_release"], board / "SAME_INODE_RELEASE.json")
    need(launch["slot"] == slot_ref and sixth_matches_report(sixth, report)
         and acquired["latest_real_predecessor_release"] == report["wave31_fiscal_release"]
         and exact(parent["stdout"]) == parent_result and parent["pid"] == launch["pid"] == acquired["pid"]
         and release["result"] == sixth["result"] and release["parent_wait"] == sixth["native_wait"],
         "EXACT_CROSS080_V2_NATIVE_ANCESTRY_CHANGED")
    previous = slot["prior_cross26"]
    first, second, third, fourth, fifth = [previous[f"{name}_segment"]
                                          for name in ("first", "second", "third", "fourth", "fifth")]
    refs = [(first, "actual_native_parent", "same_inode_release", "original_phases"),
            (second, "parent", "release", "phases"),
            (third | {"actual_native_parent": exact(third["original_terminal"])["native_wait"]},
             "actual_native_parent", "same_inode_release", "actual_AB"),
            (fourth | {"actual_AB": exact(fourth["terminal"])["native_phases"]},
             "parent", "same_inode_release", "actual_AB"),
            (fifth, "actual_parent", "same_inode_release", "actual_AB"),
            (sixth, "native_wait", "same_inode_release", "native_phases")]
    closed = []
    for row, (entry, wait_key, release_key, phases_key) in zip(frozen["prefix"], refs, strict=True):
        part = row["id"]
        owner = R.R.OWNER_ROOT / R.R.OWNER_PATTERN.format(part=part)
        done = at_path(entry["completion"], owner / "COMPLETED.json")
        wait, released = exact(entry[wait_key]), exact(entry[release_key])
        partial = at_path(entry[phases_key]["original_partial_check"], owner / "validation_output/PARTIAL_CHECK.json")
        O.parent(wait)
        need(wait["segment"] == part and O.closure(released, inode)
             and released["parent_wait"] == entry[wait_key] and released["completion"] == entry["completion"]
             and done["validated_group"]["proof"]["path"].startswith(str(owner) + "/")
             and partial["complete"] is False and partial["differences"] == 0
             and (partial["full_keys"], partial["independent_samples"], partial["states"]) ==
             (row["keys"], row["fixed_HELD_samples"], {"HELD": row["keys"]}),
             "CROSS_RETAINED_NATIVE_PARTIAL_OR_RELEASE_CHANGED:" + part)
        for stage in ("compute", "check"):
            phases = entry[phases_key]
            started, ended = exact(phases[stage + "_launch"]), exact(phases[stage + "_exit"])
            need(zero(ended["native_exit"]) and started["pid"] == ended["pid"],
                 "CROSS_RETAINED_NATIVE_PHASE_EXIT_CHANGED:" + part)
        closed.append(released["closed_at"])
    O.timestamps(*closed)
    return previous | {"sixth_segment": {"reader": source, "independent_terminal": receipt_ref,
                       "native_terminal": report["terminal"], "completion": sixth["completion"], "actual_parent": sixth["native_wait"],
                       "actual_AB": sixth["native_phases"], "same_inode_release": report["same_inode_release"], "closed_at": closed[-1]}}


def sixth_matches_report(native, report):
    return (native["scope"], native["segment"], native["keys"], native["fixed_HELD_samples"],
            native["formal_credit"], native["full_bucket_year"]) == (SCOPE, "080_088", 15652, 21, 0, False) and (
        native["native_phases"] == report["actual_original_AB"] and native["same_inode_release"] == report["same_inode_release"])


def fiscal_running(inode, sixth):
    driver = sealed(DRIVER, "fbf72a583f3aa356f4233590a34adb03c53792a3a9ceacff1ef3e1632e16304d")
    stage_ref = sealed(FISCAL_BOARD.parent / "STAGING.json", "e9fd9b31d4419820df4cff378ba8fc10612943803ffd4e9046f9dc5b9354ad95")
    order_ref = sealed(FISCAL_BOARD.parent / "CONTROLLER_ORDER.json", "108d4b37f36d30cb6e2ff419143d771523e62ed3668693408b1e0473745780fb")
    stage, order = exact(stage_ref), exact(order_ref)
    launch_ref = sealed(FISCAL_BOARD / "LAUNCH.json", "f31f3170e6542bacd39a7718ed82060998c344fb35c8bd89f8e5b0ff6d66c444")
    launch = exact(launch_ref)
    prefix = [str(VENV), "-I", "-B", "-u", str(DRIVER)]
    admission = exact(pin(FISCAL_RUN / "admission.json"))
    pred = stage["predecessors"]
    pair_ref = pred["day06_month31_formal"]
    pair_path = CROSS.parent / "monthly/next_after_day908_month666_candidate/managed_day06_month31_candidate/adoption_candidate/FINAL_READBACK.json"
    pair = at_path(pair_ref, pair_path)
    need(pair_ref == sealed(pair_path, "0abff7ff4402d0228d8a6705b5646fcc68569b888f6f2179e4728735af5d91e2")
         and pair["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
         and pred["cross080"]["terminal"] == sixth["native_terminal"] and pred["cross080"]["release"] == sixth["same_inode_release"]
         and order["staging"] == launch["staged"] == admission["staged"] == stage_ref and launch["order"] == order_ref
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["argv"] == prefix + ["run", stage_ref["sha256"], order_ref["sha256"]]
         and stage["scope"] == order["scope"] == launch["scope"] == FISCAL_SCOPE
         and order["status"] == "RELEASED_FOR_THIS_SCOPE" and stage["implementation"] == driver
         and stage["shared_lock"] == order["shared_lock"] == inode
         and order["formal_files"] == pred["current_bookkeeping"]["books"]
         and order["formal_files"] == pair["formal_books"]
         and launch["identity"] == admission["parent_identity"] and launch["pid"] == admission["pid"]
         and admission["predecessors"]["controller_order_receipt"] == order_ref
         and admission["predecessors"]["queue_predecessors"] == pred and admission["predecessors"]["ready"] is True
         and [admission["lock_device"], admission["lock_inode"]] == [inode["device"], inode["inode"]]
         and (stage["periods"], stage["expected_keys"], stage["expected_samples"]) == (PERIODS, FISCAL_KEYS, FISCAL_SAMPLES),
         "WAVE32_SELECTED_REAL_PARENT_ADMISSION_OR_ANCESTRY_CHANGED")
    children, pending = {}, {}
    for role in ("compute", "check"):
        lp, ip, wp = [FISCAL_RUN / f"{role}.{suffix}.json" for suffix in ("launch", "identity", "exit")]
        for path in (lp, ip, wp):
            if not path.is_file():
                pending[path.name] = str(path)
        if not lp.is_file() or not ip.is_file():
            need(role != "compute", "WAVE32_SELECTED_ORIGINAL_A_LAUNCH_REQUIRED")
            continue
        entry, ident = pin(lp), pin(ip)
        phase, identity = exact(entry), exact(ident)
        argv = phase["argv"]
        need(argv[:7] == prefix + ["child", role] and len(argv) == 9 and argv[7].isdecimal() and int(argv[7]) >= 3
             and argv[8] == stage_ref["sha256"] and phase["pid"] == identity["pid"] and identity["ppid"] == launch["pid"]
             and phase["observed_process_identity"] == [identity["pid"], identity["start_identity"]]
             and [phase["heavy_lock_device"], phase["heavy_lock_inode"]] == [inode["device"], inode["inode"]]
             and [identity["inherited_lock_device"], identity["inherited_lock_inode"]] == [inode["device"], inode["inode"]]
             and identity["staged_sha256"] == stage_ref["sha256"], "WAVE32_ORIGINAL_PHASE_IDENTITY_DRIFT:" + role)
        end = pin(wp) if wp.is_file() else None
        if end:
            wait = exact(end)
            need(wait["source"] == "OWN_SUBPROCESS_WAIT" and wait["launched"] == entry and wait["argv"] == argv
                 and wait["pid"] == phase["pid"] and zero(wait["exit_code"]), "WAVE32_NONZERO_OR_WRONG_PHASE_EXIT:" + role)
        children[role] = {"launch": entry, "identity": ident, "wait": end, "pid": phase["pid"]}
    buckets = {}
    for month in PERIODS:
        keys = 0
        files = sorted((FISCAL_RUN / "output" / f"period={month}").glob("bucket=*/commit.json"))
        for path in files:
            commit = exact(pin(path))
            bucket = int(path.parent.name.split("=", 1)[1])
            expected = stage["calendar"][month]["keys_by_bucket"]
            want = expected[f"{bucket:02}"] if isinstance(expected, dict) else expected[bucket]
            need((commit["period"], commit["bucket"], commit["keys"]) == (month, bucket, want),
                 "WAVE32_FROZEN_BUCKET_METADATA_CHANGED:" + str(path))
            keys += commit["keys"]
        buckets[month] = {"received_buckets": len(files), "expected_buckets": 64, "keys_in_commit_metadata": keys}
    return {"driver": driver, "original_parent": launch_ref, "parent_pid": launch["pid"], "stage": stage_ref, "order": order_ref,
            "children": children, "bucket_metadata": buckets, "missing": pending,
            "baseline_formal": pair_ref, "baseline_books": order["formal_files"]}


def formal_post_attempt(board, post_ref, final, argv, released_at):
    post = at_path(post_ref, board / "POST_WAIT.json")
    launch = at_path(post["launch"], board / "POST_LAUNCH.json")
    intent = at_path(post["intent"], board / "POST_INTENT.json")
    need(post["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and post["scope"] == launch["scope"] == intent["scope"] == final["scope"]
         and post["role"] == launch["role"] == intent["role"] == "FORMAL_FISCAL_POST"
         and launch["intent"] == post["intent"] and launch["argv"] == intent["argv"] == argv
         and intent["binding"] == final["adoption_binding"] and intent["review"] == final["independent_review"]
         and intent["native_readback"] == final["native_readback"],
         "FISCAL_FORMAL_POST_SOURCE_OR_EXACT_INTENT_MISMATCH")
    identity = launch["identity"]
    need(type(post.get("exit")) is int and "native_exit" not in post
         and type(post["pid"]) is int and post["pid"] > 0 and launch["pid"] == post["pid"]
         and type(launch["dispatcher_pid"]) is int and launch["dispatcher_pid"] > 0
         and launch["dispatcher_pid"] != post["pid"]
         and isinstance(identity, list) and len(identity) == 2 and type(identity[0]) is int
         and identity[0] == post["pid"] and isinstance(identity[1], str) and len(identity[1]) == 64
         and all(char in "0123456789abcdef" for char in identity[1]),
         "FISCAL_FORMAL_POST_EXIT_SCHEMA_OR_PROCESS_IDENTITY_MISMATCH")
    need(all(post[stream] == pin(board / f"post.{stream}") for stream in ("stdout", "stderr")),
         "FISCAL_FORMAL_POST_EXACT_STDOUT_STDERR_MISMATCH")
    O.timestamps(released_at, intent["at"], launch["at"], post["at"])
    return post, intent["at"]


def formal_post_custody(final, publisher_path, attempt, released_at, accepted_at):
    adoption = publisher_path.parent
    board = Path(final["post_wait"]["path"]).parent
    first, retry = (adoption / f"post-{index:03}" for index in (1, 2))
    need(board in (first, retry), "FISCAL_FORMAL_POST_OUTSIDE_EXACT_ADOPTION_ATTEMPT")
    argv = [str(VENV), "-B", str(publisher_path), attempt, "post",
            final["adoption_binding"]["sha256"], final["independent_review"]["sha256"]]
    post, intent_at = formal_post_attempt(board, final["post_wait"], final, argv, released_at)
    if board == retry:
        failed, _ = formal_post_attempt(first, pin(first / "POST_WAIT.json"), final, argv, released_at)
        need(not zero(failed["exit"]), "FISCAL_FORMAL_POST_RETRY_AFTER_SUCCESS")
        O.timestamps(failed["at"], intent_at)
    else:
        need(not retry.exists(), "FISCAL_FORMAL_POST_FIRST_SUCCESS_HAS_RETRY")
    need(zero(post["exit"]) and post["at"] == final["at"], "FISCAL_FORMAL_POST_NOT_SUCCESSFUL_OR_FINAL_TIME_MISMATCH")
    stdout = (board / "post.stdout").read_bytes()
    need(len(stdout) == post["stdout"]["bytes"] and sha256(stdout).hexdigest() == post["stdout"]["sha256"],
         "FISCAL_FORMAL_POST_STDOUT_MOVED_DURING_READ")
    returned = json.loads(stdout.strip().splitlines()[-1])
    receipt = final["formal_receipt"]
    need(isinstance(returned, dict) and (returned == receipt or returned.get("receipt") == receipt),
         "FISCAL_FORMAL_POST_DID_NOT_RETURN_EXACT_ACCEPTANCE_RECEIPT")
    O.timestamps(intent_at, final["formal_event"]["at"], accepted_at, final["at"])
    return post


def fiscal_final_custody(current, inode, books):
    path = FISCAL_BOARD / "WAIT.json"
    wait_ref = pin(path)
    wait = exact(wait_ref)
    O.parent(wait)
    need(wait["launch"] == current["original_parent"] and wait["pid"] == current["parent_pid"]
         and wait["scope"] == FISCAL_SCOPE, "WAVE32_FINAL_MUST_USE_SELECTED_REAL_PARENT")
    native_ref = pin(FISCAL_BOARD / "NATIVE_TERMINAL_READBACK.json")
    release_ref = pin(FISCAL_BOARD / "SAME_INODE_RELEASE.json")
    native, release = exact(native_ref), exact(release_ref)
    need(native["staging"] == current["stage"] and native["order"] == current["order"]
         and native["parent_actual_wait"] == wait_ref and zero(native["parent_exit_code"])
         and native["scope"] == FISCAL_SCOPE and (native["keys"], native["fixed_samples"]) == (FISCAL_KEYS, FISCAL_SAMPLES)
         and native["release"] == release_ref and O.closure(release, inode)
         and release["native_parent_wait"] == wait_ref and release["production_verification"] == native["production_verification"]
         and set(native["wave_pids_absent_from_same_inode"]) ==
         {current["parent_pid"], *(child["pid"] for child in current["children"].values())},
         "WAVE32_ORIGINAL_NATIVE_TERMINAL_OR_SAME_INODE_RELEASE_CHANGED")
    need(set(current["children"]) == set(native["native"]) == {"compute", "check"}
         and all(child["wait"] and zero(native["native"][role]["exit_code"]) and all(native["native"][role][name] == child[name]
                 for name in ("launch", "identity", "wait", "pid")) for role, child in current["children"].items())
         and all(row["received_buckets"] == 64 for row in current["bucket_metadata"].values())
         and sum(row["keys_in_commit_metadata"] for row in current["bucket_metadata"].values()) == FISCAL_KEYS,
         "WAVE32_REAL_AB_EXITS_AND_ALL_BUCKETS_REQUIRED")
    exact(native["production_verification"])
    final_ref = pin(FISCAL_FINAL)
    final = exact(final_ref)
    formal = at_path(final["formal_receipt"], FISCAL_FINAL.with_name("FORMAL_ACCEPTANCE.json"))
    event = final["formal_event"]
    publisher = sealed(FISCAL_PUBLISHER, FISCAL_PUBLISHER_SHA)
    adoption_terminal = at_path(formal["actual_native_terminal"], FISCAL_FINAL.with_name("NATIVE_TERMINAL_READBACK.json"))
    binding = at_path(final["adoption_binding"], FISCAL_FINAL.with_name("ADOPTION_BINDING.json"))
    review = at_path(final["independent_review"], FISCAL_FINAL.with_name("INDEPENDENT_REVIEW.json"))
    need(final["status"] == "WAVE32_FISCAL140_READBACK" and final["scope"] == FISCAL_SCOPE
         and final["native_readback"] == native_ref and final["native_wait"] == wait_ref and final["same_inode_release"] == release_ref
         and final["formal_books"] == books
         and adoption_terminal["production_verification"] == native["production_verification"] == binding["verification"]
         and adoption_terminal["native"] == native["native"] and adoption_terminal["release"] == release_ref
         and adoption_terminal["original_launch"] == current["original_parent"]
         and binding["terminal"] == review["original_terminals"] == formal["actual_native_terminal"]
         and review["binding"] == final["adoption_binding"]
         and formal["original_journal_review"] == final["independent_review"]
         and formal["status"] == "PASS_FISCAL_202107_202108_OFFICIAL" and formal["scope"] == formal["task"] == FISCAL_SCOPE
         and formal["added"] == [FISCAL_SCOPE] and zero(formal["repeat_added"])
         and (formal["official_months"], formal["official_keys"]) == FISCAL_COUNTS
         and (formal["keys_this_pair"], formal["samples_this_pair"]) == (FISCAL_KEYS, FISCAL_SAMPLES)
         and formal["formal_index"] == books[C.INDEX]
         and event["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"
         and event["task_id"] == FISCAL_SCOPE and event["periods"] == PERIODS and event["added_keys"] == FISCAL_KEYS
         and event["accepted_keys"] == FISCAL_COUNTS[1] and event["prespecified_numeric_cases"] == FISCAL_SAMPLES,
         "WAVE32_ORIGINAL_PUBLISHER_AND_EXACT_FORMAL140_EVIDENCE_REQUIRED")
    formal_post_custody(final, FISCAL_PUBLISHER, FISCAL_BOARD.parent.name, release["closed_at"], formal["at"])
    index = exact(books[C.INDEX])
    previous = current["baseline_books"][C.EVENTS]
    raw = Path(books[C.EVENTS]["path"]).read_bytes()
    need(sha256(raw[:previous["bytes"]]).hexdigest() == previous["sha256"]
         and [json.loads(line) for line in raw[previous["bytes"]:].splitlines()] == [event]
         and index["pairs"][FISCAL_SCOPE]["recovery"] == event["standalone_recovery"],
         "WAVE32_SINGLE_FORMAL_EVENT_APPEND_OR_INDEX_DRIFT")
    compute, check = (native["native"][role] for role in ("compute", "check"))
    O.timestamps(exact(current["original_parent"])["at"], compute["started"], compute["exited"],
                 check["started"], check["exited"], wait["at"], release["closed_at"], final["at"])
    return {"formal": final_ref, "formal_at": final["at"], "same_inode_release": release_ref,
            "released_at": release["closed_at"], "actual_formal_wait": final["post_wait"],
            "native_terminal": native_ref, "actual_parent": wait_ref, "actual_AB": native["native"],
            "publisher": publisher, "event": event}


def assessment(*, live=False):
    frozen = original_manifest()
    manifest = sealed(HERE.parent / "INPUT_MANIFEST.json", "33499b33decf34ed3957fe9aae052270aaceda63889c8dc745cb85e7697bd21b")
    need(exact(manifest) == frozen, "WAVE23_FROZEN_MANIFEST_CHANGED")
    inode = O.same_inode()
    files, refs, formal = R.R.formal_books(inode)
    books = {Path(ref["path"]).name: ref for ref in refs.values()}
    retained = retained_six(inode, frozen)
    selected = fiscal_running(inode, retained["sixth_segment"])
    missing = selected["missing"].copy()
    for name, path in (("actual_parent_exit", FISCAL_BOARD / "WAIT.json"), ("native_terminal", FISCAL_BOARD / "NATIVE_TERMINAL_READBACK.json"),
                       ("same_inode_release", FISCAL_BOARD / "SAME_INODE_RELEASE.json"), ("formal140", FISCAL_FINAL),
                       ("formal_publisher", FISCAL_PUBLISHER)):
        if not path.is_file():
            missing[name] = str(path)
    if (FISCAL_BOARD / "WAIT.json").is_file():
        wait = exact(pin(FISCAL_BOARD / "WAIT.json"))
        O.parent(wait)
        need(wait["launch"] == selected["original_parent"] and wait["pid"] == selected["parent_pid"],
             "WAVE32_WRONG_ACTUAL_PARENT_WAIT")
    owners = sorted(str(path) for root in (R.R.OWNER_ROOT, O.GOAL, O.FACTOR / "本地自动流水线_2026-12-03/other39_cross26")
                    for path in root.glob("*2017*00*096*104*") if path.is_dir())
    occupied = FUTURE_OWNER.exists() or FUTURE_OWNER.is_symlink()
    need(not owners and not occupied, "WAVE23_PRESERVE_EXISTING_096_OWNER")
    publisher = sealed(FISCAL_PUBLISHER, FISCAL_PUBLISHER_SHA) if FISCAL_PUBLISHER.is_file() else None
    report = {k: frozen[k] for k in ("scope", "segment", "exact_segment", "original_queue", "original_release", "native_template")}
    report.update(issued=False, production_started=False, production_lock_opened=False, formal_write=False,
                  formal_credit=0, actual_cross26_previous=retained, selected_wave32=selected,
                  production_inode_metadata=inode, current_bookkeeping=refs, formal_axis=formal["fiscal_axis_at_observation"],
                  expected_formal_count=list(FISCAL_COUNTS), expected_publisher=publisher,
                  input_manifest=manifest)
    if missing:
        need(books == selected["baseline_books"], "WAVE32_WAITING_BUT_THREE_BOOKS_DRIFTED_FROM_REAL_BASELINE")
        return report | {"status": PENDING, "wave32_priority_predecessors": {"status": PENDING, "missing_actual_receipts": missing}}, 75

    axis = report["formal_axis"]
    need((axis["accepted_months"], axis["accepted_keys"]) == FISCAL_COUNTS, "LIVE_FISCAL140_REQUIRED")
    fiscal = fiscal_final_custody(selected, inode, books)
    pids = G.G.G.P.observe(inode) if live else []
    cap = frozen["original_caps"]
    capacity = {"free_bytes": shutil.disk_usage(FUTURE_OWNER.parent).free,
                "minimum_bytes": cap["disk_floor"] + cap["output_bytes"]}
    status = READY if live and not pids else "WAIT_OTHER_PRODUCTION_INODE_OPENERS" if pids else "WAIT_CONTROLLER_LIVE_PREVIEW"
    if ACTIVE_JOURNAL.exists():
        status = "WAIT_SHARED_FORMAL_JOURNAL_ACTIVE"
    if capacity["free_bytes"] < capacity["minimum_bytes"]:
        status = "WAIT_ORIGINAL_DISK_FLOOR"
    predecessor = {"status": FISCAL_READY if status == READY else status, "observed_open_pids": pids,
                   "refs": {"same_inode_release": fiscal["same_inode_release"], "fiscal140": fiscal},
                   **{k: fiscal[k] for k in ("released_at", "formal_at", "actual_formal_wait")},
                   "original_AB": fiscal["actual_AB"]}
    need(refs == {key: pin(path) for key, path in files.items()} and O.same_inode() == inode,
         "CROSS_WAVE23_BOOKKEEPING_OR_INODE_MOVED_DURING_READ")
    return report | {"status": status, "capacity": capacity, "historical_owners": {"suspect": owners, "future_owner_exists": occupied},
                     "wave32_priority_predecessors": predecessor}, 0 if status == READY else 75


if __name__ == "__main__":
    from argparse import ArgumentParser
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("--manifest", action="store_true")
    cli.add_argument("--controller-live", action="store_true")
    args = cli.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "WAVE23_ISOLATED_READONLY_REQUIRED")
    sys.addaudithook(fence)
    try:
        result, code = (original_manifest(), 0) if args.manifest else assessment(live=args.controller_live)
    except (OSError, ValueError, KeyError, TypeError, AssertionError, IndexError, AttributeError) as issue:
        result, code = {"status": "REFUSED_READONLY_PRESERVE", "reason": str(issue), "formal_credit": 0}, 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(code)
