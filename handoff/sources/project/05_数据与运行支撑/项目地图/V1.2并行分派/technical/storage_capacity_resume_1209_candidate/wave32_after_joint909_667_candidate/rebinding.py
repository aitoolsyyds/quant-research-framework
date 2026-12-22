"""Keep the real Day909/Month667 baseline and admit only the exact next fiscal append."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[2]
WAVE = LANES / "fiscal/wave32_202107_202108_readonly_candidate"
NATIVE = WAVE / "managed_candidate/attempt-001"
BOARD, RUN = NATIVE / "controller_launch", NATIVE / "run-001"
ADOPTION = WAVE / "adoption_candidate"
FINAL = ADOPTION / "FINAL_READBACK.json"
SCOPE = "fiscal162.202107.202108"
PERIODS = ["202107", "202108"]
AXIS, DAILY, MONTHLY = "FISCAL162_formal_axis_current", "OTHER39_daily6_formal_axis_current", "MONTH61_formal_axis_current"
INDEX, EVENTS, PROGRESS = "自动财报162阶段验收索引_v1.json", "验收记录.jsonl", "阶段进度百分比_当前.json"
BASELINE = HERE / "ACTUAL_WAVE32_ORIGINAL_CHAIN.json"
BASELINE_SHA = "b4de89f625f8953c7200a547f5489bee00ef8cd7315a8d0d535c922fc57cf855"
SYNC = LANES.parent / "同步记录/2026-12-09_V1.2_日909月667联合正式三账与索引读回.json"
SYNC_SHA = "5ce682c327791036c37d72c23d29848d129eaf18e6ea92028f404bd5e21fc937"
COUNTS = (980262, 5832)
AFTER = (140, 54624132)


def need(condition, label):
    if not condition:
        raise ValueError(label)


def ref(path, raw=None):
    need(path.is_absolute() and path.resolve(strict=True) == path, "EXACT_CANONICAL_METADATA_PATH:" + path.name)
    data = path.read_bytes() if raw is None else raw
    return {"path": str(path), "sha256": sha256(data).hexdigest(), "bytes": len(data)}


def exact(expected, path=None):
    p = Path(expected["path"]) if path is None else path
    raw = p.read_bytes()
    need(ref(p, raw) == expected, "ORIGINAL_METADATA_REFERENCE_DRIFT:" + p.name)
    return json.loads(raw)


def zero(value):
    return type(value) is int and value == 0


def clocks(*values):
    stamps = [datetime.fromisoformat(value) for value in values]
    need(all(stamp.utcoffset() is not None for stamp in stamps) and stamps == sorted(stamps), "ORIGINAL_FISCAL_CLOCK_ORDER_DRIFT")


def accepted_joint():
    chain_ref, sync_ref = map(ref, (BASELINE, SYNC))
    need(chain_ref["sha256"] == BASELINE_SHA and sync_ref["sha256"] == SYNC_SHA, "ACTUAL_JOINT_BASELINE_EVIDENCE_DRIFT")
    chain, sync = exact(chain_ref), exact(sync_ref)
    joint = chain["joint"]
    absolute = exact(joint["formal"])
    closed = exact(joint["actual_same_inode_release"])
    need(chain["status"] == "ACTUAL_SELECTED_FISCAL138_CROSS080_JOINT909_667_VERIFIED"
         and joint["formal"] == sync["formal_readback"] and joint["formal_books"] == sync["three_books"] == absolute["formal_books"]
         and sync["accepted_axes"] == {"day": [909, 54272544], "month": [667, 19200299], "fiscal": [138, 53643870]}
         and absolute["fiscal_final"] == chain["fiscal138"]["formal"] and absolute["cross_predecessor"]["terminal"] == chain["cross080"]["terminal"]
         and absolute["same_inode_release"] == joint["actual_same_inode_release"]
         and all(closed[key] == value for key, value in chain["same_inode"].items())
         and closed["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and closed["acquired"] is closed["closed"] is True,
         "EXACT_FISCAL138_CROSS080_DAY909_MONTH667_READBACK_REQUIRED")
    raw = {}
    for name, want in joint["formal_books"].items():
        raw[name] = (HERE / "joint_909_667_baseline" / name).read_bytes()
        need((sha256(raw[name]).hexdigest(), len(raw[name])) == (want["sha256"], want["bytes"]),
             "PRIVATE_JOINT_BASELINE_DRIFT:" + name)
    return chain, raw, chain_ref, sync_ref


def check_books(before, live, event, index_path):
    expected = (json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n").encode()
    need(event["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1" and event["task_id"] == SCOPE
         and event["periods"] == PERIODS and (event["added_keys"], event["prespecified_numeric_cases"]) == COUNTS
         and event["accepted_keys"] == AFTER[1] and live[EVENTS] == before[EVENTS] + expected,
         "ONLY_EXACT_WAVE32_FISCAL_EVENT_APPEND_ALLOWED")
    old, new = json.loads(before[INDEX]), json.loads(live[INDEX])
    old_pairs, new_pairs = old.pop("pairs"), new.pop("pairs")
    old.pop("updated_at")
    need(new.pop("updated_at") == event["at"] and old == new and SCOPE not in old_pairs
         and set(new_pairs) == set(old_pairs) | {SCOPE} and all(new_pairs[key] == val for key, val in old_pairs.items())
         and new_pairs[SCOPE]["recovery"] == event["standalone_recovery"]
         and (new_pairs[SCOPE]["structure_keys"], new_pairs[SCOPE]["prespecified_numeric_cases"]) == COUNTS,
         "ONLY_EXACT_WAVE32_FISCAL_INDEX_ENTRY_ALLOWED")
    old, new = json.loads(before[PROGRESS]), json.loads(live[PROGRESS])
    old_axis, new_axis = old.pop(AXIS), new.pop(AXIS)
    old.pop("at")
    need(new.pop("at") == event["at"] and old == new, "UNRELATED_909_667_OR_OTHER_PROGRESS_AXIS_DRIFT")
    changed = {"accepted_keys", "accepted_periods", "percent", "scope", "latest_receipt"}
    history = old_axis["accepted_periods"]
    need(set(old_axis) == set(new_axis) and all(new_axis[k] == v for k, v in old_axis.items() if k not in changed)
         and (len(history), old_axis["accepted_keys"]) == (138, 53643870)
         and new_axis["accepted_periods"] == history + PERIODS and len(set(new_axis["accepted_periods"])) == 140
         and new_axis["accepted_keys"] == AFTER[1] and new_axis["latest_receipt"] == str(index_path)
         and new_axis["scope"] == old_axis["scope"].replace("138 complete months", "140 complete months")
         and abs(new_axis["percent"] - 100 * AFTER[1] / old_axis["planned_keys"]) < 1e-10,
         "ONLY_EXACT_WAVE32_FISCAL_PROGRESS_APPEND_ALLOWED")


def native_wait(entry):
    path = BOARD / "WAIT.json"
    if path.is_file():
        body = exact(ref(path))
        need(body["source"] == "ACTUAL_PARENT_WAIT" and body["scope"] == SCOPE and zero(body["native_exit"]),
             "WAVE32_ACTUAL_NATIVE_PARENT_FAILED_PRESERVE")
    if not FINAL.is_file():
        raise entry.C.Pending("WAIT_ACTUAL_D111_53_WAVE32_A_B_PARENT_RELEASE_AND_FORMAL_140")
    required = (path, BOARD / "NATIVE_TERMINAL_READBACK.json", BOARD / "SAME_INODE_RELEASE.json")
    if not all(p.is_file() for p in required):
        raise entry.C.Pending("WAIT_ACTUAL_ORIGINAL_WAVE32_NATIVE_AND_RELEASE_RECEIPTS")
    return ref(FINAL)


def observed_native(entry, chain):
    launch_path = BOARD / "LAUNCH.json"
    if not launch_path.is_file():
        return None
    launch_ref = ref(launch_path)
    launch = exact(launch_ref)
    stage = exact(launch["staged"], NATIVE / "STAGING.json")
    order = exact(launch["order"], NATIVE / "CONTROLLER_ORDER.json")
    joint = chain["joint"]
    inode = chain["same_inode"]
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == stage["scope"] == order["scope"] == SCOPE
         and launch["argv"] == [str(entry.PY), "-I", "-B", "-u", str(NATIVE.parent / "managed.py"), "run",
                                 launch["staged"]["sha256"], launch["order"]["sha256"]]
         and order["schema"] == "WAVE32_FISCAL_CONTROLLER_ORDER_V1" and order["staging"] == launch["staged"]
         and order["issuer_chat"] == entry.C.ISSUER and order["formal_files"] == joint["formal_books"]
         and order["shared_lock"] == stage["shared_lock"] == inode
         and stage["predecessors"]["day06_month31_formal"] == joint["formal"]
         and stage["predecessors"]["latest_release"] == joint["actual_same_inode_release"],
         "EXACT_PENDING_WAVE32_ACTUAL_PARENT_AND_BASELINE_REQUIRED")
    child_path = RUN / "compute.identity.json"
    child = None
    if child_path.is_file():
        child = exact(ref(child_path))
        need(child["ppid"] == launch["pid"] and child["staged_sha256"] == launch["staged"]["sha256"]
             and (child["inherited_lock_device"], child["inherited_lock_inode"]) == (inode["device"], inode["inode"]),
             "EXACT_PENDING_WAVE32_ACTUAL_A_SAME_INODE_REQUIRED")
    return {"parent": launch_ref, "parent_pid": launch["pid"], "compute_pid": child["pid"] if child else None,
            "same_inode_metadata": inode, "staging": launch["staged"], "order": launch["order"]}


def actual_140(entry, chain, before):
    final_ref = native_wait(entry)
    final = exact(final_ref)
    formal = exact(final["formal_receipt"], ADOPTION / "FORMAL_ACCEPTANCE.json")
    native = exact(final["native_readback"], BOARD / "NATIVE_TERMINAL_READBACK.json")
    wait = exact(final["native_wait"], BOARD / "WAIT.json")
    launch = exact(wait["launch"], BOARD / "LAUNCH.json")
    stage = exact(native["staging"], NATIVE / "STAGING.json")
    order = exact(native["order"], NATIVE / "CONTROLLER_ORDER.json")
    release = exact(final["same_inode_release"], BOARD / "SAME_INODE_RELEASE.json")
    joint = chain["joint"]
    lock = chain["same_inode"]
    actual = entry.LOCK.lstat()
    need(final["status"] == "WAVE32_FISCAL140_READBACK" and formal["status"] == "PASS_FISCAL_202107_202108_OFFICIAL"
         and final["scope"] == native["scope"] == wait["scope"] == stage["scope"] == order["scope"] == formal["task"] == SCOPE
         and (formal["official_months"], formal["official_keys"]) == AFTER
         and (native["keys"], native["fixed_samples"]) == (formal["keys_this_pair"], formal["samples_this_pair"]) == COUNTS
         and formal["added"] == [SCOPE] and zero(formal["repeat_added"])
         and wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"]) and zero(native["parent_exit_code"])
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"]
         and launch["argv"] == [str(entry.PY), "-I", "-B", "-u", str(NATIVE.parent / "managed.py"), "run",
                                 native["staging"]["sha256"], native["order"]["sha256"]]
         and stage["predecessors"]["day06_month31_formal"] == joint["formal"]
         and stage["predecessors"]["latest_release"] == joint["actual_same_inode_release"]
         and stage["predecessors"]["current_bookkeeping"]["books"] == joint["formal_books"]
         and stage["shared_lock"] == native["published_under_same_inode"] == lock
         and (actual.st_dev, actual.st_ino) == (lock["device"], lock["inode"])
         and all(release[k] == val for k, val in lock.items())
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["acquired"] is release["closed"] is True
         and native["release"] == final["same_inode_release"] and native["parent_actual_wait"] == final["native_wait"]
         and release["native_parent_wait"] == final["native_wait"]
         and release["production_verification"] == native["production_verification"],
         "EXACT_WAVE32_ORIGINAL_NATIVE_FORMAL_AND_SAME_INODE_REQUIRED")
    proof = exact(native["production_verification"], NATIVE / "VERIFICATION.json")
    need((proof["keys"], proof["prespecified_samples"], proof["prespecified_differences"]) == (*COUNTS, 0),
         "EXACT_WAVE32_ORIGINAL_FIXED_B_VERIFICATION_REQUIRED")
    for lane in ("compute", "check"):
        phase = native["native"][lane]
        child = exact(phase["launch"], RUN / f"{lane}.launch.json")
        ended = exact(phase["wait"], RUN / f"{lane}.exit.json")
        identity = exact(phase["identity"], RUN / f"{lane}.identity.json")
        argv = child["argv"]
        need(argv[:7] == [str(entry.PY), "-I", "-B", "-u", str(NATIVE.parent / "managed.py"), "child", lane]
             and len(argv) == 9 and argv[7].isdigit() and int(argv[7]) >= 3 and argv[-1] == native["staging"]["sha256"]
             and ended["source"] == "OWN_SUBPROCESS_WAIT" and zero(ended["exit_code"]) and argv == ended["argv"]
             and ended["launched"] == phase["launch"] and child["pid"] == ended["pid"] == identity["pid"]
             and identity["ppid"] == wait["pid"]
             and (identity["inherited_lock_device"], identity["inherited_lock_inode"]) == (lock["device"], lock["inode"]),
             "EXACT_WAVE32_ISOLATED_A_B_SAME_INODE_REQUIRED:" + lane)
    post_path = Path(final["post_wait"]["path"])
    need(post_path.parent.parent == ADOPTION and post_path.parent.name in ("post-001", "post-002")
         and post_path.name == "POST_WAIT.json", "EXACT_WAVE32_POST_OWNER_REQUIRED")
    post = exact(final["post_wait"], post_path)
    post_launch = exact(post["launch"], post_path.with_name("POST_LAUNCH.json"))
    intent = exact(post["intent"], post_path.with_name("POST_INTENT.json"))
    reviewed = exact(final["independent_review"], ADOPTION / "INDEPENDENT_REVIEW.json")
    driver = ADOPTION / "adopt.py"
    need(post["source"] == "ACTUAL_PARENT_WAIT" and post_launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and zero(post["exit"]) and post["role"] == post_launch["role"] == "FORMAL_FISCAL_POST"
         and post["scope"] == post_launch["scope"] == SCOPE and post["pid"] == post_launch["pid"]
         and post["intent"] == post_launch["intent"] and post_launch["argv"] == intent["argv"]
         and list(post_launch["argv"])[-4:] == [NATIVE.name, "post", final["adoption_binding"]["sha256"],
                                                final["independent_review"]["sha256"]]
         and str(driver) in post_launch["argv"][:-4] and reviewed["driver"] == ref(driver)
         and intent["review"] == final["independent_review"] and intent["binding"] == final["adoption_binding"]
         and intent["native_readback"] == final["native_readback"]
         and post["at"] == final["at"] and formal["actual_native_terminal"] == reviewed["original_terminals"],
         "EXACT_WAVE32_REAL_POST_WAIT_AND_PINNED_ADOPTER_REQUIRED")
    stdout, stderr = (post_path.with_name(name) for name in ("post.stdout", "post.stderr"))
    returned = stdout.read_bytes()
    need(ref(stdout, returned) == post["stdout"] and ref(stderr) == post["stderr"],
         "EXACT_WAVE32_FORMAL_PARENT_STREAMS_REQUIRED")
    body = json.loads(returned.strip().splitlines()[-1])
    need(body == final["formal_receipt"] or body.get("receipt") == final["formal_receipt"],
         "EXACT_WAVE32_FORMAL_PARENT_RETURNED_RECEIPT_REQUIRED")
    event = final["formal_event"]
    clocks(joint["formal_at"], launch["at"], wait["at"], release["acquired_at"], release["closed_at"],
           post_launch["at"], event["at"], formal["at"], post["at"])
    live, book_refs = {}, {}
    for name, prior_book in joint["formal_books"].items():
        path = Path(prior_book["path"])
        live[name] = path.read_bytes()
        book_refs[name] = ref(path, live[name])
    need(book_refs == final["formal_books"] and formal["formal_index"] == book_refs[INDEX], "ACTUAL_FORMAL140_THREE_BOOKS_DIVERGE")
    check_books(before, live, event, Path(book_refs[INDEX]["path"]))
    need(all(ref(Path(book["path"])) == book for book in book_refs.values()) and ref(FINAL) == final_ref,
         "ACTUAL_FORMAL140_BOOKS_OR_FINAL_MOVED_DURING_READ")
    return {"formal": final_ref, "books": book_refs, "native_terminal": final["native_readback"],
            "same_inode_release": final["same_inode_release"], "parent_wait": final["native_wait"],
            "post_wait": final["post_wait"], "formal_at": final["at"], "released_at": release["closed_at"], "inode": lock}
