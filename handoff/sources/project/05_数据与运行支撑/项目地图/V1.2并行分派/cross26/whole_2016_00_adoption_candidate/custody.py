"""Validate frozen Cross26 2016/00 production evidence. Import and CLI never collect."""
from datetime import datetime
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
CROSS = HERE.parent
LANES = CROSS.parent
PROJECT = HERE.parents[4]
FACTOR = PROJECT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
PIPE = FACTOR / "本地自动流水线_2026-12-03"
V6 = GOAL / "cross26_block_continuation_candidate_v6"
NATIVE = PROJECT / ".venv-qlib/bin/python"
LOCK = LANES / "v12-heavy.lock"
SCOPE, KEYS, SAMPLES = "cross26.00.2016", 255840, 312
COORDINATOR = "REF_REDACTED"
OFFSETS = list(range(0, 252, 8))
STATES = {"HELD": KEYS}
CLOCK = dict.fromkeys(("actual_published_at", "actual_available_at", "actual_received_at"))
PRECHECK = CROSS / "remaining_2016_00_four_segments_candidate/READ_ONLY_PREFLIGHT.json"
PRECHECK_SHA = "7017bcbe3f4058e794b9ea62848b1cbcf70212ddb03a0bcefceba7f6e00e923a"
QUEUE = CROSS / "wave2/cross26.00.2016/QUEUE.json"
QUEUE_SHA = "80149f04156bab3b3c34ef3645d3e9d1b2691c8c00c2c1184d4a174ffaadea5d"
OWNED_OUTPUTS = FACTOR / "V1.2全量验收"
PLANNED = ("192_200", "208_216", "224_232", "240_248")
PRICE_FORMAL = LANES / "technical/recursive77_existing_endpoint_audit/formal_after_fresh/FINAL_READBACK.json"
PRICE_FRESH = LANES / "technical/recursive77_fresh_eleven_candidate/fresh-001/controller_launch/SAME_INODE_RELEASE.json"
PRICE_RETRY = LANES / "technical/recursive77_fresh_retry_candidate/fresh-002/controller_launch/SAME_INODE_RELEASE.json"
PRICE_TASKS = ["price77.20201231.verified-existing-six", "price77.20201231.resumed-05-06-and-first-28-31"]
BLOG = ("scope", "request", "gold", "shared_manifest", "original_input_closure", "source_pins",
        "producer", "checker", "rss_bytes", "threads", "output_bytes")


def need(check, label):
    if not check:
        raise ValueError(label)


def raw(path):
    need(path.is_absolute() and path.resolve() == path and path.is_file(), f"CANONICAL_REAL_OBJECT:{path}")
    return path.read_bytes()


def pin(path, expected_sha=None):
    value = raw(path)
    check = sha256(value).hexdigest()
    need(expected_sha is None or check == expected_sha, f"EXACT_VERSION_REQUIRED:{path}")
    return {"path": str(path), "sha256": check, "bytes": len(value)}


def read(ref, expected_path=None):
    path = Path(ref["path"])
    need(expected_path is None or path == expected_path, f"WRONG_EVIDENCE_PATH:{path}")
    value = raw(path)
    need(len(value) == ref["bytes"] and sha256(value).hexdigest() == ref["sha256"], f"PIN_DRIFT:{path}")
    return json.loads(value)


def clock(value):
    date = datetime.fromisoformat(value)
    need(date.utcoffset() is not None, "REAL_TIMEZONE_REQUIRED")
    return date


def ordered(*values):
    dates = [clock(date) for date in values]
    need(dates == sorted(dates), "EVIDENCE_TIME_ORDER_MISMATCH")


def load(path, hash_value, name):
    pin(path, hash_value)
    spec = spec_from_file_location(name, path)
    mod = module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def original():
    return load(GOAL / "cross26_2011_segmented_controller_candidate_v1/controller.py",
                "9b3987d9f537a521aa9f4eec9903103a9bf0f3773080482ba8e85db161de1180",
                "_cross2016_original_readonly_receipt_functions")


def archive():
    pre = read(pin(PRECHECK, PRECHECK_SHA), PRECHECK)
    queue_ref = pin(QUEUE, QUEUE_SHA)
    queue = read(queue_ref, QUEUE)
    plans = [read(job["plan"]) for job in queue["jobs"]]
    adoption = read(queue["input_source_binding"])
    first = plans[0]
    capsule = read(adoption["capsule"])
    gold = read(queue["gold"])
    need(pre["queue"] == queue_ref and pre["scope"] == queue["scope"] == SCOPE
         and pre["effects"]["formal_credit"] == queue["formal_credit"] == 0
         and len(queue["jobs"]) == 16 and queue["full_offsets"] == OFFSETS
         and queue["full_output_endpoints"] == 252 and queue["keys"] == KEYS
         and queue["sample_count"] == gold["sample_count"] == len(gold["values"]) == SAMPLES
         and gold["finite_arithmetic_cases"] == 0 and queue["validated_prefix_groups"] == []
         and queue["original_failed_prefix_reused"] is False
         and queue["input_provenance_kind"] == adoption["input_provenance_kind"] == "ROOT_ADOPTED_ORIGINAL_NATIVE_INPUT"
         and queue["request"] == adoption["request"] == first["request"] == gold["request"] == capsule["request"]
         and queue["gold"] == adoption["gold"] == first["gold"] and capsule["origin"] == "REAL"
         and not read(queue["request"])["efficacy_authorized"]
         and first["shared_manifest"] == adoption["capsule"] and first["scope"] == gold["scope"]
         and (first["scope"]["year"], first["scope"]["bucket"]) == ("2016", 0)
         and len(first["source_pins"]) == 204
         and {field: capsule.get(field) for field in CLOCK} == pre["source_permission"]["market_source_clock"] == CLOCK
         and all(row["state"] == "HELD" and row["raw"] is row["exact"] is None for row in gold["values"])
         and all(all(p[name] == first[name] for name in BLOG) for p in plans), "2016_FROZEN_INPUT_SCOPE_OR_CLOCK_MISMATCH")
    return pre, queue_ref, queue, plans


def true_native(launch, wait):
    need(wait["source"] == "OWN_SUBPROCESS_WAIT" and type(wait["native_exit"]) is int
         and wait["native_exit"] == 0 and type(launch["pid"]) is int and launch["pid"] > 1
         and launch["pid"] == wait["pid"] == launch["identity"][0] and launch["identity"] == wait["identity"]
         and wait["reason"] is None and launch["rss_cap"] == 1 << 30
         and wait["peak_sampled_rss"] <= launch["rss_cap"], "ACTUAL_NATIVE_IDENTITY_ZERO_AND_RSS_REQUIRED")


def check_segments(queue, plans, rows):
    need(len(rows) in (12, 16), "REQUIRE_12_KNOWN_OR_ALL_16_ACTUAL_GROUPS")
    orig = original()
    completions, groups, files = [], [], []
    all_offsets, seen_owners, seen_paths, seen_hashes = [], set(), set(), set()
    keys = samples = 0
    for index, (job, plan, row) in enumerate(zip(queue["jobs"][:len(rows)], plans[:len(rows)], rows, strict=True)):
        completion = row["completion"]
        home = Path(completion["path"]).parent
        need(home.is_relative_to(PROJECT) and home not in seen_owners
             and row["segment"] == job["id"]
             and (index < 12 or (home.parent == OWNED_OUTPUTS and home != Path(job["directory"]))),
             "EXACT_SEPARATE_ORIGINAL_SEGMENT_OWNER")
        done = read(completion, home / "COMPLETED.json")
        need(done["status"] == "SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE",
             "ORIGINAL_COMPLETED_GROUP_REQUIRED")
        group = done["validated_group"]
        proof = orig.validated_job(queue, job, group)
        a_launch, a_wait = read(proof["launch"]), read(proof["exit"])
        b_launch, b_wait = read(group["check_launch"]), read(group["check_exit"])
        true_native(a_launch, a_wait)
        true_native(b_launch, b_wait)
        seg_plan = read(read(proof["segment_execution_binding"])["segment_plan"])
        check = read(proof["partial_check"], home / "validation_output/PARTIAL_CHECK.json")
        need(proof["kind"] == "NEW_NATIVE_SEGMENT" and proof["full_year_pass"] is False and proof["formal_credit"] == 0
             and b_wait["pid"] != a_wait["pid"] and b_wait["identity"] != a_wait["identity"]
             and all(seg_plan[key] == plan[key] for key in BLOG + ("offsets", "selected_endpoint_dates",
                                                                "prespecified_sample_keys", "expected_keys"))
             and Path(seg_plan["execution_invocation"]["target"]) == home / "output"
             and check["status"] == "PARTIAL_ORIGINAL_ASSERTIONS_PASSED_NOT_FULL_SCOPE"
             and check["complete"] is check["effects"] is False and check["differences"] == 0
             and check["scope"] == plan["scope"] and check["selected_days"] == plan["selected_endpoint_dates"]
             and check["full_keys"] == proof["keys"] == job["expected_keys"]
             and check["independent_samples"] == job["sample_count"]
             and check["states"] == proof["states"] == {"HELD": job["expected_keys"]},
             "ORIGINAL_SECTION_PARTIAL_COMPARISON_OR_OUTPUT_OWNER_MISMATCH")
        expected = [name for i in job["offsets"] for name in (f"part{i:03}.jsonl.gz", f"ranks{i:03}.json.gz")]
        need([Path(ref["path"]).name for ref in proof["pairs"]] == expected, "ORIGINAL_FACTOR_RANK_PAIR_ORDER_REQUIRED")
        for ref in proof["pairs"]:
            path = Path(ref["path"])
            need(path.parent == home / "output" and path not in seen_paths and ref["sha256"] not in seen_hashes
                 and pin(path) == ref, "RETAINED_PAIR_BYTES_OR_PROVENANCE_CHANGED")
            seen_paths.add(path)
            seen_hashes.add(ref["sha256"])
        seen_owners.add(home)
        all_offsets.extend(proof["offsets"])
        keys += proof["keys"]
        samples += check["independent_samples"]
        completions.append(completion)
        groups.append(group)
        files.extend(proof["pairs"])
    need(len(seen_owners) == len(rows) and len(seen_paths) == 4 * len(rows),
         "FOUR_DISJOINT_ORIGINAL_FILES_PER_SEGMENT")
    return completions, groups, files, all_offsets, keys, samples


def build(tail_ref):
    pre, queue_ref, queue, plans = archive()
    tail = read(tail_ref, HERE / "TAIL_COMPLETIONS.json")
    need(tail["scope"] == SCOPE and tail["queue"] == queue_ref
         and tuple(row["segment"] for row in tail["segments"]) == PLANNED, "REQUIRE_EXACT_FOUR_REAL_TAIL_GROUPS")
    rows = pre["retained_physical"]["jobs"] + tail["segments"]
    completions, groups, files, all_offsets, keys, samples = check_segments(queue, plans, rows)
    size = sum(ref["bytes"] for ref in files)
    need(all_offsets == OFFSETS and (keys, samples) == (KEYS, SAMPLES) and size < 256 << 20,
         "FULL_ORIGINAL_16_GROUPS_UNION_REQUIRED")
    return {"plan": {**{name: plans[0][name] for name in BLOG}, "validated_groups": groups, "expected_keys": keys,
                     "expected_sample_count": samples, "full_offsets": all_offsets,
                     "single_native_compute_success_claimed": False}, "pair_files": files, "bytes": size,
            "queue": queue_ref, "precheck": pin(PRECHECK, PRECHECK_SHA), "segment_completions": completions,
            "tail_completions": tail_ref, "lock": pre["previous_actual_wave16"]["identity"]}


def launch_argv(plan_directory):
    attempt = plan_directory.parent
    need(attempt.parent == HERE and attempt.name in ("collect-001", "collect-002")
         and plan_directory.name == "plan", "EXACT_COLLECTION_PLAN_DIRECTORY_REQUIRED")
    # Preserve collect-001's original argv. The original bounded reader accepts
    # data members under FACTOR, so the retry publishes its own output there.
    target = (plan_directory / "full_collection" if attempt.name == "collect-001"
              else OWNED_OUTPUTS / "cross26_2016_00_full_collection_run_002")
    need(target.resolve() == target, "NONCANONICAL_COMPOSITE_OUTPUT")
    return [str(NATIVE), "-B", "-u", str(V6 / "execution.py"), "collect",
            str(plan_directory / "COLLECT_PLAN_REF.json"), str(target)]


def price_release(ref, proof):
    expected = PRICE_FRESH
    if Path(ref["path"]) == PRICE_RETRY:
        failed = read(proof["failed_fresh"], PRICE_FRESH.with_name("WAIT.json"))
        need(proof["recovery"] == "PRICE77_FRESH002_ORIGINAL_RETAINED_WINDOW"
             and failed["source"] == "ACTUAL_PARENT_WAIT" and type(failed["native_exit"]) is int and failed["native_exit"] == 2,
             "PRICE77_RETRY_REQUIRES_PRESERVED_ORIGINAL_FAILURE")
        expected = PRICE_RETRY
    need(ref == proof["fresh_release"], "PRICE77_RELEASE_AND_FORMAL_INTENT_DIFFER")
    release = read(ref, expected)
    if expected == PRICE_RETRY:
        wait = read(proof["retry_parent_wait"], PRICE_RETRY.with_name("WAIT.json"))
        need(wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int and wait["native_exit"] == 0
             and release["native_parent_wait"] == proof["retry_parent_wait"], "PRICE77_RETRY_ACTUAL_PARENT_WAIT_REQUIRED")
    return release


def price_formal(order, identity):
    posted = read(order["price77_formal"], PRICE_FORMAL)
    intent = read(pin(PRICE_FORMAL.with_name("INTENT.json")))
    proof = intent["proof"]
    fresh = price_release(order["last_price77_release"], proof)
    need(posted["status"] == "PRICE77_55_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK"
         and posted["formal_written"] is True and posted["transactions"] == PRICE_TASKS
         and (posted["accepted_buckets"], posted["accepted_keys"]) == (55, 243960)
         and posted["books"] == intent["after"]
         and proof["wave33"] == order["wave33_formal"] and proof["lock"] == identity
         and proof["old_release"] == order["price77_05_06"]
         and proof["fresh_release"] == order["last_price77_release"]
         and [item["bucket"] for item in fresh["accepted"]] == [28, 31]
         and {row["bucket"]: row["keys"] for row in proof["reviews"]} == {5: 3745, 6: 3638, 28: 3638, 31: 4601}
         and len(proof["reviews"]) == 4, "REAL_PRICE77_UNIFIED_FORMAL_READBACK_REQUIRED")
    ordered(fresh["closed_at"], posted["at"], order["at"])
    return posted


def review_native(run_ref):
    run = read(run_ref, HERE / "COLLECT_RUN.json")
    need(run["scope"] == SCOPE and run["attempt"] in ("collect-001", "collect-002"), "EXACT_FRESH_COLLECTION_ATTEMPT")
    require = build(run["tail_completions"])
    attempt = HERE / run["attempt"]
    order_ref = run["order"]
    order = read(order_ref, HERE / f"ROOT_COLLECT_ORDER_{attempt.name}.json")
    controller = pin(HERE / "managed_collect.py")
    expected_parent_argv = [str(NATIVE), "-B", controller["path"], "collect-child", attempt.name, order_ref["sha256"]]
    need(order["status"] == "COORDINATOR_APPROVED_CROSS26_2016_00_ORIGINAL_FULL_COLLECT"
         and order["issuer_chat"] == COORDINATOR and order["scope"] == SCOPE and order["attempt"] == attempt.name
         and order["tail_completions"] == run["tail_completions"] and order["controller"] == controller,
         "FULL_COLLECT_REVIEW_EXACT_NEW_COORDINATOR_ORDER_REQUIRED")
    price_formal(order, require["lock"])
    plan_dir = attempt / "plan"
    plan = read(run["collect_plan"], plan_dir / "COLLECT_PLAN.json")
    argv = launch_argv(plan_dir)
    owner = Path(argv[-1])
    need(plan == require["plan"]
         and read(run["plan_ref_file"], plan_dir / "COLLECT_PLAN_REF.json") == run["collect_plan"],
         "COLLECT_PLAN_MUST_REBUILD_FROM_16_COMPLETIONS")
    launch = read(run["native_launch"], attempt / "native" / (SCOPE + ".composite.fullcheck") / "check.launch.json")
    wait = read(run["native_wait"], attempt / "native" / (SCOPE + ".composite.fullcheck") / "check.exit.json")
    true_native(launch, wait)
    collection = read(run["collection"], owner / "COMPOSITE_COLLECTION.json")
    full = read(run["full_check"], owner / "FULL_CHECK.json")
    ready = collection["composite"]
    need(launch["argv"] == argv and ready["metadata_merge_pid"] == collection["metadata_merge_pid"] == wait["pid"]
         and collection["status"] == "FULL_COMPOSITE_ORIGINAL_STRUCTURE_AND_FIXED_SAMPLES_PENDING_ROOT_ADOPTION"
         and collection["full_check"] == run["full_check"]
         and collection["formal_posted"] is collection["effects"] is ready["effects"] is full["effects"] is False
         and full["status"] == "passed" and full["complete"] is True and full["differences"] == 0
         and (full["full_keys"], full["independent_samples"], full["states"]) == (KEYS, SAMPLES, STATES)
         and full["scope"] == ready["output_scope"] == plan["scope"]
         and ready["status"] == "COMPOSITE_METADATA_NOT_SINGLE_NATIVE_COMPUTE"
         and (ready["keys"], ready["sources"], ready["states"], ready["origin"]) == (KEYS, 26, STATES, "REAL")
         and ready["request"] == plan["request"] and ready["shared_manifest"] == plan["shared_manifest"]
         and ready["actual_native_provenance"] == plan["validated_groups"], "REAL_UNPROJECTED_ORIGINAL_FULL_CHECK_REQUIRED")
    mapping = collection["source_member_mapping"]
    need([r["original"] for r in mapping] == require["pair_files"]
         and [r["merged"] for r in mapping] == ready["files"] and len(mapping) == 64
         and collection["annual_output_budget"] == {"compressed_bytes": require["bytes"],
                 "scope_output_cap_bytes": 256 << 20, "comparison": "strict_less_than",
                 "source": "ORIGINAL_FULL_SCOPE_REQUEST_CAP"}, "EXACT_FULL_NATIVE_PAIR_LINKS_OR_SCOPE_BUDGET")
    for pair in mapping:
        a, b = (Path(pair[key]["path"]) for key in ("original", "merged"))
        need(b == owner / "pairs" / a.name and pin(b) == pair["merged"] and a.samefile(b),
             "COLLECT_MUST_PRESERVE_ORIGINAL_OUTPUT_IDENTITY")
    parent, outer, acquisition, release = (
        read(run[key], attempt / filename) for key, filename in (
            ("parent_launch", "PARENT_LAUNCH.json"), ("parent_wait", "PARENT_WAIT.json"),
            ("acquisition", "LOCK_ACQUIRED.json"), ("same_inode_release", "SAME_INODE_RELEASE.json")))
    parent_result = read(run["parent_result"], attempt / "COLLECT_PASSED.json")
    stdout = read(outer["stdout"], attempt / "parent.stdout")
    need(pin(attempt / "parent.stderr") == outer["stderr"] and stdout == parent_result
         and parent["scope"] == outer["scope"] == acquisition["scope"] == parent_result["scope"] == SCOPE
         and parent["source"] == "ACTUAL_CHILD_LAUNCH" and outer["source"] == "ACTUAL_PARENT_WAIT"
         and type(outer["native_exit"]) is int and outer["native_exit"] == 0 and parent["pid"] == outer["pid"]
         and parent["pid"] == acquisition["pid"] == parent["identity"][0] != wait["pid"]
         and parent["argv"] == parent_result["controller_argv"] == expected_parent_argv
         and parent["order"] == order_ref and parent_result["original_native_argv"] == argv
         and acquisition["pid_identity"] == parent["identity"] and type(acquisition["inherited_native_fd"]) is int
         and acquisition["inherited_native_fd"] > 2
         and acquisition["original_supervisor"] == pin(GOAL / "fiscal_partial_recovery/supervise.py",
             "02f114ff76245b698ee5576ef38d73cc03ecec4a601d6c0518c3499d49045025")
         and outer["launch"] == run["parent_launch"] and parent_result["acquisition"] == run["acquisition"]
         and all(parent_result[key] == run[key] for key in
                 ("collect_plan", "native_launch", "native_wait", "collection", "full_check"))
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["acquired"] is release["closed"] is True
         and release["parent_wait"] == run["parent_wait"] and release["parent_result"] == run["parent_result"]
         and release["acquisition"] == run["acquisition"] and release["collect_native_wait"] == run["native_wait"]
         and all(release[name] == acquisition[name] == value for name, value in require["lock"].items()),
         "ACTUAL_FULL_COLLECT_PARENT_AND_SAME_INODE_RELEASE_REQUIRED")
    ordered(parent["at"], acquisition["at"], parent_result["at"], outer["at"], release["acquired_at"], release["closed_at"])
    st = LOCK.stat()
    need((st.st_dev, st.st_ino) == (release["device"], release["inode"]), "PRODUCTION_INODE_REPLACED")
    return {"status": "PASS_2016_00_ORIGINAL_16_AB_AND_FULL_CHECK", "scope": SCOPE, "keys": KEYS,
            "prespecified_state_samples": SAMPLES, "finite_arithmetic_sample_cases": 0, "states": STATES,
            "market_source_clock": CLOCK, "strict_historical_PIT": False, "production_lock_opened": False,
            "run": run_ref, "queue": require["queue"], "segment_completions": require["segment_completions"],
            "collection": run["collection"], "independent_full_check": run["full_check"],
            "actual_parent_wait": run["parent_wait"], "same_inode_release": run["same_inode_release"],
            "release_closed_at": release["closed_at"], "price77_formal_predecessor": order["price77_formal"], "formal_credit": 0}


if __name__ == "__main__":
    need(__debug__ and len(sys.argv) == 3, "USE collect-plan OR review-native AND EXPECTED_INPUT_SHA256")
    action, digest = sys.argv[1:]
    if action == "collect-plan":
        report = build(pin(HERE / "TAIL_COMPLETIONS.json", digest))["plan"]
    elif action == "review-native":
        report = review_native(pin(HERE / "COLLECT_RUN.json", digest))
    else:
        raise ValueError("UNKNOWN_READONLY_CUSTODY_ACTION")
    print(json.dumps(report, ensure_ascii=False, indent=2))
