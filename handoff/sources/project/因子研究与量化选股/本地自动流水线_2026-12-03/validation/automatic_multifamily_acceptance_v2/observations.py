"""Bounded, read-only evidence adapters for the fixed continuation."""
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
PIPE = HERE.parents[1]
LEGACY = HERE.with_name("automatic_stage_acceptance_v1")
LEGACY_SHA = "8d771b563e450863caf2e6b0b325c0f1f4e66a9363326ef68c9ef1f8ad527cc3"
sys.path.insert(0, str(LEGACY))
import evidence as legacy
sys.path.pop(0)

STAGE = legacy.STAGE
need, safe, file_id = legacy.need, legacy.safe, legacy.file_id
MIB = 1 << 20
PARENT = PIPE / "runtime_multifamily_v2/binding.json"
PARENT_SHA = "6333e6e22a67ad7b05886d8fd141e1fc7a7320385583ba7f0cac169be9a5b7c4"
MONTH = PIPE / "month61_first_batch_adoption_v2/binding.json"
V1_MONTH = PIPE / "month61_first_batch_adoption_v1/adoption_bytes.candidate.json"
V1_MONTH_BINDING_SHA = "9934f0a9e2a7e15ac5ea02437b6a4223ac54a21816b0d8bec262c4ed3d510c45"
V1_MONTH_SHA = "21c367060c4964d584f6c3ca76f0f36a2c6209cd8f5a16ff429b7723866ceecc"
FISCAL = "fiscal162cp.201210.201211"
MOM = "mom2cp_201001_real"
GC = "program_validation.fiscal_gc.201104.201105.b00"
PRICE = "price265_incremental_948_validation_v2"
ANNUAL = "month61.14.2010"
ARCHIVES = {"month61.12.2010", "month61.12.2011", "month61.13.2010", "month61.13.2011", "month61.13.2012"}
PERIODS = ("201210", "201211")
COUNTS = {FISCAL: (739368, 5832), MOM: (5190, 48), GC: (14256, 324), PRICE: (948, 12)}
FAMILIES = {FISCAL: "FISCAL162", MOM: "MONTHLY_MOM2", GC: "PROGRAM_VALIDATION", PRICE: "PRICE265_PROGRAM_VALIDATION"}
WAIT = {"not_registered", "pending", "running", "checking", "paused", "interrupted"}
HEX = re.compile(r"[0-9a-f]{64}")
TOKEN = re.compile(r"[0-9a-f]{32}")


def exact_pin(value):
    return {k: value[k] for k in ("path", "bytes", "sha256")}


class Cache:
    def __init__(self):
        self.controls = {}
        self.hashes = {}
        self.result_identities = {}

    def doc(self, path, expected=None, *, limit=8*MIB):
        path = safe(Path(path))
        current = file_id(path.stat())
        need(0 < current[2] <= limit, "BOUNDED_JSON_CONTROL:" + str(path))
        if self.controls.get(path, (None,))[0] != current:
            if limit <= 8*MIB:
                value, pin = legacy.doc(path)
            else:
                with path.open("rb") as stream:
                    raw = stream.read(current[2]+1)
                    need(len(raw) == current[2] and file_id(os.fstat(stream.fileno())) == current,
                         "LARGE_RESULT_MOVED_DURING_VERIFY")
                pin = dict(path=str(path), bytes=len(raw), sha256=sha256(raw).hexdigest())
                value = json.loads(raw)
            need(file_id(path.stat()) == current, "CONTROL_MOVED_DURING_VERIFY")
            self.controls[path] = (current, value, pin)
            self.hashes[path] = (current, pin["sha256"])
        _, value, pin = self.controls[path]
        need(not expected or all(pin.get(k) == v for k, v in expected.items()), "CONTROL_PIN_DRIFT:" + str(path))
        return value, pin

    def bound(self, pin, path=None):
        need(path is None or str(path) == pin["path"], "EVIDENCE_PATH_DRIFT")
        return self.doc(pin["path"], pin)[0]

    def hash_file(self, pin, *, limit):
        path = safe(Path(pin["path"]))
        initial = file_id(path.stat())
        size = initial[2]
        need(path.is_file() and size == pin.get("bytes", size) and 0 <= size <= limit
             and HEX.fullmatch(pin["sha256"]), "PINNED_BODY_SCOPE:" + str(path))
        if self.hashes.get(path, (None,))[0] != initial:
            checksum = sha256()
            with path.open("rb") as stream:
                remaining = size
                while remaining:
                    data = stream.read(min(MIB, remaining))
                    need(data, "PINNED_BODY_TRUNCATED")
                    checksum.update(data)
                    remaining -= len(data)
                need(not stream.read(1) and initial == file_id(os.fstat(stream.fileno())),
                     "PINNED_BODY_MOVED_DURING_READ")
            need(initial == file_id(path.stat()), "PINNED_BODY_MOVED_AFTER_READ")
            self.hashes[path] = (initial, checksum.hexdigest())
        need(self.hashes[path][1] == pin["sha256"], "RESULT_BODY_SHA_DRIFT:" + str(path))


def load(month_sha=None):
    cache = Cache()
    frozen_v1, _ = cache.doc(LEGACY/"delivery_manifest.json", {"sha256":LEGACY_SHA})
    for pin in frozen_v1["code_files"]:
        need(Path(pin["path"]).parent == LEGACY, "FROZEN_V1_CODE_PATH")
        cache.hash_file(pin, limit=4*MIB)
    base = legacy.load()
    core = base["core"]
    parent, parent_pin = cache.doc(PARENT, {"sha256": PARENT_SHA})
    reviewed, review_pin = cache.doc(V1_MONTH, {"sha256": V1_MONTH_SHA})
    inventory = cache.bound(reviewed["inventory"])

    def compile_bundle(doc):
        for field in ("config", "registry"):
            cache.bound(doc[field])
        return core.load_plan(Path(doc["config"]["path"]), Path(doc["registry"]["path"]), verify_inputs=False)

    root, limits, parent_nodes, parent_versions = compile_bundle(parent)
    need(root == base["root"] and set(parent_nodes) == set(base["nodes"]) | COUNTS.keys()
         and all(parent_nodes[k] == v for k, v in base["nodes"].items()), "FINITE13_PARENT_DRIFT")
    indexed = {f'month61.{r["bucket"]:02}.{r["year"]}': r for r in inventory["rows"]}
    need(len(indexed) == 1024 and sum(r["keys"] for r in indexed.values()) == 29870297
         and len(inventory["formal_source_ids"]) == 61 and parent["formal_definitions"] == 527,
         "FORMAL_527_OR_MONTH61_AXIS_DRIFT")
    approved_month = {k: indexed[k] for k in ARCHIVES | {ANNUAL}}
    need(approved_month[ANNUAL]["keys"] == 32513
         and sum(approved_month[k]["keys"] for k in ARCHIVES) == 107787
         and all(r["source_expectation_keys"] == 1464 for r in approved_month.values()),
         "MONTH61_FIXED_SIX_DRIFT")
    nodes, versions, month_pin = parent_nodes, parent_versions, None
    annual_policy = None
    if month_sha:
        binding, month_pin = cache.doc(MONTH, {"sha256": month_sha})
        need(binding["parent"] == parent_pin and binding["status"] == "MONTH61_FIRST_BATCH_V2_CANDIDATE_ONLY"
             and binding["effect"] is False and binding["state"] == str(root), "MONTH19_PARENT_DRIFT")
        previous, previous_pin = cache.doc(V1_MONTH.parent/"binding.json", {"sha256":V1_MONTH_BINDING_SHA})
        need(binding["previous"] == previous_pin and binding["config"] == previous["config"]
             and binding["registry"] == previous["registry"] and previous["candidate_adoption"] == review_pin,
             "MONTH19_V2_MUST_RETAIN_FROZEN_TASK_CONTROLS")
        for name in ("identity_proof", "native_parent_evidence"):
            need(Path(binding[name]["path"]).parent == MONTH.parent, "MONTH19_CONTROL_ROOT")
            cache.bound(binding[name])
        need(binding["entry"]["path"] == str(MONTH.parent/"stage.py"), "MONTH19_ENTRY_PATH")
        cache.hash_file(binding["entry"], limit=4*MIB)
        root19, limits19, nodes, versions = compile_bundle(binding)
        config = cache.bound(binding["config"])
        exact_parent_scope = cache.bound(parent["config"])["scope"]
        need(root19 == root and limits19 == limits and config["scope"] == exact_parent_scope
             and set(nodes) == set(parent_nodes) | set(approved_month)
             and all(nodes[k] == node for k, node in parent_nodes.items()), "MONTH19_NOT_ADDITIVE")
        annual_policy = previous["future_adoption"]
        need(Path(annual_policy["path"]).parent == legacy.CTL and
             all(annual_policy[k] == review_pin[k] for k in ("bytes","sha256")),
             "MONTH19_EXACT_PREVIOUS_ORACLE_ARCHIVE_SCOPE")
        for key in approved_month:
            n = nodes[key]["task"]
            need(n["family"] == "MONTH61" and set(n["dependencies"]) == set(parent_nodes)
                 and n["resume_policy"] == ("checkpoint" if key == ANNUAL else "reuse_only")
                 and (key == ANNUAL or n["command"] == []
                      and n["outputs"] == [reviewed["archives"][key]["ready"]["path"]])
                 and [annual_policy["path"], annual_policy["sha256"]] == n["check_command"][-3:-1],
                 "MONTH19_FIXED_CONTRACT:" + key)
            if key == ANNUAL:
                need(n["command"][-3:-1] == n["check_command"][-3:-1]
                     and n["outputs"] == [n["check_command"][-1]] == [n["command"][-1]]
                     and Path(n["outputs"][0]) == V1_MONTH.parent/"runs"/ANNUAL, "MONTH19_OWNED_ANNUAL")
    return dict(base=base, root=root, core=core, cache=cache, nodes=nodes, parent_nodes=parent_nodes,
                parent=parent_pin, month=month_pin, versions=versions, inventory=reviewed["inventory"],
                review=review_pin, month_rows=approved_month, reviewed=reviewed, annual_policy=annual_policy,
                month_baseline={k: r["keys"] for k, r in indexed.items() if r["route"] == "ACCEPTED_EXISTING_NO_RECOMPUTE"})


def snapshot(ctx):
    path = safe(ctx["root"] / "pipeline.sqlite3")
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=2)) as connection:
        connection.execute("PRAGMA query_only=ON")
        connection.row_factory = sqlite3.Row
        connection.execute("BEGIN")
        need(connection.execute("PRAGMA user_version").fetchone()[0] == 2, "SQLITE_VERSION")
        rows = {r["id"]: dict(r) for r in connection.execute("SELECT * FROM tasks")}
        pause = connection.execute("SELECT value FROM settings WHERE key='paused'").fetchone()
        need(pause and pause[0] in {"0", "1"}, "SQLITE_PAUSE_STATE")
    return rows, pause[0] == "1"


def native(ctx, task, row, phase, mode, *, attempt=None):
    cache, core = ctx["cache"], ctx["core"]
    number = row[phase + "_attempts"] if attempt is None else attempt
    need(type(number) is int and number >= 1, "NATIVE_ATTEMPT_NUMBER")
    folder = ctx["root"] / "attempts" / task["id"] / f"{phase}-{number:03}"
    code, exit_pin = cache.doc(folder / "exit.json")
    argv = core.digest(task["command" if phase == "compute" else "check_command"])
    need(code["schema_version"] == 2 and code["phase"] == phase and code["mode"] == mode
         and type(code["native_exit"]) is int and code["native_exit"] == 0 and code["reason"] is None
         and (code["supervisor_exit"] == 0 and code["reconciled_orphan"] is False or
              phase == "compute" and code["supervisor_exit"] is None and code["reconciled_orphan"] is True)
         and TOKEN.fullmatch(code["claim_token"]), "UNSUCCESSFUL_NATIVE_EXIT:" + phase)
    names = {"worker_launched", "adapter_launched", "worker_completed"}
    need(set(code["proofs"]) == names, "INCOMPLETE_NATIVE_PROOFS")
    stamps = {name: cache.bound(code["proofs"][name], folder / (name + ".json")) for name in names}
    launch = stamps["worker_launched"]
    adapter = stamps["adapter_launched"]
    completion = stamps["worker_completed"]
    need(all(all(stamp.get(k) == v for k, v in launch.items()) for stamp in (adapter, completion))
         and launch["argv_sha256"] == argv and launch["claim_token"] == code["claim_token"]
         and launch["pid"] == launch["pgid"] == code["supervisor_pid"] == code["supervisor_pgid"]
         and launch["start_identity"] == code["supervisor_start_identity"] and HEX.fullmatch(launch["start_identity"])
         and adapter["adapter_pid"] == completion["adapter_pid"] == code["adapter_pid"] == code["pid"]
         and type(code["pid"]) is int and code["pid"] > 0 and completion["native_exit"] == 0
         and adapter["adapter_start_identity"] == code["adapter_start_identity"]
         and HEX.fullmatch(adapter["adapter_start_identity"]), "NATIVE_PROOF_IDENTITY_OR_ARGV")
    if phase == "check":
        need(row["receipt"] == str(folder / "receipt.json") and row["claim_token"] == code["claim_token"]
             and row["claim_argv_sha256"] == argv, "CURRENT_CHECK_CLAIM_DRIFT")
    return dict(exit=exit_pin, proofs=code["proofs"], pid=code["pid"], attempt=number, mode=mode)


def coverage(receipt, expected):
    counts = receipt["observed"]["counts"]
    for kind, name, total in zip(("structure", "numeric"), ("full", "prespecified_sample"), expected, strict=True):
        need(counts[kind] == dict(mode=name, checked=total, expected=total, differences=0)
             and all(type(counts[kind][k]) is int for k in ("checked","expected","differences")),
             "INDEPENDENT_COUNTS_OR_DIFF:" + kind)


def pin_map(items):
    out = {pin["path"]: pin for pin in items}
    need(len(out) == len(items), "DUPLICATE_EVIDENCE_PATH")
    return out


def physical_check(cache, pins, root, cap):
    pins = pin_map(pins)
    need(sum(p["bytes"] for p in pins.values()) <= cap, "COMMITTED_PAYLOAD_CAP")
    for path, pin in pins.items():
        need(Path(path).is_relative_to(root), "COMMITTED_PAYLOAD_OUTSIDE_OWNED_ROOT")
        cache.hash_file(pin, limit=cap)
    return pins


def scope_control(ctx, node, receipt, producer):
    task = node["task"]
    cache = ctx["cache"]
    root = Path(task["outputs"][0])
    identities = pin_map(receipt["observed"]["pins"])
    if producer:
        pin = producer["exit"]
        need(pin["path"] in identities and identities[pin["path"]]["sha256"] == pin["sha256"],
             "CHECK_RECEIPT_DOES_NOT_BIND_COMPUTE_EXIT")
    for pin in identities.values():
        path = Path(pin["path"])
        need(path.is_relative_to(PIPE.parent), "CHECK_EVIDENCE_OUTSIDE_PROJECT")
        if path.suffix == ".json":
            limit = 32*MIB if task["id"] == MOM and path == root/"period=201001/bucket=00/values.json" else 8*MIB
            cache.doc(path, pin, limit=limit)
        elif path.suffix in {".md", ".py"}:
            cache.hash_file(pin, limit=8*MIB)
        else:
            need(path.is_relative_to(root), "UNEXPECTED_EXTERNAL_CHECK_RECEIPT_BODY")
            cache.hash_file(pin, limit=node["work_resource"]["output_bytes"])
    return identities


def checkpoint(ctx, node, receipt, producer, *, fiscal):
    cache = ctx["cache"]
    task = node["task"]
    root = Path(task["outputs"][0])
    periods = PERIODS if fiscal else ("201001",)
    done_path = root / "producer_attempts" / f'{producer["attempt"]:03}' / "complete.json"
    artifact, = receipt["artifacts"]
    complete = cache.bound(artifact, done_path)
    scope = cache.bound(complete["scope"], root / "scope.json")
    need(scope["task_id"] == task["id"] and scope["task_identity"] == node["identity"]
         and not complete["effects"] and set(complete["commits"]) == set(complete["bucket_producers"])
         == set(scope["bucket_keys"]) == set(periods), "CHECKPOINT_COMPLETION_SCOPE")
    final = cache.bound(complete["producer"], done_path.with_name("started.json"))
    need(final["pid"] == producer["pid"] and final["index"] == producer["attempt"]
         and final["mode"] == producer["mode"] and final["scope"] == complete["scope"]
         and final["task_id"] == task["id"] and final["task_identity"] == node["identity"],
         "CHECKPOINT_FINAL_PRODUCER")
    months = {}
    payloads = []
    prior = 0
    hashes = []
    for month in periods:
        buckets = {str(i) for i in range(64 if fiscal else 1)}
        need(set(complete["commits"][month]) == set(complete["bucket_producers"][month])
             == set(scope["bucket_keys"][month]) == buckets, "INCOMPLETE_CHECKPOINT_BUCKETS")
        total = samples = 0
        for slot in sorted(buckets, key=int):
            folder = root / f"period={month}" / f"bucket={int(slot):02}"
            ref = complete["commits"][month][slot]
            commit = cache.bound(ref, folder / "commit.json")
            owner_pin = complete["bucket_producers"][month][slot]
            owner_path = Path(owner_pin["path"])
            need(owner_path.parent.parent == root/"producer_attempts"
                 and owner_path.name == "started.json", "COMMITTED_BUCKET_OWNER_PATH")
            owned = cache.bound(owner_pin)
            index = owned["index"]
            need(type(index) is int and 1 <= index <= producer["attempt"]
                 and owner_pin["path"] == str(root/"producer_attempts"/f"{index:03}"/"started.json")
                 and owned["scope"] == complete["scope"] and owned["task_id"] == task["id"]
                 and owned["task_identity"] == node["identity"]
                 and commit["key_sha256"] == scope["bucket_keys"][month][slot], "COMMITTED_BUCKET_OWNER_OR_KEY")
            launch_path = ctx["root"] / "attempts" / task["id"] / f"compute-{index:03}" / "adapter_launched.json"
            launch, _ = cache.doc(launch_path)
            need(launch["adapter_pid"] == owned["pid"] and launch["pgid"] == owned["group"]
                 and launch["argv_sha256"] == ctx["core"].digest(task["command"]), "COMMITTED_BUCKET_NATIVE_OWNER")
            prior += index < producer["attempt"]
            hashes.append(ref)
            if fiscal:
                cal = ctx["base"]["months"][month]
                need(commit["status"] == "COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED" and commit["origin"] == "REAL"
                     and commit["period"] == month and commit["bucket"] == int(slot)
                     and commit["decision_at"] == cal["decision_at"] and set(commit["files"]) == legacy.FILES
                     and sum(commit["states"].values()) == commit["keys"], "FISCAL_BUCKET_SCOPE")
                for name, pin in commit["files"].items():
                    need(pin["path"] == str(folder / (name + ".parquet")), "FISCAL_BUCKET_TABLE_PATH")
                    payloads.append(pin)
                total += commit["keys"]
                samples += commit["samples"]
            else:
                need(commit["output"]["path"] == str(folder/"values.json") and scope["expected"] in receipt["observed"]["pins"],
                     "MOM2_COMMIT_OUTPUT_OR_EXPECTATIONS")
                payloads.append(commit["output"])
                payload, _ = cache.doc(commit["output"]["path"], commit["output"], limit=32*MIB)
                need(payload["invocation"]["pid"] == owned["pid"] and
                     payload["invocation"]["task_identity"] == node["identity"], "MOM2_VALUE_PRODUCER")
                total, samples = COUNTS[MOM]
        if fiscal:
            need((total, samples) == (cal["total_keys"], 2916), "FISCAL_MONTH_CENSUS")
        months[month] = total
    need(prior == complete["previous_committed"] and len(hashes)-prior == complete["new_committed"]
         and sum(months.values()) == COUNTS[task["id"]][0], "CHECKPOINT_COMMIT_COUNTS")
    if fiscal:
        expected, = (p for p in task["inputs"] if Path(p["path"]).name == "READY.json")
        ready = cache.bound(expected)
        need(expected in receipt["observed"]["pins"] and all(ready["months"][m]["keys"] == 2916 for m in periods)
             and len(hashes) == 128 and len(payloads) == 896, "FISCAL_FROZEN_ORACLE_OR_COMMIT_CENSUS")
    physical_check(cache, payloads, root, node["work_resource"]["output_bytes"])
    return dict(months=months, commits=len(hashes), prior_commits=prior, payloads=len(payloads),
                product=ctx["core"].digest(hashes))


def month61(ctx, node, receipt, check, producer):
    cache, key = ctx["cache"], node["task"]["id"]
    scope = receipt["scope"]
    need(scope["policy_sha256"] == ctx["annual_policy"]["sha256"], "MONTH61_CHECK_POLICY_DRIFT")
    row = ctx["month_rows"][key]
    need((scope["bucket"], scope["year"], scope["full_key_sha256"], scope["sample_key_sha256"])
         == (row["bucket"], row["year"], row["full_key_sha256"], row["source_expectation_keys_sha256"]),
         "MONTH61_REGISTERED_FULL_AND_SAMPLE_AXIS")
    if key == ANNUAL:
        known = ctx["reviewed"]["annual"][key]["expected_ready"]
        need(scope.get("archive_only", False) is False, "ANNUAL_ARCHIVE_SCOPE")
        need(scope["expected_ready_sha256"] == known["sha256"] and known in receipt["observed"]["pins"],
             "ANNUAL_FROZEN_EXPECTATIONS")
        owned = Path(node["task"]["outputs"][0])
        ready_path = owned / "producer_attempts" / f'{producer["attempt"]:03}' / "RESULT_READY.json"
        pins = pin_map(receipt["observed"]["pins"])
        ready = cache.bound(pins[str(ready_path)], ready_path)
        started = cache.bound(ready["attempt"], ready_path.with_name("started.json"))
        need(ready["status"] == "PRODUCED_AWAITING_INDEPENDENT_CHECK" and not ready["effects"]
             and ready["task_identity"] == node["identity"] and ready["scope"] == key
             and ready["key_count"] == row["keys"] and started["pid"] == producer["pid"], "ANNUAL_NATIVE_READY")
        plan = cache.bound(ready["plan"], owned / "plan.json")
        need(plan["exact_scope"]["canonical_keys_sha256"] == row["full_key_sha256"],
             "ANNUAL_FULL_PLAN_DIGEST")
        planned = {str(owned/"baseline"/f'{phase}_{part["sequence"]:02d}'/"commit.json"): part
                   for phase, group in plan["phase_keys"].items() for part in group["microbatches"]}
        commits = ready["commits"]
        need(set(planned) == set(pin_map(commits)), "ANNUAL_PLAN_AND_COMMIT_CLOSURE")
        archive = None
    else:
        archive = ctx["reviewed"]["archives"][key]
        need(scope["archive_only"] is True and scope["readset_sha256"] == archive["ticket"]["sha256"],
             "ARCHIVE_ORIGINAL_TICKET_SCOPE")
        old = cache.bound(archive["compute_exit"])
        ticket = cache.bound(archive["ticket"])
        summary, = cache.bound(archive["producer_summary"])["batches"]
        need(type(old["exit"]) is int and old["exit"] == 0 and old["pid"] == summary["pid"]
             and summary["native_scheduler_receipt"] == archive["compute_exit"]
             and summary["key_sha256"] == row["full_key_sha256"] and summary["actual_keys"] == row["keys"]
             and ticket["commits"] == archive["commits"]
             and scope["expected_ready_sha256"] == ticket["independent_expected_ready_sha256"], "ARCHIVE_ORIGINAL_EXIT_OR_AXIS")
        owned, commits = Path(archive["run_root"]), archive["commits"]
    check_folder = Path(check["exit"]["path"]).parent
    results = [
        pin for pin in receipt["observed"]["pins"]
        if Path(pin["path"]).name == "result.json" and Path(pin["path"]).is_relative_to(check_folder)
    ]
    result_pin, = results
    result = cache.bound(result_pin)
    annual = result["years"][str(row["year"])]
    need(result["status"] == "PASS_A97_SCOPED_ANNUAL_RESULT"
         and result["pid"] == check["pid"] and result["readset_sha256"] == scope["readset_sha256"]
         and all(result[name] == 0 for name in ("raw_market_opens","A73_quote_payload_opens","not_released_results_opened","labels_or_effects"))
         and annual["full_keys"] == row["keys"] and annual["sample_keys"] == 1464
         and annual["differences"] == {"sample":0,"structure":0}, "MONTH61_NATIVE_COMPARISON")
    budget = result["real_output_and_oracle_budget"]
    need(budget["current_payload"] <= 32*MIB and budget["arrow"] <= 256*MIB
         and result["peak_rss_bytes"] <= 1<<30, "MONTH61_CHECK_RESOURCE_PROOF")
    events = pin_map(result["real_output_and_oracle_read_events"])
    if isinstance(commits, dict):
        commits = list(commits.values())
    physical = {}
    key_total = 0
    for pin in commits:
        path = Path(pin["path"])
        need(path.is_relative_to(owned / "baseline") and path.name == "commit.json"
             and exact_pin(events[pin["path"]]) == pin, "MONTH61_COMMIT_SCOPE_OR_READ_PIN")
        commit = cache.bound(pin)
        key_total += commit["keys"]
        if archive is None:
            part = planned[str(path)]
            need(commit["keys"] == part["keys"] and commit["key_sha256"] == part["expected_canonical_key_sha256"],
                 "ANNUAL_COMMIT_MICROBATCH_AXIS")
        refs = [*commit["files"].values(), *commit["coordinate_pins"]]
        for ref in refs:
            need(physical.get(ref["path"], ref) == ref and exact_pin(events[ref["path"]]) == ref
                 and events[ref["path"]]["opens"] == 1, "MONTH61_PAYLOAD_NOT_OBSERVED")
            physical[ref["path"]] = ref
    expected_paths = {e for e in events if Path(e).is_relative_to(owned) and Path(e).suffix == ".parquet"}
    need(expected_paths == set(physical) and physical and key_total == row["keys"],
         "MONTH61_COMPLETE_PAYLOAD_PIN_CLOSURE")
    physical_check(cache, list(physical.values()), owned, 32*MIB)
    product = ctx["core"].digest(dict(commits=commits, expected=scope["expected_ready_sha256"]))
    return dict(bucket=row["bucket"], year=row["year"], commits=len(commits), payloads=len(physical), product=product,
                archive_original_exit=archive["compute_exit"] if archive else None, comparison=result_pin)


def program(ctx, node, receipt, producer):
    task, cache = node["task"], ctx["cache"]
    key = task["id"]
    out = Path(task["outputs"][0])
    scope = receipt["scope"]
    need(scope["kind"] == "program_validation", "PROGRAM_VALIDATION_LANE")
    doc, pin = cache.doc(out/"RESULT_READY.json" if key == GC else Path(receipt["artifacts"][0]["path"]))
    if key == GC:
        need(scope["formal_factor_completion_weight"] == 0 and doc["formal_factor_completion_weight"] == 0
             and doc["origin"] == "REAL" and not doc["effects"] and len(receipt["observed"]["trial_results"]) == 10
             and receipt["observed"]["real_factor_completion_keys"] == 0
             and receipt["native"]["compute_adapter_pid"] == producer["pid"]
             and receipt["native"]["compute_native_exit"] == 0, "GC_NO_FORMAL_CREDIT_OR_TRIAL_DRIFT")
    else:
        need(scope["full_history_completion_credit"] is False and doc["pid"] == producer["pid"]
             and doc["canonical_equal"] is True and doc["scope"] == 948 and not doc["effects"]
             and receipt["observed"]["finite_stc_samples"] == 3
             and receipt["observed"]["compute_native_exit"] == 0, "PRICE_MATCHED_948_ONLY")
    return dict(program_validation=True, product=pin["sha256"])


def verify(ctx, node, row):
    task, cache, core = node["task"], ctx["cache"], ctx["core"]
    key = task["id"]
    archive = key in ARCHIVES
    need(row["state"] == ("reused" if archive else "passed") and row["phase"] == "check"
         and row["identity"] == node["identity"] and HEX.fullmatch(row["result_identity"])
         and (row["calculated"] == 1 if not archive else row["compute_attempts"] == 0 and not task["command"])
         and row["pid"] is row["pgid"] is row["start_identity"] is None, "PERSISTED_PASS_SCOPE")
    need(row["mode"] in ({"reuse"} if archive else {"fresh","checkpoint"} if task["resume_policy"] == "checkpoint"
                        else {"fresh"}), "PERSISTED_ATTEMPT_MODE")
    check = native(ctx, task, row, "check", row["mode"])
    producer = None if archive else native(ctx, task, row, "compute", row["mode"])
    receipt, receipt_pin = cache.doc(row["receipt"])
    expected = (ctx["month_rows"][key]["keys"], 1464) if key in ctx["month_rows"] else COUNTS[key]
    coverage(receipt, expected)
    need(receipt["scope"]["family"] == FAMILIES.get(key,"MONTH61"), "RECEIPT_FAMILY")
    scope_control(ctx, node, receipt, producer)
    roots = [Path(p) for p in task["outputs"]]
    # Registry pins only name command entries, definitions, and control documents.
    # No input data are traversed through producer or expectation manifests.
    for ref in [*task["inputs"], *node["check"]["pins"], *(node["compute"]["pins"] if node["compute"] else [])]:
        path = Path(ref["path"])
        if path.suffix == ".json":
            cache.bound(ref)
        else:
            need(path.suffix in {".py",".md",".jsonl"} or str(path) == task["check_command"][0],
                 "UNEXPECTED_REGISTERED_INPUT_TYPE")
            if str(path) != task["check_command"][0]:
                cache.hash_file(ref, limit=8*MIB)
            else:
                core.check_pin(ref, executable=True, limit=64*MIB)
    if key in {FISCAL, MOM}:
        detail = checkpoint(ctx, node, receipt, producer, fiscal=key == FISCAL)
    elif key in {PRICE, GC}:
        detail = program(ctx, node, receipt, producer)
    else:
        detail = month61(ctx, node, receipt, check, producer)
    before = core.output_identity(roots, None)
    state = cache.result_identities.get(key)
    signature = (before, receipt_pin, row["result_identity"])
    if state != signature:
        need(core.checked_receipt(Path(row["receipt"]), node) == row["result_identity"]
             and before == core.output_identity(roots, None), "SCHEDULER_RESULT_IDENTITY_DRIFT")
        cache.result_identities[key] = signature
    kind = {"FISCAL162":"fiscal_axis", "MONTH61":"month_axis", "MONTHLY_MOM2":"mom2_scope"}.get(
        receipt["scope"]["family"], "program_validation")
    return dict(task_id=key, identity=row["identity"], sqlite_result_identity=row["result_identity"],
                receipt=receipt_pin, compute=producer, check=check, kind=kind,
                structure_keys=expected[0], independent_samples=expected[1], all_keys_independent_arithmetic=False,
                details=detail, effects=False)


def collect(ctx, *, reader=snapshot, verifier=verify):
    rows, paused = reader(ctx)
    need(set(rows) in (set(ctx["base"]["nodes"]), set(ctx["parent_nodes"]), set(ctx["nodes"])),
         "UNBOUND_OR_PARTIAL_SQLITE_QUEUE")
    old_ids = ctx["base"]["nodes"]
    need(all(rows[k]["identity"] == node["identity"] for k,node in old_ids.items()), "PREVIOUS_NINE_IDENTITY_DRIFT")
    old_success = all(rows[k]["state"] == "passed" for k in old_ids)
    states, failures, records = {}, [], []
    for key in sorted(set(ctx["nodes"])-set(ctx["base"]["nodes"])):
        row = rows.get(key)
        state = states[key] = row["state"] if row else "not_registered"
        if not row:
            continue
        try:
            need(row["identity"] == ctx["nodes"][key]["identity"], "SQLITE_TASK_IDENTITY_DRIFT")
            if state in WAIT:
                continue
            need(state == ("reused" if key in ARCHIVES else "passed"), row.get("reason") or state)
            record = verifier(ctx, ctx["nodes"][key], row)
            reread, _ = reader(ctx)
            need(reread.get(key) == row, "SQLITE_TASK_MOVED_DURING_VERIFY")
            records.append(record)
        except (OSError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error) as err:
            states[key] = "evidence_failed"
            failures.append(dict(task_id=key, state=state, reason=str(err)))
    return dict(paused=paused, rows=len(rows), old_nine_passed=old_success, states=states, failures=failures, records=records,
                effects=False, input_data_opens=0)
