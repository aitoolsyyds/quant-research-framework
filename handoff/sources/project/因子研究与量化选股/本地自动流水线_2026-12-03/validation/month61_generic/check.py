"""Independent one-year MONTH61 check over an adopted local production configuration."""
import argparse
from collections import Counter
from contextlib import redirect_stdout
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import sys
from types import ModuleType

HERE = Path(__file__).resolve().parent
VALIDATION = HERE.parent
PIPELINE = VALIDATION.parent
ADAPTERS = PIPELINE / "adapters"
PROJECT = PIPELINE.parent
CTL = PROJECT / "中控/新中控接手_2026-12-01"
NUM = PROJECT / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
B101 = NUM / "B_MONTH61后续60桶通用独立预期准备_v101"
B108 = NUM / "B_MONTH61后续60桶通用结果比较准备_v108/compare.py"
B108_SHA = "e1e98bb07f0bc649b18e52d3f1bae63185e59a2d8fe157f4475fa6eb8247ff26"
VALIDATE_SHA = "b210a7a54ddd676e226417b1136677d38befbeb507bcb07f75b5737a5737e722"
MIB = 2**20
STAGE = "calculation_correctness_only"
CAP = dict(encoded=32*MIB, arrow=256*MIB, control=64*MIB, rss=1024*MIB, output=64*MIB)
TOLERANCE = {"abs": 1e-12, "rel": 1e-10}
TABLES = {"facts", "dictionaries", "atoms", "paths", "derived", "graphs", "states"}
HEX = re.compile("[0-9a-f]{64}")
SCOPE = re.compile(r"month61\.([0-5][0-9]|6[0-3])\.(201[0-9]|202[0-5])")


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def load_source(name, path, digest):
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == digest, f"PINNED_SOURCE_DRIFT:{path.name}")
    module = ModuleType(name)
    module.__file__ = str(path)
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


common = load_source("_pipeline_month61_validation_common", VALIDATION/"validate.py", VALIDATE_SHA)
coverage = common.coverage


def slot_of(scope):
    match = SCOPE.fullmatch(scope)
    require(match is not None, "UNREGISTERED_MONTH61_SCOPE")
    return tuple(map(int, match.groups()))


class Controls:
    """One small JSON buffer per path, with byte and SHA closure before any result tables."""
    def __init__(self):
        self.bytes = 0
        self.loaded = {}

    def read(self, path, ref=None, cap=MIB):
        require(path.suffix == ".json", f"EXPECTED_CONTROL_JSON:{path.name}")
        if path not in self.loaded:
            remaining = min(cap, CAP["control"] - self.bytes)
            data, pin = common.file_bytes(path, remaining, ref["sha256"] if ref else None)
            self.bytes += len(data)
            self.loaded[path] = json.loads(data), pin
        data, pin = self.loaded[path]
        require(ref is None or ref == pin, f"CONTROL_PIN_CHANGED:{path.name}")
        return data, pin

    def expected(self, ref, path=None, cap=8*MIB):
        require(common.valid_pin(ref), "EXPECTED_CONTROL_PIN")
        p = Path(ref["path"])
        require(path is None or p == path, f"CONTROL_PIN_PATH:{p.name}")
        return self.read(p, ref, cap)[0]


def bind_members(ref, expected):
    require(common.valid_pin(ref) and Path(ref["path"]) == expected and expected.resolve() == expected,
            "PRODUCT_MEMBER_OWNERSHIP")
    require(expected.is_file() and expected.stat().st_size == ref["bytes"], "PRODUCT_MEMBER_SIZE")
    return ref


def inspect_product(c, out, plan, commits, identity, versions):
    """Discover committed artifact pins by official plan and direct commit contents."""
    require(out == out.resolve() and type(identity) is str and HEX.fullmatch(identity),
            "PRODUCT_ROOT_OR_IDENTITY")
    expected = {f'{phase}_{node["sequence"]:02d}': (phase, node)
                for phase, group in plan["phase_keys"].items() for node in group["microbatches"]}
    require(expected and {p.name for p in (out/"baseline").iterdir()} == set(expected),
            "FULL_COMMITTED_PART_SET")
    references = {}
    for ref in commits:
        require(common.valid_pin(ref), "COMMIT_PIN_SCHEMA")
        path = Path(ref["path"])
        require(path.parent.parent == out/"baseline" and path.name == "commit.json"
                and path.parent.name not in references, "COMMIT_SET_OR_OWNERSHIP")
        references[path.parent.name] = ref
    require(set(references) == set(expected), "EXACT_READY_COMMIT_CLOSURE")
    side = out/"native_coordinates"
    natives = plan["exact_scope"]["native_ids"]
    require({p.name for p in side.iterdir()} == {f"{n}.{s}" for n in natives for s in ("json", "parquet")},
            "EXACT_NATIVE_COORDINATE_SET")
    pins = {}
    bytag = {}
    states = Counter()
    for label, (phase, node) in expected.items():
        part = out/"baseline"/label
        require({p.name for p in part.iterdir()} == {"commit.json", *(f"{name}.parquet" for name in TABLES)},
                "EXACT_RESULT_PART_FILE_SET")
        commit = c.expected(references[label], part/"commit.json")
        require(commit["identity"] == identity and commit["phase"] == phase and commit["part"] == label
                and type(commit["keys"]) is int and commit["keys"] == node["keys"]
                and commit["key_sha256"] == node["expected_canonical_key_sha256"]
                and commit["complete_wire_match"] is True and commit["no_intermediate_gzip"] is True
                and commit["result_origin"] == "REAL" and HEX.fullmatch(commit["plain_sha256"])
                and all(commit[k] == v for k, v in versions.items()), "COMMIT_SCOPE_OR_CODE_DRIFT")
        require(set(commit["files"]) == TABLES, "EXACT_RESULT_TABLE_PINS")
        for table, pin in commit["files"].items():
            p = part/f"{table}.parquet"
            pins[p] = bind_members(pin, p)
        coord = commit["coordinate_pins"]
        require(len(coord) == len(node["native_ids"]), "COORDINATE_OWNER_COUNT")
        for native, pin in zip(node["native_ids"], coord, strict=True):
            p = side/f"{native}.parquet"
            bind_members(pin, p)
            note_path = p.with_suffix(".json")
            note, note_pin = c.read(note_path)
            require(note == pin and (p not in pins or pins[p] == pin), "COORDINATE_RECEIPT_OR_REPEATED_PIN")
            pins[p], pins[note_path] = pin, note_pin
        counts = commit["states"]
        require(set(counts) <= {"FINITE", "SOURCE_NULL", "HELD"}
                and all(type(n) is int and n > 0 for n in counts.values())
                and sum(counts.values()) == node["keys"], "COMMIT_STATE_COUNTS")
        states.update(counts)
        bytag[label] = commit
    require(sum(states.values()) == plan["exact_scope"]["keys"], "COMMITTED_FULL_STATE_TOTAL")
    return dict(identity=identity, states=dict(states)), (out, list(pins.values()), list(references.values()), bytag)


def scheduler_exit(receipt_path, scope, identity):
    attempt = receipt_path.parent
    state_dir = attempt.parents[2]
    require(attempt.parent == state_dir/"attempts"/scope and re.fullmatch(r"check-[0-9]{3,}", attempt.name),
            "CHECK_ATTEMPT_DIRECTORY")
    db_path = state_dir/"pipeline.sqlite3"
    require(db_path == db_path.resolve() and db_path.is_file(), "SCHEDULER_STATE_REQUIRED")
    with sqlite3.connect(db_path.as_uri()+"?mode=ro", uri=True) as db:
        row = db.execute("SELECT identity,state,phase,mode,calculated,compute_attempts,check_attempts "
                         "FROM tasks WHERE id=?", (scope,)).fetchone()
    check_attempt = int(attempt.name.split("-")[1])
    require(row is not None and row[:5] == (identity, "checking", "check", "fresh", 1)
            and row[5] >= 1 and row[6] == check_attempt, "ACTUAL_SETTLED_COMPUTE_REQUIRED")
    return attempt.parent/f"compute-{row[5]:03d}/exit.json"


def bind_native(c, out, scope, policy_ref, expected, prepared, plan_pin, exit_path):
    ready, ready_pin = c.read(out/"RESULT_READY.json")
    binding, binding_pin = c.read(out/"compute_binding.json")
    require(ready["schema_version"] == 1 and ready["status"] == "PRODUCED_AWAITING_INDEPENDENT_CHECK"
            and ready["native_scope"] == scope and ready["policy"] == policy_ref and ready["effects"] is False,
            "NATIVE_READY_IDENTITY_OR_SCOPE")
    require(binding == dict(policy=policy_ref, plan=plan_pin, expected_ready=expected,
                            prepared_manifest=prepared, effects=False), "COMPUTE_POLICY_PLAN_INPUT_OR_EXPECTATION_DRIFT")
    native, exit_pin = c.read(exit_path)
    pid = native["pid"]
    require(type(pid) is int and pid > 0 and type(native["native_exit"]) is int and native["native_exit"] == 0
            and native["phase"] == "compute" and native["mode"] == "fresh" and native["reason"] is None,
            "ORIGINAL_NATIVE_COMPUTE_NOT_SUCCESSFUL")
    note, note_pin = c.read(out/f"invocation_baseline_{pid}.json")
    require(ready["input_io"] == note and note["phase"] == "baseline" and note["pid"] == pid
            and (note["bucket"], note["year"]) == slot_of(scope) and note["origin"] == "REAL"
            and note["original_quote_opens"] == note["emitted_intermediate_gzip"] == 0
            and note["counts"].get("skipped_existing_keys", 0) == 0
            and note["counts"]["new_keys"] == ready["key_count"], "ACTUAL_INVOCATION_BINDING")
    require({p.name for p in out.iterdir()} ==
            {"RESULT_READY.json", "compute_binding.json", "plan.json", "run.lock", "baseline", "native_coordinates",
             f"invocation_baseline_{pid}.json"}, "UNCOMMITTED_OR_UNKNOWN_OUTPUT")
    return ready, note, [ready_pin, binding_pin, exit_pin, note_pin]


def load_producer(entry_hash, inventory_hash):
    module_name = "inventory"
    previous = sys.modules.get(module_name)
    sys.modules[module_name] = load_source("_pipeline_month61_inventory", ADAPTERS/"inventory.py", inventory_hash)
    try:
        return load_source("_pipeline_month61_d_entry", ADAPTERS/"entry.py", entry_hash)
    finally:
        if previous is None:
            sys.modules.pop(module_name, None)
        else:
            sys.modules[module_name] = previous


def expected_context(c, kernel, plan, official, prepared, selected, *, preflight=False):
    b, y = plan["exact_scope"]["bucket"], plan["exact_scope"]["year"]
    ready_ref = selected["expected_ready"]
    home = Path(ready_ref["path"]).parent
    input_ref = selected["input_acceptance"]
    active_years = set(selected["years"])
    if preflight:
        active_years.update(selected["preflight_years"])
    require(home.is_relative_to(B101) and home.name == f"bucket_{b:02}"
            and y in active_years and official["overlay_keys"] == 0,
            "UNAVAILABLE_OR_OVERLAY_SCOPE")
    ready = c.expected(ready_ref, home/"EXPECTED_READY.json")
    refs = kernel.file_map(ready, home)
    pick = c.expected(ready["scope"], home/"prespecified_scope.json")
    authority = c.expected(pick["source_readset"])
    require(ready["status"] == "EXPECTED_READY" and ready["bucket"] == b and ready["effects"] is False
            and ready["original_source_opens"] == ready["production_result_opens"] == 0
            and y not in ready["pending_overlay_years"] and authority["bucket"] == b
            and pick["status"] == "A97_PREQUOTE_SCOPE_LOCKED" and pick["bucket"] == b
            and authority["base_input_manifest"] == pick["base_input_manifest"] == prepared
            and pick["labels_or_effects"] == 0 and authority["source_ids"] == pick["sources"],
            "FROZEN_INDEPENDENT_EXPECTATION_SCOPE")
    inp = c.expected(input_ref, home/"verified_input_v1/input_receipt.json")
    oracle = c.expected(refs["expected_v1/oracle_receipt.json"], home/"expected_v1/oracle_receipt.json")
    readback = c.expected(ready["readback"], home/"expected_v1/readback_receipt.json")
    independent_release = c.expected(selected["oracle_scope"])
    require(independent_release["scope"] == ready["scope"] and independent_release["bucket"] == b
            and independent_release["status"] == "RELEASED_A97_INDEPENDENT_EXPECTATION_SCOPE"
            and ready["release_sha256"] == selected["oracle_scope"]["sha256"], "PRE_RESULT_ORACLE_RELEASE")
    require(refs["verified_input_v1/input_receipt.json"] == input_ref
            and refs["prespecified_scope.json"] == ready["scope"]
            and refs["expected_v1/readback_receipt.json"] == ready["readback"]
            and inp["D75_manifest_sha256"] == prepared["sha256"]
            and oracle["fixed_tolerance"] == TOLERANCE and oracle["keys"] == readback["keys"] == ready["independent_samples"]
            and readback["states_by_year"][str(y)] == ready["years"][str(y)]["states"]
            and set(oracle["source_contracts"]) == set(pick["sources"]), "FROZEN_ORACLE_READBACK_CLOSURE")
    for rec, state in ((inp, "PASS_INPUT_ONLY"), (oracle, "INDEPENDENT_EXPECTATIONS_COMPUTED"),
                       (readback, "PASS_ALL_REGISTERED_EXPECTATIONS_AND_DEPENDENCIES")):
        require(rec["status"] == state and rec["scope"] == ready["scope"]
                and rec["release_sha256"] == ready["release_sha256"] and rec["effects"] is False
                and rec["original_source_opens"] == rec["production_result_opens"] == 0,
                "PREDECLARED_INPUT_ORACLE_READBACK_BINDING")
    clock_refs = inp["public_reference_checkpoints"]
    originals = authority["base_readset"]["public_reference_pins"]
    require(set(clock_refs) == set(originals) and len(clock_refs) == 3
            and sum(ref["bytes"] for ref in clock_refs.values()) == 301548
            and all(ref == refs["verified_input_v1/"+name] and
                    (ref["bytes"], ref["sha256"]) == (originals[name]["bytes"], originals[name]["sha256"])
                    for name, ref in clock_refs.items()), "FROZEN_REFERENCE_CLOCK_PINS")
    side = c.expected(authority["input_index"])
    carriers = side["source_carriers"]
    require(side["blocking_input_issues"] is False and side["base_clock_inconsistency_rows"] == side["duplicate_native_date_rows"] == 0
            and set(carriers) == {f"1:{i}" for i in range(len(authority["base_readset"]["parts"]))},
            "BASE_CARRIER_NAMESPACE")
    ranges = [[carriers[f"1:{i}"][k] for k in ("start", "rows")] for i in range(len(carriers))]
    require(ranges and ranges[0][0] == 0 and all(n > 0 for _, n in ranges)
            and all(a+n == z for (a,n),(z,_) in zip(ranges,ranges[1:])), "CONTIGUOUS_CARRIER_NAMESPACE")
    yr, chosen = ready["years"][str(y)], pick["years"][str(y)]
    frozen_row, = (r for r in authority["years"] if r["year"] == y)
    phase_counts = {k:f["keys"] for k,f in plan["phase_keys"].items()}
    require((official["bucket"], official["year"]) == (b,y)
            and official["unique_native"] == len(plan["exact_scope"]["native_ids"])
            and phase_counts == {k:p["keys"] for k,p in official["phases"].items()}
            and yr["sample_keys"] == frozen_row["sample_keys"]
            and yr["sample_keys_sha256"] == frozen_row["sample_keys_sha256"]
            and yr["full_key_sha256"] == frozen_row["full_key_sha256"] == official["expected_key_sha256"],
            "OFFICIAL_PHASE_OR_PREDECLARED_SAMPLE_AXIS")
    job = dict(expected_keys=official["expected_keys"], expected_key_sha256=official["expected_key_sha256"],
               oracle_anchor_count=yr["sample_keys"], oracle_anchor_sha256=yr["sample_keys_sha256"],
               microbatches=sum(len(f["microbatches"]) for f in plan["phase_keys"].values()),
               phase_keys=phase_counts)
    summary, profile = kernel.planned_identity(plan, chosen, yr, job, b, y, pick["sources"])
    return dict(home=home, expected=ready_ref, refs=refs, rows=inp["prepared_sample_rows"],
                sample_total=oracle["keys"], ranges=ranges, bucket=b, year=y, summary=summary,
                annual=dict(plan=plan, profile=profile)), clock_refs


def compare_native(c, context, clock_refs, product, bound, ready, codes, artifacts, work, kernel):
    b, y = context["bucket"], context["year"]
    ctx = context["annual"]
    refs = context["refs"]
    expectation_paths = ("verified_input_v1/sample_prefix.parquet", "expected_v1/expected_rows.jsonl.gz",
                         "expected_v1/dependency_nodes.jsonl.gz")
    oracle_bodies = [refs[name] for name in expectation_paths] + list(clock_refs.values())
    require(sum(pin["bytes"] for pin in [*oracle_bodies, *bound[1]]) <= CAP["encoded"],
            "COMBINED_OUTPUT_AND_EXPECTED_BYTE_PREFLIGHT")
    require(len({pin["path"] for pin in [*oracle_bodies, *bound[1], *bound[2]]})
            == len(oracle_bodies)+len(bound[1])+len(bound[2]), "DUPLICATE_RESULT_OR_EXPECTATION_READSET")
    require(shutil.disk_usage(work).free >= 8*2**30 + CAP["output"], "COMPARISON_DISK_RESERVE")
    readset_path = work/"month61_readset.json"
    item = dict(bucket=b, year=y, source="D_NATIVE_ANNUAL_PRODUCT", result_ready=ready)
    readset = dict(status="D_PIPELINE_MONTH61_EXACT_ANNUAL_READSET_V1", stage=STAGE,
                   efficacy=False, years=[item], independent_expected_ready_sha256=context["expected"]["sha256"],
                   expected_files=oracle_bodies, actual_commits=bound[2], actual_files=bound[1],
                   approved_control_pins=artifacts, fixed_tolerance=TOLERANCE, resource_caps=CAP,
                   exact_scope=context["summary"], producer_codes=codes)
    common.exclusive_json(readset_path, readset)
    _, readset_pin = c.read(readset_path)
    base, validator = kernel.engine_for(context)
    validator.H = work/"unused_engine_name"
    # B76's frozen numeric reader receives this invocation's real native controls.
    # No A104 receipt or controller release is synthesized.
    release = dict(batch_axis_code_sha256=codes["axis_sha256"], verifier_sha256=codes["commit_verifier_sha256"],
                   launcher_sha256=codes["checkpoint_launcher_sha256"],
                   runtime_config_sha256=codes["checkpoint_runtime_config_sha256"],
                   checkpoint_schema_version=codes["commit_schema_version"])
    boot = validator.load_b72
    def counted_boot():
        comparator, axis, transferred = boot()
        return comparator, axis, transferred+c.bytes
    validator.load_b72 = counted_boot
    validator.source_controls = lambda controls, _: (
        refs, kernel.build_pins(base, validator, controls, release), {y: context["summary"]}, {y: ctx})
    def approved(_, choice, record, summary, year):
        require(choice == item and record is ctx and summary == context["summary"] and year == y,
                "COMPLETE_READSET_IDENTITY_REQUIRED")
        return product, bound
    validator.approved_product = approved
    destination = work/"independent_comparison"
    with redirect_stdout(sys.stderr):
        code = validator.compare_released(readset_path, readset_pin["sha256"], destination)
    result, result_pin = c.read(destination/"result.json", cap=CAP["output"])
    total = {p["path"]: p for p in [*oracle_bodies, *bound[1], *bound[2]]}
    wanted = {k: p|{"opens":1, "role": "control" if k in {f["path"] for f in bound[2]} else "current_payload"}
              for k,p in total.items()}
    observed = result["real_output_and_oracle_read_events"]
    require(code == 0 and result["status"] == kernel.PASS and result["readset_sha256"] == readset_pin["sha256"]
            and not any(result[k] for k in ("raw_market_opens", "A73_quote_payload_opens", "not_released_results_opened",
                                            "labels_or_effects")) and len(observed) == len(wanted)
            and {e["path"]: e for e in observed} == wanted,
            f"INDEPENDENT_COMPARISON_FAILED_OR_READSET_DRIFT:{result_pin['path']}")
    return result["years"][str(y)], result_pin, readset_pin


def make_receipt(scope, identity, summary, scoped_hashes, versions, row, pins, artifacts):
    b, y = slot_of(scope)
    evidence = {p["path"]:p for p in pins}
    require((row["full_keys"],row["sample_keys"]) == (summary["full_keys"],summary["sample_keys"])
            and len(pins) == len(evidence), "INDEPENDENT_COUNTS_OR_REPEATED_PIN")
    return common.receipt(scope, identity, dict(family="MONTH61", stage=STAGE, efficacy_authorized=False,
                          bucket=b, year=y, full_key_sha256=summary["full_sha"], sample_key_sha256=summary["sample_sha"],
                          **scoped_hashes),
                          coverage("full", row["full_keys"], summary["full_keys"], row["differences"]["structure"]),
                          coverage("prespecified_sample", row["sample_keys"], summary["sample_keys"], row["differences"]["sample"]),
                          versions, pins, artifacts,
                          dict(mode="tolerance", passed=True, **TOLERANCE, max_abs_error=row["max_abs_error"]),
                          ["Exact annual committed key and dependency structure",
                           "Only preregistered value/status samples independently compared",
                           "Calculation correctness only"])


def native_annual(scope, policy_path, digest, out, entry_pin, inventory_pin):
    # Keep validation on the scheduler's settled native attempt. No process is launched here.
    identity, receipt_path = common.scheduler_context(scope, digest)
    require(receipt_path is not None and os.environ["PIPELINE_RUN_MODE"] == "fresh", "ANNUAL_SCHEDULER_FRESH_ONLY")
    require(receipt_path.parent.name == f'check-{int(os.environ["PIPELINE_ATTEMPT"]):03d}',
            "ANNUAL_CHECK_ATTEMPT_BINDING")
    require(policy_path.is_relative_to(ADAPTERS) and policy_path.suffix == ".json"
            and policy_path == policy_path.resolve() and HEX.fullmatch(digest), "ADOPTED_D_POLICY_PATH")
    require(out == ADAPTERS/"runs"/scope and out == out.resolve(), "EXACT_D_ANNUAL_OUTPUT_ROOT")
    require(HEX.fullmatch(entry_pin) and HEX.fullmatch(inventory_pin), "PRODUCER_CODE_PINS")
    c = Controls()
    exit_path = scheduler_exit(receipt_path, scope, identity)
    producer = load_producer(entry_pin, inventory_pin)
    meter = {"enabled": True, "bytes": 0}
    cache_prefix = receipt_path.parent/"unused_bytecode_cache"
    require(sys.dont_write_bytecode and not cache_prefix.exists(), "FRESH_SOURCE_ONLY_PREFLIGHT")
    def watch(event, args):
        if not meter["enabled"] or event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).absolute()
        if path.is_relative_to(cache_prefix):
            require(not path.exists() and not (args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT)),
                    "UNEXPECTED_PREFLIGHT_BYTECODE")
            return
        if path.is_relative_to(PROJECT):
            require(path.suffix in {".json",".py",".md"} and not (args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT))
                    and not any(p.startswith("dependency_windows") for p in path.parts),
                    "D_MONTHLY_PREFLIGHT_METADATA_ONLY")
            meter["bytes"] += path.stat().st_size
            require(meter["bytes"] <= CAP["control"], "D_METADATA_PREFLIGHT_CAP")
    sys.addaudithook(watch)
    previous_prefix = sys.pycache_prefix
    sys.pycache_prefix = str(cache_prefix)
    try:
        policy_ref, policy = producer.config(policy_path, digest, execution=True)
        b, y = slot_of(scope)
        _, runner, official, prepared, selected = producer.month_controls(policy, b, y, execution=True)
    finally:
        meter["enabled"] = False
        sys.pycache_prefix = previous_prefix
    c.bytes += meter["bytes"]
    plan, plan_pin = c.read(out/"plan.json", cap=8*MIB)
    exact = plan["exact_scope"]
    require((exact["bucket"], exact["year"]) == (b,y), "NATIVE_PLAN_ANNUAL_SCOPE")
    ready, note, native_pins = bind_native(c, out, scope, policy_ref, selected["expected_ready"], prepared, plan_pin, exit_path)
    kernel = load_source("_pipeline_month61_b108", B108, B108_SHA)
    ctx, clock_refs = expected_context(c, kernel, plan, official, prepared, selected)
    require(ready["key_count"] == ctx["summary"]["full_keys"] and note["scope_key_sha256"] == ctx["summary"]["full_sha"],
            "PRODUCER_AND_EXPECTED_FULL_SCOPE")
    codes = dict(commit_schema_version=runner.COMMIT_VERSION, commit_verifier_sha256=runner.VERIFIER_SHA,
                 checkpoint_launcher_sha256=runner.LAUNCHER_SHA, checkpoint_runtime_config_sha256=runner.RUNTIME_SHA)
    require(all(note["checkpoint_validation_versions"][k] == v for k,v in codes.items())
            and note["runtime_config_sha256"] == runner.RUNTIME_SHA, "ACTUAL_A92_BUILD")
    product, bound = inspect_product(c, out, plan, ready["commits"], note["identity"],
                                     note["checkpoint_validation_versions"])
    product["pid"] = note["pid"]
    pins = [*native_pins, plan_pin, policy_ref, prepared, selected["expected_ready"], selected["oracle_scope"]]
    codes["axis_sha256"] = runner.AXIS_CODE_SHA
    row, result_pin, readset_pin = compare_native(c, ctx, clock_refs, product, bound, native_pins[0],
                                                   codes, pins, receipt_path.parent, kernel)
    doc = make_receipt(scope, identity, ctx["summary"], dict(readset_sha256=readset_pin["sha256"],
                       expected_ready_sha256=selected["expected_ready"]["sha256"], policy_sha256=digest),
                       codes|dict(b108=B108_SHA,producer=entry_pin,producer_inventory=inventory_pin), row,
                       [*pins, *bound[2], result_pin, readset_pin], [native_pins[0], *bound[2]])
    common.exclusive_json(receipt_path, doc)
    return doc


def archive_annual(scope, index, digest, acceptance_path, acceptance_digest, out):
    """Only recheck a genuinely adopted, already complete A104 annual result."""
    b,y = slot_of(scope)
    require(index.parent == acceptance_path.parent == CTL and out.parent == HERE/"runs"
            and out == out.resolve() and not out.exists(), "ARCHIVE_READ_ONLY_SCOPE")
    agreement_raw, agreement_ref = common.file_bytes(acceptance_path, MIB, acceptance_digest)
    agreement = json.loads(agreement_raw)
    slot = b,y
    label = f"{b:02}_{y}"
    require(agreement["status"] == "ACCEPTED_COMPLETE_YEAR_STRUCTURE_AND_PRESPECIFIED_ARITHMETIC_ONLY"
            and agreement["effects"] is False and agreement["all_keys_independent_arithmetic"] is False
            and label in agreement["jobs"], "GENUINELY_ACCEPTED_ARCHIVE_YEAR_REQUIRED")
    accepted = agreement["jobs"][label]
    require((accepted["bucket"], accepted["year"]) == slot, "ARCHIVE_ACCEPTANCE_YEAR")
    previous = json.loads(common.pinned(accepted["comparison"], MIB))
    bridge = load_source("_pipeline_month61_b121", common.B121, common.B121_SHA)
    handoff = bridge.original()
    controls = handoff.Controls()
    index_ref, wave, jobs, program, plan = bridge.load_policy(controls, handoff, index, digest)
    bridge.connect(handoff, program, plan, jobs)
    product_root, _ = handoff.expected_paths(wave["archive"], slot)
    ticket_path = product_root/"comparison_ticket.json"
    ticket, ticket_pin = handoff.parse_ticket(controls, ticket_path, index_ref, wave["comparison"], slot,
                                             wave["bucket_independent_expected_ready"][str(b)], wave["archive"])
    job = jobs[slot]
    require(handoff.receipt_verified(previous, 0, ticket_pin["sha256"], y, job) and
            (accepted["keys"], accepted["samples"]) == (job["expected_keys"], job["oracle_anchor_count"]),
            "OLD_TICKET_ACCEPTED_SCOPE")
    require(shutil.disk_usage(out.parent).free >= 8*2**30 + CAP["output"], "COMPARISON_DISK_RESERVE")
    out.mkdir()
    engine = handoff.engine(controls, ticket, ticket_pin, slot, job, wave["archive"], out)
    with redirect_stdout(sys.stderr):
        code = engine.compare(ticket_path, ticket_pin["sha256"])
    actual, result_pin = common.file_bytes(engine.output_location(b,y,ticket_pin["sha256"])/"result.json", MIB)
    result = json.loads(actual)
    require(handoff.receipt_verified(result, code, ticket_pin["sha256"], y, job), "ARCHIVE_NUMERICAL_COMPARISON")
    common.checked_replay_events(result, previous)
    ready = ticket["years"][0]["result_ready"]
    summary = dict(full_keys=job["expected_keys"], sample_keys=job["oracle_anchor_count"],
                   full_sha=job["expected_key_sha256"], sample_sha=job["oracle_anchor_sha256"])
    identity = sha256(json.dumps([scope,digest,acceptance_digest,ticket_pin["sha256"]]).encode()).hexdigest()
    doc = make_receipt(scope, identity, summary, dict(archive_only=True, readset_sha256=ticket_pin["sha256"],
                       expected_ready_sha256=ticket["independent_expected_ready_sha256"]),
                       dict(b121=common.B121_SHA,b108=B108_SHA), result["years"][str(y)],
                       [index_ref,agreement_ref,ticket_pin,accepted["comparison"],result_pin,ready,*ticket["commits"]],
                       [ready,*ticket["commits"]])
    common.exclusive_json(out/"verification.json", doc)
    return doc


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode",required=True)
    annual = modes.add_parser("annual")
    annual.add_argument("scope")
    annual.add_argument("policy",type=Path)
    annual.add_argument("digest")
    annual.add_argument("output",type=Path)
    annual.add_argument("producer_sha256")
    annual.add_argument("inventory_sha256")
    archive = modes.add_parser("archive")
    archive.add_argument("scope")
    archive.add_argument("index",type=Path)
    archive.add_argument("digest")
    archive.add_argument("acceptance",type=Path)
    archive.add_argument("acceptance_sha256")
    archive.add_argument("output",type=Path)
    args = parser.parse_args()
    try:
        slot_of(args.scope)
        require(not sys.flags.optimize, "NO_OPTIMIZED_VALIDATION")
        for name in ("OMP_NUM_THREADS","OPENBLAS_NUM_THREADS","MKL_NUM_THREADS","ARROW_NUM_THREADS"):
            os.environ[name] = "2"
        print(json.dumps(dict(event="MONTH61_CHECK_START", pid=os.getpid(), scope=args.scope)), file=sys.stderr, flush=True)
        if args.mode == "annual":
            result = native_annual(args.scope,args.policy,args.digest,args.output,args.producer_sha256,args.inventory_sha256)
        else:
            require(not any(k.startswith("PIPELINE_") for k in os.environ), "ARCHIVE_STANDALONE_ONLY")
            result = archive_annual(args.scope,args.index,args.digest,args.acceptance,args.acceptance_sha256,args.output)
        print(json.dumps(result,ensure_ascii=False,sort_keys=True,allow_nan=False))
    except (ValueError, TypeError, KeyError, OSError, RuntimeError, sqlite3.Error) as err:
        print(json.dumps(dict(status="failed", scope=args.scope, reason=str(err)),ensure_ascii=False),flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
