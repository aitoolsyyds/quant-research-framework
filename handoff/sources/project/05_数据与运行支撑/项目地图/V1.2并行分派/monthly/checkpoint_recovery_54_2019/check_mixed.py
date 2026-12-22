"""Run the original full B72 audit through two independently bound owners."""
from collections import Counter
from datetime import datetime
import json
from pathlib import Path
import sys
import time
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
import audit as frozen

frozen.HERE = HERE
TAGS = set(frozen.TAGS)
TABLES = {"atoms", "derived", "dictionaries", "facts", "graphs", "paths", "states"}


def inventory(root, claims, authorized):
    """Bind exact original absolute pins, without generating replacement commits."""
    commits, members, coordinates = {}, {}, {}
    for tag, ref in claims.items():
        directory = root / "baseline" / tag
        frozen.need(Path(ref["path"]) == directory / "commit.json", "EXACT_SINGLE_OWNER_PER_COMMIT")
        commit = frozen.checked(ref)
        frozen.need(commit["part"] == tag and set(commit["files"]) == TABLES
                    and {p.name for p in directory.iterdir()} ==
                        {"commit.json", *(f"{table}.parquet" for table in TABLES)},
                    "COMPLETE_PER_PART_FILE_INVENTORY")
        commits[tag] = commit
        for kind, value in commit["files"].items():
            path = directory / f"{kind}.parquet"
            frozen.need(path == Path(value["path"]) == path.resolve() and path not in members,
                        "EXACT_SINGLE_OWNER_PER_TABLE")
            members[path] = value
        for sidecar in commit["coordinate_pins"]:
            path = Path(sidecar["path"])
            frozen.need(path == path.resolve() and path.suffix == ".parquet"
                        and path.parent == root / "native_coordinates", "EXACT_SIDECAR_ROOT")
            frozen.need(members.setdefault(path, sidecar) == sidecar, "SIDECAR_PIN_CHANGED")
            marker = path.with_suffix(".json")
            frozen.need(frozen.doc(marker) == sidecar, "EXACT_SIDECAR_MARKER")
            members[marker] = frozen.pin(marker)
            frozen.need(coordinates.setdefault(int(path.stem), sidecar) == sidecar, "SIDECAR_NATIVE_CHANGED")
    binary = {p: ref for p, ref in members.items() if p.suffix == ".parquet"}
    if authorized is not None:
        frozen.need(binary == {Path(ref["path"]): ref for ref in authorized}, "UNCHANGED_OLD_PARQUET_READSET")
    else:
        frozen.need(set(members) == {p for p in root.rglob("*") if p.suffix == ".parquet"}
                    | {p for p in (root / "native_coordinates").glob("*.json")},
                    "NO_EXTRA_CANDIDATE_PARQUET_OR_SIDECAR")
    for path, ref in binary.items():
        frozen.need(path.stat().st_size == ref["bytes"], "PINNED_BODY_SIZE")
    frozen.ALLOW_BODY.update(binary)
    return commits, members, coordinates


def validate_owners(retained, calculated, all_tags):
    frozen.need(not retained.keys() & calculated.keys(), "DUPLICATE_PART_OWNER")
    frozen.need(set(calculated) == TAGS and set(retained) | set(calculated) == all_tags,
                "INCOMPLETE_OR_UNEXPECTED_PART_OWNER")


class MixedReader:
    """Dispatch the frozen comparator to each part's original owning root."""
    def __init__(self, identity, branches, ownership):
        self.identity = identity
        self.branches = branches
        self.ownership = ownership

    def check_all_used(self):
        for branch in self.branches.values():
            branch.check_all_used()


def main():
    first_attempt, attempt, label = sys.argv[1:]
    work = HERE / label
    compute = HERE / attempt
    frozen.need(work.parent == compute.parent == HERE and compute.is_dir() and not work.exists(),
                "NEW_PRIVATE_COMPARISON")
    work.mkdir()
    sys.addaudithook(frozen.audit)
    began = time.monotonic()
    started = datetime.now().astimezone().isoformat()
    try:
        case = frozen.load_case()
        annual, controls, first, _, _, policy, choose, job, plan, prepared, provenance = frozen.load_originals(case)
        output = compute / "new_output"
        result_ref = frozen.pin(output / "CANDIDATE_OUTPUT.json")
        result = frozen.checked(result_ref)
        exit_pin = frozen.pin(HERE / f"{attempt}.exit.json")
        native = frozen.checked(exit_pin)
        compute_launch = frozen.doc(compute / "STARTED.json")
        invoke = frozen.checked(result["invocation"])
        frozen.need(native["exit"] == 0 and native["reason"] is None
                    and native["pid"] == compute_launch["pid"] == invoke["pid"] and len(native["group_rss_samples"]) > 1
                    and max(native["peak_group_rss_sampled"], invoke["peak_rss_bytes"]) < 2 << 30
                    and compute_launch["result_dir"] == str(output)
                    and compute_launch["candidate_dispatch"] == result["candidate_dispatch"]
                    and native["command"] == [sys.executable, "-B", "-u", str(HERE / "compute.py"), attempt]
                    and result["status"] == "PRIVATE_A92_TWO_BLOCKS_COMPUTED"
                    and result["source_plan"] == case["plan"] and result["input_manifest"] == prepared
                    and result["nonce"] == attempt and result["new_keys"] == frozen.NEW_KEYS
                    and result["formal_credit_delta"] == 0, "ACTUAL_PRIVATE_COMPUTE_EXIT_AND_BINDING")
        retained_claims = case["parts"]
        frozen.need({r["path"]: r for r in result["original_commits"]}
                    == {r["path"]: r for r in retained_claims.values()}, "ORIGINAL_COMMIT_HANDOFF_PIN_DRIFT")
        new_claims = {Path(ref["path"]).parent.name: ref for ref in result["new_commits"]}
        frozen.need(len(new_claims) == len(result["new_commits"]), "DUPLICATE_NEW_COMMIT_PIN")
        all_tags = {f"{phase}_{node['sequence']:02d}"
                    for phase, group in plan["phase_keys"].items() for node in group["microbatches"]}
        validate_owners(retained_claims, new_claims, all_tags)
        duplicate_rejection = frozen.switched_failure(
            lambda: validate_owners(retained_claims | {"H2_07": new_claims["H2_07"]}, new_claims, all_tags),
            "DUPLICATE_PART_OWNER")
        incomplete_rejection = frozen.switched_failure(
            lambda: validate_owners(retained_claims, {"H2_07": new_claims["H2_07"]}, all_tags),
            "INCOMPLETE_OR_UNEXPECTED_PART_OWNER")
        # Single-owner admission remains exactly as in the original B wrapper.
        check_ref = policy["code"]["check"]
        check = controls.module("_mixed_original_b_entry", Path(check_ref["path"]), check_ref)
        original_single_owner_rejections = {}
        for root, claims in ((frozen.OUT, retained_claims), (output, new_claims)):
            original_single_owner_rejections[str(root)] = frozen.switched_failure(
                lambda: check.inspect_product(check.Controls(), root, plan, list(claims.values()),
                                              result["calculation_identity"], {}),
                "FULL_COMMITTED_PART_SET")
        retained, old_members, old_coords = inventory(frozen.OUT, retained_claims, case["wire_verified_files"])
        new, new_members, new_coords = inventory(output, new_claims, None)
        replay_exit = frozen.pin(HERE / f"{first_attempt}.exit.json")
        first_native = frozen.checked(replay_exit)
        first_launch = frozen.doc(HERE / first_attempt / "STARTED.json")
        first_result = frozen.doc(HERE / first_attempt / "new_output" / "CANDIDATE_OUTPUT.json")
        first_invocation = frozen.checked(first_result["invocation"])
        frozen.need(first_attempt != attempt and first_native["exit"] == 0 and first_native["reason"] is None
                    and first_native["pid"] == first_launch["pid"] == first_invocation["pid"]
                    and first_native["command"] == [sys.executable, "-B", "-u", str(HERE / "compute.py"), first_attempt]
                    and first_result["source_plan"] == case["plan"]
                    and first_result["input_manifest"] == prepared
                    and first_result["nonce"] == first_attempt
                    and first_result["new_keys"] == frozen.NEW_KEYS
                    and first_result["calculation_identity"] == result["calculation_identity"]
                    and first_launch["authorized_native_groups"] == compute_launch["authorized_native_groups"]
                    and max(first_native["peak_group_rss_sampled"], first_invocation["peak_rss_bytes"]) < 2 << 30,
                    "ACTUAL_FIRST_PRIVATE_COMPUTE_EXIT_AND_BINDING")
        first_claims = {Path(ref["path"]).parent.name: ref for ref in first_result["new_commits"]}
        prior_commits, _, _ = inventory(HERE / first_attempt / "new_output", first_claims, None)
        frozen.need(prior_commits.keys() == new.keys(), "REPLAY_PART_MEMBERS")
        replay_match = {}
        for tag, value in new.items():
            prior = prior_commits[tag]
            fields = ("keys", "plain_sha256", "key_sha256", "states", "identity")
            frozen.need(all(value[f] == prior[f] for f in fields)
                        and {k: (r["bytes"], r["sha256"]) for k, r in value["files"].items()} ==
                            {k: (r["bytes"], r["sha256"]) for k, r in prior["files"].items()}
                        and [(r["bytes"], r["sha256"]) for r in value["coordinate_pins"]] ==
                            [(r["bytes"], r["sha256"]) for r in prior["coordinate_pins"]],
                        "REPEATED_PHYSICAL_AND_LOGICAL_OUTPUT_CHANGED")
            replay_pairs = list(zip(value["coordinate_pins"], prior["coordinate_pins"], strict=True))
            replay_pairs.extend((ref, prior["files"][kind]) for kind, ref in value["files"].items())
            for a, b in replay_pairs:
                frozen.need(frozen.read(a["path"], a) == frozen.read(b["path"], b),
                            "ACTUAL_REPLAY_PARQUET_BODY_CHANGED")
            replay_match[tag] = {f: value[f] for f in fields} | {"identical_parquet_bodies": len(replay_pairs)}

        common_native = set(old_coords) & set(new_coords)
        for native_id in common_native:
            frozen.need(all(old_coords[native_id][f] == new_coords[native_id][f] for f in ("bytes", "sha256")),
                        "COORDINATE_BYTES_BETWEEN_OWNERS_DRIFT")
        frozen.need({value["identity"] for value in [*retained.values(), *new.values()]} ==
                    {result["calculation_identity"]}, "COMMON_A92_CALCULATION_IDENTITY")
        first.ORACLE_HOME = Path(choose["oracle_scope"]["path"]).parent
        first.PROOF_STATUS = "OWNED_EXACT_B101_ORDINARY_BUCKET_CALCULATION_CHECK_ONLY"
        context_function = first.owned_context(check, check_ref)
        kernel = check.load_source("_mixed_frozen_b108", check.B108, check.B108_SHA)
        context, clocks = context_function(check.Controls(), kernel, plan, job, prepared, choose)
        _, validator = kernel.engine_for(context)
        cross, axis, bootstrap_bytes = validator.load_b72()
        control = axis.Control()
        geometry = cross.prepared_geometry(control)
        modules = cross.bootstrap(control)
        comparator, base, b66, core, _, public_models = modules
        cross.pa.set_cpu_count(2)
        cross.pa.set_io_thread_count(2)
        budget = comparator.OutputReadBudget(validator.CAPS["encoded"], validator.CAPS["arrow"],
                                             frozen.CAP, frozen.peak)
        profile = context["annual"]["profile"]
        profile["full"] = set(axis.key_array(profile["membership"], plan["exact_scope"]["source_ids"]))
        expectation_bodies = [context["refs"][ref] for ref in
                              ("verified_input_v1/sample_prefix.parquet", "expected_v1/expected_rows.jsonl.gz",
                               "expected_v1/dependency_nodes.jsonl.gz")]
        frozen.ALLOW_BODY.update(Path(ref["path"]) for ref in [*expectation_bodies, *clocks.values()])
        contracts, receipt, expected, nodes, index = validator.load_expectations(
            control, budget, context["refs"], {str(frozen.YEAR): profile}, core)

        def public_read(path, ref, role="control"):
            if role == "public":
                frozen.need(clocks[path.name] == ref, "FROZEN_PUBLIC_REFERENCE")
                return budget.get(path, ref, "current_payload")
            return control.get(path, ref)

        models = public_models(SimpleNamespace(get=public_read), receipt)
        frozen.need(all(models[0][a["observation_endpoint"]].isoformat() == a["baseline_B53_at"]
                        for a in profile["axes"].values()), "ORIGINAL_PUBLIC_CLOCK_REF_BINDING")
        identity = result["calculation_identity"]
        branches = {
            "retained": cross.ScopedBranch(frozen.OUT, identity, list(old_members.values()),
                                           list(retained_claims.values()), budget, len(retained_claims)),
            "candidate": cross.ScopedBranch(output, identity, list(new_members.values()),
                                            list(new_claims.values()), budget, len(new_claims)),
        }
        ownership = {**dict.fromkeys(retained, "retained"), **dict.fromkeys(new, "candidate")}
        mixed = MixedReader(identity, branches, ownership)
        original_decoder = comparator.decode_bound
        leaf_clock = base.LeafClock
        seen_duplicates = []
        full_owner_stream = {}
        new_sample_counts = Counter()

        def dispatch_decode(owners, profile_name, phase, node, keys, b66_, codec, geometry_, sidecars):
            part = f"{phase}_{node['sequence']:02d}"
            holder = owners.ownership[part]
            branch = owners.branches[holder]
            actual, rows = original_decoder(branch, profile_name, phase, node, keys, b66_, codec, geometry_, sidecars)
            proven = retained[part] if holder == "retained" else new[part]
            frozen.need(actual == proven and part not in full_owner_stream, "EXACT_INDEPENDENT_COMMIT_OWNER")
            full_owner_stream[part] = {"owner": holder, "path": str(branch.root),
                                       "plain_sha256": actual["plain_sha256"], "keys": actual["keys"]}
            if holder == "candidate":
                new_sample_counts[part] = len(keys & profile["sample"])
            return actual, rows

        class CoordinateOwners(leaf_clock):
            """Share identical validated sidecars for overlapping native histories."""
            def __init__(self, *args):
                super().__init__(*args)
                self.added = {}

            def add(self, coordinate_rows, native_id, cap):
                if native_id in self.added:
                    first_rows, first_cap = self.added[native_id]
                    frozen.need(native_id in common_native and first_cap == cap and first_rows == coordinate_rows,
                                "DUPLICATE_NATIVE_MUST_HAVE_IDENTICAL_ROWS_AND_CAP")
                    seen_duplicates.append(native_id)
                    return
                super().add(coordinate_rows, native_id, cap)
                self.added[native_id] = coordinate_rows, cap

        comparator.decode_bound = dispatch_decode
        base.LeafClock = CoordinateOwners
        build = {
            "commit_schema_version": "A80_BUCKET_YEAR_MICROBATCH_CHECKPOINT_V1",
            "commit_verifier_sha256": policy["code"]["guard"]["sha256"],
            "checkpoint_launcher_sha256": policy["code"]["launcher"]["sha256"],
            "checkpoint_runtime_config_sha256": policy["code"]["runtime"]["sha256"],
        }
        report = cross.audit_batch(frozen.YEAR, plan, mixed, models, geometry, contracts,
                                   expected, nodes, index, modules, build, profile)
        frozen.need(report["full_keys"] == frozen.FULL_KEYS and report["numerical_keys"] == frozen.SAMPLES
                    and len(report["part_receipts"]) == 16 and set(full_owner_stream) == all_tags
                    and set(seen_duplicates) == common_native and len(seen_duplicates) == len(common_native),
                    "FULL_ORIGINAL_B_CARDINALITIES_AND_COORDINATE_OVERLAP")
        expected_events = {p["path"]: p | {"opens": 1, "role": "current_payload"}
                           for p in [*old_members.values(), *new_members.values(), *clocks.values(),
                                     *expectation_bodies]}
        expected_events.update({p["path"]: p | {"opens": 1, "role": "control"}
                                for p in [*retained_claims.values(), *new_claims.values()]})
        frozen.need(len(expected_events) == len(budget.events) and expected_events ==
                    {e["path"]: e for e in budget.events}, "EXACT_MIXED_B_READSET_SINGLE_BUFFER")
        frozen.need(report["all_states"] == dict(sum((Counter(c["states"]) for c in
                    [*retained.values(), *new.values()]), Counter())), "FULL_REPORTED_STATE_CLOSURE")
        differences = report["structural_differences"] or report["independent_sample_differences"]
        frozen.record(work / "MIXED_B_COMPARISON.json", dict(
            status=("FAIL_PRIVATE_MIXED_SOURCE_FULL_B_DIFFERENCES" if differences else
                    "PASS_PRIVATE_MIXED_SOURCE_FULL_B_COMPARISON_CANDIDATE_ONLY"),
            scope=frozen.SID, whole_year=report, original_B_wrapper_single_owner_rejections=original_single_owner_rejections,
            original_plan=case["plan"], expected_sample_axis=context["summary"],
            custody_by_part=full_owner_stream, original_old_commit_count=len(retained), new_part_count=len(new),
            first_private_compute_exit=replay_exit, private_compute_exit=exit_pin, private_compute_output=result_ref,
            sample_keys_in_new_parts=dict(new_sample_counts), coordinate_owner_overlap=sorted(common_native),
            deterministic_two_block_rerun=replay_match, exact_mixed_data_reads=budget.events,
            one_read_budget_counts=dict(budget.counts), bootstrap_control_bytes=bootstrap_bytes,
            negative_tests=[duplicate_rejection, incomplete_rejection],
            official_B_receipt=False, formal_credit_delta=0))
        frozen.need(not differences, "FULL_MIXED_B_DIFFERENCES_RETAINED")
        print(f"PASS candidate full B: {report['full_keys']} structural and {report['numerical_keys']} frozen samples")
    finally:
        frozen.record(work / "RESOURCE.json", dict(
            peak_rss_bytes=frozen.peak(), cap_bytes=frozen.CAP, elapsed_seconds=time.monotonic() - began,
            body_open_counts=dict(frozen.READ_BODY), denied=frozen.DENIED, started_local=started,
            finished_local=datetime.now().astimezone().isoformat()))


if __name__ == "__main__":
    main()
