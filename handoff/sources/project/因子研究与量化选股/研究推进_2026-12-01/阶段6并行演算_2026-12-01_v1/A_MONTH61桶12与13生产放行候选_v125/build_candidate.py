"""Fill the frozen A122 control templates using the accepted B145 pins."""

import hashlib
import json
import os
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[3]
CTL = PROJECT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
A122 = HERE.parent / "A_MONTH61桶12与13公开波次准备_v122"
CANDIDATES = HERE / "candidate_controls"
BLOCKED = {".parquet", ".arrow", ".npz", ".gz", ".zip", ".zst", ".csv"}


def audit(event, args):
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).absolute()
        assert path.suffix not in BLOCKED and path.name not in {
            "dependency_windows.json", "production_result.json", "comparison_ticket.json"
        }, path
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
            assert path.is_relative_to(HERE) and path.parent.resolve().is_relative_to(HERE), path
    if event in {"subprocess.Popen", "os.system", "os.exec", "os.posix_spawn"}:
        raise AssertionError(event)


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}


def load(path, expected=None):
    raw = path.read_bytes()
    if expected is not None:
        assert len(raw) == expected["bytes"] and hashlib.sha256(raw).hexdigest() == expected["sha256"], path
    return json.loads(raw)


def save(path, data):
    with path.open("x") as stream:
        stream.write(json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n")
    return pin(path)


def main():
    sys.addaudithook(audit)
    roots = {
        "current_independent_ready_acceptance": CTL / "B145月度61桶12与13事前独立预期中控限定验收_v1.json",
        "independent_oracle_release_index": CTL / "B141月度61桶12与13事前独立预期串行放行索引_v1.json",
        "independent_public_scope_acceptance": CTL / "B141月度61桶12与13公开范围中控独立验收_v1.json",
        "previous_wave_full_acceptance": CTL / "A116_B140月度61桶10与11完整波中控限定验收_v1.json",
        "production_public_scope_acceptance": CTL / "A122月度61桶12与13公开计划中控独立验收_v1.json",
    }
    root_pins = {key: pin(path) for key, path in roots.items()}
    required_hashes = {
        "current_independent_ready_acceptance": "753581d1fc8ebef9ff58ffd1625676922e28cd8cbcdbc8bca39f7fe51c32b532",
        "independent_public_scope_acceptance": "de36cd66c26121c1089100d8ff4699af0cebc82d409efa53dc9ea647f5110ffc",
        "previous_wave_full_acceptance": "6bdaf9c3322f2a93cf5a37a578740da1977a3fef403260f69b74a80c2653c2c5",
        "production_public_scope_acceptance": "1de3f255c279b259cc9909751c2374264dd1b2c2663f69443e55f660f2b0a6f9",
    }
    assert all(root_pins[key]["sha256"] == digest for key, digest in required_hashes.items())
    accepted = load(roots["current_independent_ready_acceptance"], root_pins["current_independent_ready_acceptance"])
    assert accepted["status"] == "ACCEPTED_TWO_BUCKET_32_YEAR_PRESPECIFIED_EXPECTATIONS_ONLY"
    assert (accepted["formal_structure_keys"], accepted["keys"], accepted["effects"]) == (811849, 46848, False)
    oracle = load(roots["independent_oracle_release_index"], root_pins["independent_oracle_release_index"])
    assert oracle["prior_wave_full_acceptance"] == root_pins["previous_wave_full_acceptance"]
    assert oracle["public_scope_root_acceptance"] == root_pins["independent_public_scope_acceptance"]
    assert oracle["effects"] is oracle["production_released"] is False
    expected_release = {}
    bucket_years = {}
    for ref in oracle["releases"]:
        release = load(Path(ref["path"]), ref)
        b = str(release["bucket"])
        ready = load(Path(accepted["ready"][b]["path"]), accepted["ready"][b])
        receipt = load(Path(accepted["inputs"][b]["path"]), accepted["inputs"][b])
        assert ready["status"] == "EXPECTED_READY" and receipt["status"] == "PASS_INPUT_ONLY"
        assert str(ready["bucket"]) == b and b not in expected_release
        assert ready["scope"] == receipt["scope"] == release["scope"]
        assert ready["release_sha256"] == receipt["release_sha256"] == ref["sha256"]
        assert not ready["pending_overlay_years"] and ready["effects"] is receipt["effects"] is False
        expected_release[b] = ref
        bucket_years[b] = ready["years"]
    assert set(expected_release) == set(accepted["ready"]) == set(accepted["inputs"]) == {"12", "13"}

    plan_ready = pin(A122 / "PLAN_READY.json")
    assert plan_ready["sha256"] == "38b102296298d723cb329eb1150468882cefbdc04e3f6b6b254f135cef7cfbb6"
    manifest_ref = load(Path(plan_ready["path"]), plan_ready)["manifest"]
    a122_manifest = load(Path(manifest_ref["path"]), manifest_ref)
    a122_files = {entry["path"]: entry for entry in a122_manifest["files"]}
    budget_path = A122 / "annual_binding_and_budget.json"
    budget = load(budget_path, a122_files[str(budget_path)])
    index_path = Path(budget["candidate_root_index_path"])
    policy_path = Path(budget["candidate_comparison_policy_path"])
    index = load(A122 / "root_index_template.json", budget["templates"]["root"])
    policy = load(A122 / "comparison_policy_template.json", budget["templates"]["comparison"])
    limit = budget["production_limits"]
    assert (limit["process_limit"], limit["rss_cap"], limit["threads_per_process"], limit["year_output_cap"],
            limit["reserve_disk"]) == (2, 2**31, 2, 64*2**20, 8*2**30)
    assert (policy["production_parallel"], policy["max_parallel_comparators"]) == (2, 1)
    planned = {(row["bucket"], row["year"]): row for row in budget["jobs"]}
    assert len(planned) == len(budget["jobs"]) == len(index["releases"]) == 32
    assert set(planned) == {(b, y) for b in (12, 13) for y in range(2010, 2026)}
    assert sum(row["no_obs_keys_in_A97"] for row in planned.values()) == 61
    assert sum(row["formal_keys"] for row in planned.values()) == index["keys"] == 811849
    assert sum(row["sample_keys"] for row in planned.values()) == index["samples"] == 46848
    CANDIDATES.mkdir()
    members = []
    releases = []
    for template in index["releases"]:
        job = planned[template["bucket"], template["year"]]
        b = str(job["bucket"])
        actual = bucket_years[b][str(job["year"])]
        assert (actual["full_keys"], actual["full_key_sha256"], actual["sample_keys"],
                actual["sample_keys_sha256"]) == (job["formal_keys"], job["full_key_sha256"],
                                                  job["sample_keys"], job["sample_key_sha256"])
        assert template["keys"] == job["formal_keys"]
        path = Path(job["annual_release_target"])
        assert str(path) == template["path"] and path.parent == CTL and not path.exists()
        item = job["release_template"].copy()
        assert item["real_factor_execution_released"] is False
        item.update(real_factor_execution_released=True, efficacy_started=False, stop_before_efficacy=True,
                    independent_expectations_path=accepted["ready"][b]["path"],
                    independent_expectations_sha256=accepted["ready"][b]["sha256"],
                    independent_input_acceptance_sha256=accepted["inputs"][b]["sha256"],
                    independent_numeric_samples=actual["sample_keys"])
        ref = save(CANDIDATES / path.name, item)
        releases.append(template | {"sha256": ref["sha256"], "bytes": ref["bytes"]})
        members.append({"role": "annual_release", "bucket": job["bucket"], "year": job["year"],
                        "candidate": ref, "controller_target": str(path)})

    assert index_path.parent == policy_path.parent == CTL and not index_path.exists() and not policy_path.exists()
    policy.update(status=policy.pop("intended_runtime_status"), expected_ready=accepted["ready"])
    policy_ref = save(CANDIDATES / policy_path.name, policy)
    controller_policy = policy_ref | {"path": str(policy_path)}
    members.append({"role": "comparison_policy", "candidate": policy_ref, "controller_target": str(policy_path)})
    index.pop("template_status")
    index.update(status=index.pop("intended_index_status"), releases=releases, adoption_basis=root_pins,
                 bucket_independent_expected_ready=accepted["ready"],
                 bucket_independent_input_acceptance=accepted["inputs"],
                 bucket_independent_oracle_release=expected_release)
    index["comparison"].update(automatic_numeric_comparison_authorized=True, wave_policy=controller_policy)
    index_ref = save(CANDIDATES / index_path.name, index)
    controller_index = index_ref | {"path": str(index_path)}
    members.append({"role": "wave_index", "candidate": index_ref, "controller_target": str(index_path)})
    publication = save(HERE / "candidate_publication_map.json", {
        "status": "CANDIDATE_ONLY_NO_CONTROLLER_ISSUANCE", "buckets": [12, 13], "window": [2010, 2025],
        "annual_releases": 32, "members": members, "current_bindings": root_pins,
        "controller_writes": 0, "effects": False, "expected_formal_keys": 811849, "expected_samples": 46848,
        "production_started": False, "quote_and_expected_value_body_reads": 0, "retained_no_history_keys": 61,
    })
    argv = [sys.executable, "-B", "-u"]
    wave_entry = str(Path(index["A104_manifest"]["path"]).with_name("wave_run.py"))
    index_args = ["--index", str(index_path), "--index-sha256", index_ref["sha256"]]
    cli = save(HERE / "controller_adoption_commands.json", {
        "status": "CANDIDATE_COMMANDS_ONLY_PENDING_CONTROLLER_DECISION",
        "cwd": str(PROJECT), "adoption_basis": root_pins, "publication_sequence_roles": [
            "annual_release", "comparison_policy", "wave_index"
        ],
        "publication_semantics": "Verify all candidate size and SHA pins and publish exact bytes; put the root index last.",
        "publish_map": publication, "controller_index": controller_index, "controller_comparison_policy": controller_policy,
        "candidate_preflight": [*argv, str(HERE / "candidate_preflight.py"), "candidate"],
        "after_adoption_both_native_validators_read_only": [*argv, str(HERE / "candidate_preflight.py"), "published"],
        "after_adoption_A104_native_check": [*argv, wave_entry, "check", *index_args],
        "actual_production_cli_after_separate_controller_issuance": [*argv, wave_entry, "run", *index_args],
        "effect_authorized": False, "production_started": False,
    })
    assert all(not Path(row["controller_target"]).exists() for row in members)
    print(json.dumps({"index": controller_index, "policy": controller_policy, "map": publication,
                      "cli": cli, "count": len(members), "pid": os.getpid()}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
