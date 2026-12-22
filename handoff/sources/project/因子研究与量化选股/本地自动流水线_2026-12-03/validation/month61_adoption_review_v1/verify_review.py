"""Read frozen controls and independent expected rows. Exercise lifecycle in scratch only."""
from collections import Counter
from contextlib import closing, redirect_stdout
import gzip
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
PIPE = HERE.parents[1]
CANDIDATE = PIPE / "month61_first_batch_adoption_v1"
REAL = PIPE / "month61_autonomous_v1/verification_14_2010_v1"
LIVE = PIPE / "runtime/state"
MASK = PIPE.parent / (
    "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/"
    "A_正式月度61网格与列式原型_v66/eligibility_axes.npz"
)
BODIES = {
    REAL / "bucket_14/expected_v1/expected_rows.jsonl.gz",
    REAL / "bucket_14/expected_v1/dependency_nodes.jsonl.gz",
    MASK,
}
CANDIDATE_SHA = "ebb807c13d74bc76346ff7f36cd0d34b906d551ff0c4652692c0f155e5c2c869"
PROOF_SHA = "cce9b5433187a9f214e9adf3eca1c79c71f7a88a5bc59ead5895625f58d87343"
SLOTS = {"month61.12.2010", "month61.12.2011", "month61.13.2010", "month61.13.2011", "month61.13.2012"}
BODY_OPENS = Counter()
CACHE = {}


def audit(event, args):
    if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
        return
    path = Path(os.fsdecode(args[0])).absolute()
    if not path.is_relative_to(PIPE.parent):
        return
    assert not path.is_relative_to(LIVE) and not any("dependency_windows" in x for x in path.parts), path
    if args[2] & (os.O_CREAT | os.O_WRONLY | os.O_TRUNC | os.O_RDWR):
        assert path.is_relative_to(HERE), path
        return
    if path.suffix in {".gz", ".zip", ".npz", ".parquet", ".csv", ".sqlite3", ".arrow", ".bin", ".zst", ".pkl"}:
        assert path in BODIES or path.is_relative_to(HERE), path
        if path in BODIES:
            BODY_OPENS[str(path)] += 1


def raw(path):
    assert path == path.resolve() and path.is_file(), path
    if path not in CACHE:
        CACHE[path] = path.read_bytes()
    return CACHE[path]


def digest(content):
    return sha256(content).hexdigest()


def bound(pin):
    value = raw(Path(pin["path"]))
    assert (len(value), digest(value)) == (pin["bytes"], pin["sha256"]), pin["path"]
    return value


def control(pin):
    return json.loads(bound(pin))


def document(path, expected=None):
    value = raw(path)
    assert expected is None or digest(value) == expected, path
    return json.loads(value)


def all_members(manifest, folder):
    pins = {}
    for pin in manifest["files"]:
        p = Path(pin["path"])
        assert p.is_relative_to(folder) and p.resolve() == p and p not in pins
        assert p.is_file() and p.stat().st_size == pin["bytes"]
        pins[p] = pin
        if p.suffix in {".json", ".md", ".py"} or p in BODIES:
            bound(pin)
    return pins


def annual_proof(manifest, settings):
    oracle = control(manifest["oracle"])
    ready = control(manifest["ready"])
    release = control(oracle["oracle_execution_binding"])
    scope = control(ready["scope"])
    assert settings["annual"] == {"month61.14.2010": {
        "expected_ready": manifest["ready"], "input_acceptance": oracle["stages"]["input"]["receipt"],
        "oracle_scope": oracle["oracle_execution_binding"],
    }}
    assert ready["status"] == "EXPECTED_READY" and ready["bucket"] == 14
    assert ready["scope"] == release["scope"] and ready["release_sha256"] == oracle["oracle_execution_binding"]["sha256"]
    assert release["prepared_parts"] == scope["exact_prepared_parts"]
    year = ready["years"]["2010"]
    planned = scope["years"]["2010"]
    assert (year["full_keys"], year["full_key_sha256"], year["sample_keys"], year["sample_keys_sha256"]) == (
        planned["full_keys"], planned["full_key_sha256"], planned["sample_keys"], planned["sample_key_sha256"])
    assert year["full_keys"] == 32513 and len(planned["sample"]) == year["sample_keys"] == 1464
    expected_files = {Path(p["path"]).name: p for p in ready["files"]}
    expected = bound(expected_files["expected_rows.jsonl.gz"])
    dep = bound(expected_files["dependency_nodes.jsonl.gz"])
    rows = [json.loads(line) for line in gzip.decompress(expected).splitlines()]
    nodes = [json.loads(line) for line in gzip.decompress(dep).splitlines()]
    assert len(rows) == len({tuple(r["key"]) for r in rows}) == 1464
    assert {tuple(r["key"]) for r in rows} == {tuple(k) for k in planned["sample"]}
    assert Counter(r["state"] for r in rows) == year["states"]
    assert all(r["origin"] == "REAL" and r["actual_published_at"] is None for r in rows)
    seen = {}
    for name, record in oracle["stages"].items():
        entry, ledger = control(record["receipt"]), control(record["read_audit"])
        assert record["exit"] == 0 and record["pid"] == entry["pid"] == ledger["pid"]
        assert entry["release_sha256"] == oracle["oracle_execution_binding"]["sha256"]
        assert ledger["execution_plan"] == oracle["oracle_execution_binding"]
        assert ledger["completed"] and not ledger["denied_paths"] and not ledger["failure"]
        assert ledger["original_table_opens"] == 0 and not ledger["effects"]
        assert entry["effects"] is False and entry["production_result_opens"] == 0
        assert record["peak_rss_bytes"] <= 1 << 30
        seen[name] = {k: record[k] for k in ("pid", "pty_session", "exit", "native_tool_chunk")}
        if name == "input":
            refs = control(oracle["byte_identical_reference_alias_binding"])["public_references"]
            inputs = release["prepared_parts"] + list(refs.values())
            assert len(inputs) == 14 and ledger["external_data_opens"] == {r["path"]: 1 for r in inputs}
            assert sum(r["bytes"] for r in release["prepared_parts"]) == 51200688
            assert sum(r["bytes"] for r in inputs) == ledger["external_declared_file_size_sum"] == 51502236
        else:
            assert not ledger["external_data_opens"] and not ledger["attempted_external_data_opens"]
            assert entry["keys"] == year["sample_keys"] and entry["states_by_year"] == {"2010": year["states"]}
            if name == "readback":
                assert record["receipt"] == ready["readback"]
                assert {e["path"]: e["sha256"] for e in entry["read_events"]}.get(
                    expected_files["expected_rows.jsonl.gz"]["path"]) == expected_files["expected_rows.jsonl.gz"]["sha256"]
                assert len(nodes) == entry["dependency_nodes"]
    return dict(year, dependency_nodes=len(nodes), oracle_output_encoded_bytes=len(expected)+len(dep), stages=seen)


def archive_proof(manifest, settings):
    archive = control(manifest["archive_verification"])
    result_rows = {}
    for item in archive["archives"]:
        slot = item["scope"]
        year = slot.rsplit(".", 1)[1]
        archive_binding = settings["archives"][slot]
        replay = control(item["replay"])
        result, ledger = control(replay["result"]), control(item["proof_audit"])
        readset = control(replay["readset"])
        original_exit = control(replay["original_native_exit"])
        ticket = control(replay["original_ticket"])
        summary, = control(archive_binding["producer_summary"])["batches"]
        assert replay["original_native_exit"] == archive_binding["compute_exit"]
        assert replay["original_ticket"] == readset["ticket"] == archive_binding["ticket"]
        assert replay["original_archive_entry"] == archive_binding["ready"] == ticket["years"][0]["result_ready"]
        assert original_exit["exit"] == 0 and summary["pid"] == original_exit["pid"]
        assert summary["native_scheduler_receipt"] == replay["original_native_exit"]
        assert summary["actual_keys"] == item["keys"] == replay["formal_keys"]
        assert summary["key_sha256"] == replay["full_key_sha256"]
        annual = result["years"][year]
        annual_file = Path(replay["result"]["path"]).parent / f"comparison_{year}.json"
        assert digest(raw(annual_file)) == annual["result_sha256"]
        assert replay["pid"] == item["pid"] == result["pid"] == ledger["pid"]
        assert replay["comparison_exit"] == item["exit"] == 0 and ledger["completed"] and not ledger["failure"]
        assert result["readset_sha256"] == replay["original_ticket"]["sha256"]
        assert result["raw_market_opens"] == result["A73_quote_payload_opens"] == result["labels_or_effects"] == 0
        assert annual["differences"] == replay["differences"] == {"sample": 0, "structure": 0}
        assert annual["full_keys"] == item["keys"] and annual["sample_keys"] == replay["samples"] == 1464
        assert sum(annual["sample_states"].values()) == 1464
        assert item["peak_rss_bytes"] == result["peak_rss_bytes"] <= 1 << 30
        assert result["real_output_and_oracle_budget"]["current_payload"] <= 32 << 20
        assert result["real_output_and_oracle_budget"]["arrow"] <= 256 << 20
        events = {e["path"]: e for e in result["real_output_and_oracle_read_events"]}
        pins = {pin["path"]: pin for pin in readset["archive_pins"]}
        assert len(pins) == len(readset["archive_pins"])
        assert ledger["external_admitted"] == ledger["external_attempted"] == dict.fromkeys(pins, 1)
        assert sum(r["bytes"] for r in pins.values()) == ledger["admitted_external_bytes"] == item["archive_and_oracle_physical_bytes"]
        for path, pin in pins.items():
            assert all(events[path][k] == v for k,v in pin.items()) and events[path]["opens"] == 1
            obj = Path(path)
            assert obj == obj.resolve() and obj.is_file() and obj.stat().st_size == pin["bytes"]
        assert ticket["commits"] == archive_binding["commits"]
        for pin in ticket["commits"]:
            bound(pin)
            assert all(events[pin["path"]][k] == v for k,v in pin.items())
        result_rows[slot] = dict(keys=item["keys"], samples=item["samples"], replay_pid=item["pid"],
                                 producer_pid=original_exit["pid"], producer_pty=original_exit["pty"],
                                 replay_exit=item["exit"], producer_exit=original_exit["exit"],
                                 read_objects=len(pins), encoded_bytes=item["archive_and_oracle_physical_bytes"])
    assert set(result_rows) == SLOTS and sorted(archive["pids"]) == sorted(row["replay_pid"] for row in result_rows.values())
    assert sum(x["keys"] for x in result_rows.values()) == archive["real_product_full_keys"] == 107787
    assert sum(x["samples"] for x in result_rows.values()) == archive["real_prespecified_comparisons"] == 7320
    assert archive["outer_native_exits"] == [0, 0]
    return dict(years=result_rows, outer_exit=archive["outer_native_exits"], outer_pty=archive["native_tool_sessions"])


def handoff_probes(stage, core, old, new, old_rev, new_rev, limits, ids, additions):
    with TemporaryDirectory(prefix="scratch-", dir=HERE) as directory:
        root = Path(directory)
        state = core.state
        with closing(state.connect(root, create=True)) as db:
            state.register(db, old)
            for task in old:
                state.update(db, task, "passed")
            before = state.snapshot(db, root, versions=old_rev)
            gate = lambda status, action: stage.validate_handoff(
                status, state.records(db), state.is_paused(db), ids, additions, old_rev, new_rev, action
            )
            with state.conductor(root), state.owner(root):
                assert gate(before, "run") == "settled_parent"
                try:
                    with state.owner(root):
                        raise AssertionError("Unexpected second owner")
                except core.ContractError as exc:
                    assert str(exc) == "SCHEDULER_OR_OWNED_WORKER_ALREADY_HOLDS_LOCK"
            assert all(not r["receipt"] for r in state.records(db).values())
            # Models the operator pause after the ownership hook and before execute().
            state.set_pause(db, True)
            with redirect_stdout(io.StringIO()) as captured:
                code = core.execute(db, root, limits, new, -1, False, new_rev)
            paused_snapshot = json.loads(captured.getvalue())
            assert code == 3 and paused_snapshot["counts"]["total"] == 13 and paused_snapshot["versions"] == new_rev
            failures = {}
            for action in ("run", "resume"):
                try:
                    gate(paused_snapshot, action)
                except ValueError as exc:
                    failures[action] = str(exc)
            assert failures == dict.fromkeys(("run", "resume"), "NEXT_STAGE_STATUS_BEFORE_REGISTRATION")
            # Models a crash after the transaction and an operator pause before the next run.
            state.set_pause(db, False)
            state.snapshot(db, root, versions=old_rev)
            state.register(db, new)
            state.set_pause(db, True)
            post_registration = state.snapshot(db, root)
            assert post_registration["versions"] == old_rev and post_registration["counts"]["total"] == 19
            try:
                gate(post_registration, "resume")
            except ValueError as exc:
                registered_failure = str(exc)
            else:
                raise AssertionError("The original gate unexpectedly resumed")
            assert registered_failure == "PARENT_13_STATUS_NOT_SETTLED"
            assert all(r["compute_attempts"] == r["check_attempts"] == 0 for r in state.records(db).values())
            return dict(competing_owner_rejected=True, ownership_hook_accepts_rows_without_native_receipts=True,
                        pause_before_register=dict(core_exit=code, **failures),
                        pause_after_register_before_snapshot=registered_failure, real_attempts=0)


def main():
    sys.addaudithook(audit)
    bundle = document(CANDIDATE / "delivery_manifest.json", CANDIDATE_SHA)
    manifest = document(REAL / "delivery_manifest.json", PROOF_SHA)
    candidate_members = all_members(bundle, CANDIDATE)
    actual_members = all_members(manifest, REAL)
    binding = control(bundle["binding"])
    settings = control(binding["candidate_adoption"])
    assert binding["future_adoption"]["sha256"] == binding["candidate_adoption"]["sha256"]
    assert binding["future_adoption"]["bytes"] == binding["candidate_adoption"]["bytes"]
    parent = control(binding["parent"])
    old_doc, new_doc = control(parent["config"]), control(binding["config"])
    old_reg, new_reg = control(parent["registry"]), control(binding["registry"])
    assert {k:v for k,v in old_doc.items() if k != "tasks"} == {k:v for k,v in new_doc.items() if k != "tasks"}
    assert new_doc["tasks"][:13] == old_doc["tasks"] and new_reg["entries"][:len(old_reg["entries"])] == old_reg["entries"]
    assert old_reg["state_dir"] == new_reg["state_dir"] == str(LIVE)
    assert new_doc["scope"]["definitions"] == parent["formal_definitions"] == 527
    sys.path.insert(0, str(CANDIDATE))
    import stage
    from annual_entry import bind_annual

    _, pin, _, proof, core, _ = stage.checked_bundle(bundle["binding"]["sha256"])
    assert pin == bundle["binding"]
    def plan(binding_doc):
        return core.load_plan(Path(binding_doc["config"]["path"]), Path(binding_doc["registry"]["path"]), verify_inputs=False)
    root, limits, old, old_rev = plan(parent)
    root2, limits2, new, new_rev = plan(binding)
    assert root == root2 == LIVE and limits == limits2 and list(old) == list(new)[:13]
    assert all(old[k] == new[k] for k in old)
    additions = set(new) - set(old)
    assert additions == SLOTS | {"month61.14.2010"}
    assert all(set(new[k]["task"]["dependencies"]) == set(old) for k in additions)
    assert all(new[k]["task"]["resume_policy"] == "reuse_only" and not new[k]["task"]["command"] for k in SLOTS)
    assert new["month61.14.2010"]["task"]["resume_policy"] == "checkpoint"
    inventory = control(settings["inventory"])
    assert len(inventory["rows"]) == 1024 and len(inventory["formal_source_ids"]) == 61
    assert sum(row["keys"] for row in inventory["rows"]) == 29870297 and inventory["route_bucket_years"]["HELD_OLD_PAUSED_WAVE"] == 27
    row, = (r for r in inventory["rows"] if (r["bucket"], r["year"]) == (14, 2010))
    _, exact, _, _, (_, _, _, ctx, _) = bind_annual(settings, inventory, row)
    annual = annual_proof(manifest, settings)
    assert exact["exact_scope"]["canonical_keys_sha256"] == annual["full_key_sha256"]
    assert ctx["summary"]["sample_sha"] == annual["sample_keys_sha256"]
    archives = archive_proof(manifest, settings)
    probes = handoff_probes(stage, core, old, new, old_rev, new_rev, limits, proof["unchanged"],
                            {k:new[k]["identity"] for k in additions})
    assert set(BODY_OPENS) == {str(path) for path in BODIES} and set(BODY_OPENS.values()) == {1}
    print(json.dumps(dict(pid=os.getpid(), candidate_members=len(candidate_members), proof_members=len(actual_members),
                          proof_members_full_sha=sum(p in CACHE for p in actual_members), old_nodes=len(old),
                          new_nodes=len(new), body_opens=BODY_OPENS, annual=annual, archives=archives,
                          handoff_probes=probes, live_accesses=0, effects=False), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
