"""Seal the actual original witness with zero formal credit and no launch authority."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
OLD = HERE.parents[1]/"history_throughput_reuse/verified_prefix_replay_candidate/resumable_sidecar_v1_candidate"
assert sha256((OLD/"sidecar.py").read_bytes()).hexdigest() == "fa9c3285dcb6f607256e4d8add4baa033738912fb4a6ee2e45a2285563cee3da"
sys.path.insert(0, str(OLD))
import sidecar as S


def save(path, body):
    with path.open("xb") as out:
        out.write(S._R.wire(body))
    return S.pin(path)


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    label, = sys.argv[1:]
    run = HERE/label
    assert run.parent == HERE and run.name.startswith("run-") and run.name.removeprefix("run-").isdigit()
    attestation, wait, actual = (S.pin(run/name) for name in
                                 ("ORIGINAL_WITNESS.json", "WITNESS_WAIT.json", "WITNESS_CUSTODY.json"))
    S.check_custody(attestation, wait, actual)
    launch = S.load(S.load(wait)["launch"])
    ended = S.load(wait)
    scope_ref = S.pin(run/"SCOPE_READBACK.json")
    readback = S.load(scope_ref)
    witness = S.load(attestation)
    original = S.load(readback["original_preflight"])
    catalogue = S.load(readback["component_catalog"])
    components = frozenset((row["source_id"], component) for row in catalogue["sources"] for component in row["components"])
    bound = readback["scope"]
    scope = S.Scope(Path(bound["owner"]), bound["native"], bound["year"], bound["namespace"], bound["profile"],
                    bound["binding"], bound["window"], components)
    assert scope.document() == bound and launch["internal_threads"] == 1 and launch["nice"] == 19
    assert launch["rss_cap_bytes"] == 1 << 30 and ended["reason"] is None and ended["sampled_peak_rss_bytes"] < 1 << 30
    assert (len(witness["blocks"]), sum(witness["original_prefix_states"].values())) == (12, 14220)
    assert (readback["old_keys"], readback["remaining_keys"], readback["original_b_structure_keys"],
            readback["original_b_fixed_numeric_samples"], readback["physical_body_paths"]) == (14220, 11376, 25596, 0, 86)
    assert all(readback[key] == 0 for key in ("raw_vendor_body_reads", "prepared_body_reads", "source_frame_body_reads", "draft_reads"))
    authority = S.authority_document(scope, witness, attestation, wait, actual)
    envelope = save(run/"REPLAY_AUTHORITY_V1.json", authority)
    result = {"status": "SEALED_186049_2010_ORIGINAL_C140_PREFIX_WITHOUT_FORMAL_CREDIT",
              "scope": original["scope"], "candidate_readback_binding": envelope, "actual_wait": wait,
              "original_attestation": attestation, "scope_readback": scope_ref,
              "observations": original["old_execution"]["retained_days"], "old_blocks": 12, "old_keys": 14220,
              "states": witness["original_prefix_states"], "original_prefix_wire_sha256": witness["original_prefix_wire_sha256"],
              "input_open_counts": dict(Counter(readback["actual_reads"].values())),
              "remaining_blocks": 9, "remaining_keys": 11376, "original_B_full_structure_keys": 25596,
              "original_B_fixed_numeric_samples": 0, "authorized_new_a_b": False,
              "production_started": False, "production_lock_opened": False, "formal_credit": 0}
    print(json.dumps(save(run/"SEALED_READBACK.json", result), ensure_ascii=False))


if __name__ == "__main__":
    main()
