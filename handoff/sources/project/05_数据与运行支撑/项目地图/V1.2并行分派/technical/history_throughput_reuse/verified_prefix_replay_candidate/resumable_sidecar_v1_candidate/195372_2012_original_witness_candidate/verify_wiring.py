"""Preview the exact A rebind and exercise all 61 sidecar reads without any factor call."""
from collections import Counter
import json
from pathlib import Path
import sys
from time import perf_counter, process_time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import witness as W
import future as F

S = W.S


def main():
    S.need(sys.flags.isolated and sys.flags.dont_write_bytecode and len(sys.argv) == 1, "EXACT_READONLY_WIRING_PREVIEW")
    scope, contract, plan, details = F._side.bundle()
    expected = F._approval()
    S.need(S.pin(F._side.AUTHORITY) == expected, "EXACT_DURABLE_STAGE_AUTHORITY_REQUIRED")
    commits = [S.load(ref) for ref in plan["old_commit_metadata"]]
    permitted = {Path(scope.window["path"]), Path(plan["calendar_metadata"]["path"])}
    permitted.update(Path(pin["path"]) for ix in commits for pin in ix["tables"].values())
    audit = W.ReadOnly(HERE, permitted)
    sys.addaudithook(audit.audit)
    F.check_state(plan, complete=False)
    ref, = [r for r in plan["a_b_source"]["adapter_and_control"] if Path(r["path"]).name == "adapter.py"]
    adapter = W.module(Path(ref["path"]), "_original_195372_bound_computation_preview", ref["sha256"])
    prepared = F._side.wired_A(adapter, expected, [], preview=True)
    S.need(prepared.compute.__code__ is adapter.compute.__code__, "ONLY_ORIGINAL_COMPUTE_GLOBAL_BASIS_REBOUND")
    annual, _, book, _, req, _, _, _ = adapter.basis(W.NATIVE)
    c = req["code"]["codec"]
    codec = W.module(Path(c["path"]), "_original_195372_exact_c140_replay_preflight", c["sha256"])
    window = codec.Window(codec.table_from_pin(scope.window, "window", 16 << 20))
    w0, c0 = perf_counter(), process_time()
    reader = S.Dispatch(scope=scope, authority=expected, original_reader=annual.read_committed)
    current_book = book(codec)
    observed = Counter()
    total_keys = 0
    for ref, cfg in zip(plan["old_commit_metadata"], commits, strict=True):
        ks, state = reader(codec, cfg, Path(ref["path"]).parent, current_book, window, absorb=True)
        total_keys += len(ks)
        observed.update(state)
        S.need(W.peak_rss() <= W.RSS_CAP, "FULL_REPLAY_PREVIEW_RSS_CAP")
    elapsed, cpu = perf_counter() - w0, process_time() - c0
    attested = S.load(contract["original_attestation"])
    S.need(total_keys == 76472 and dict(observed) == attested["original_prefix_states"] and len(reader.events) == 61
           and all(e["decision"] == "REUSE_ORIGINAL_CANONICAL_ATTESTATION" for e in reader.events)
           and set(audit.opened) == {str(p) for p in permitted if p.suffix != ".gz"},
           "FULL_REPLAY_PREVIEW_DID_NOT_CHECK_61_EXACT_OLD_BLOCKS")
    F.check_state(plan, complete=False)
    print(json.dumps({"status": "PASS_FULL_61_SIDECAR_REPLAY_WITH_EXACT_ORIGINAL_A_B_CONNECTION",
                      "authority": expected, "scope": details["scope"], "pid": __import__("os").getpid(),
                      "old_keys": total_keys, "old_states": dict(observed), "verified_blocks": 61, "inherited_owner": str(scope.owner),
                      "original_witness_canonical": attested["original_prefix_wire_sha256"], "elapsed_replay_s": elapsed,
                      "replay_cpu_s": cpu, "total_member_bytes": sum(e["bytes_checked"] for e in reader.events),
                      "peak_rss_bytes": W.peak_rss(), "new_offsets_preserved": [4, 0], "original_B_still_pending": True,
                      "market_input_body_reads": 0, "factor_calls": 0, "production_lock_opened": False,
                      "production_started": False, "formal_credit": 0}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
