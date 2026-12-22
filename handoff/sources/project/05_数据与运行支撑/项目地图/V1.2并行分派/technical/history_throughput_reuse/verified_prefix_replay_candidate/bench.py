"""Read six known accepted output blocks and compare the original and candidate restart paths."""
from collections import Counter
import cProfile
import gc
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import pstats
from resource import RUSAGE_SELF, getrusage
from statistics import median
import sys
from time import perf_counter, process_time

HOME = Path(__file__).resolve().parent
sys.path.insert(0, str(HOME))
from replay import content, digest, grid, need, replay_prefix, wire

PROJECT = HOME.parents[5]
FACTOR = PROJECT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
PIPE = FACTOR / "本地自动流水线_2026-12-03"
ADAPTER = PIPE / "technical_adapter/price265_full_native_adapter_v1"
WIRE = PIPE / "tech265_capacity_checkpoint_wire_v2"
SCOPE = HOME.parents[1] / "wave17/MODERATOR_SCOPE.json"
PROBE = GOAL / "tech265_51block_continuation_v2"
CODEC_PLAN = GOAL / "technical_ns2_adapter_candidate_v1/SOURCE_PINS.json"
REGISTER = FACTOR / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术265六日两桶校准入口准备_v125/readset.json"
CAP = 512 << 20
THREADS = ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "POLARS_MAX_THREADS", "MKL_NUM_THREADS",
           "VECLIB_MAXIMUM_THREADS", "NUMEXPR_NUM_THREADS", "ARROW_NUM_THREADS", "BLIS_NUM_THREADS")
FIXED = {
    SCOPE: "7e2bf3503b3e93868548d4fe2866ec5dbadd06cd1725c46dee0e79c47099a85c",
    CODEC_PLAN: "b39447dd3514afff8aab4077f44158d0058bfb92cb7d726d4eb6dfc4e2228b27",
    REGISTER: "2f607ebe12412ed2e4240faf5228d61489003893026bb2daf4ea32fa0c8ad5d0",
}


def read_pin(path, digest_value=None):
    need(path.resolve() == path, "CANONICAL_METADATA_PATH")
    raw = path.read_bytes()
    ref = {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}
    need(digest_value is None or ref["sha256"] == digest_value, "SOURCE_HASH_DRIFT:" + str(path))
    return ref, raw


def read(ref):
    path = PROJECT / ref["path"]
    return json.loads(content(path, ref | {"path": str(path)}, 16 << 20))


def doc(path):
    return json.loads(read_pin(path)[1])


def rss():
    return getrusage(RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)


def guard():
    need(rss() < CAP, "512_MIB_BENCHMARK_RSS_LIMIT")


class LocalOutputGuard:
    def __init__(self, destination):
        self.exact = set()
        self.opens = Counter()
        self.destination = destination

    def audit(self, event, args):
        need(event != "fcntl.flock" and not event.startswith("socket."), "NO_LEASE_OR_NETWORK")
        if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        p = Path(os.fsdecode(args[0])).resolve()
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            need(p.is_relative_to(self.destination), "WRITES_ONLY_TO_OWN_EVIDENCE_ROOT")
        if p.is_relative_to(PROJECT) and p.suffix in (".lock", ".gz", ".csv", ".npz", ".npy", ".parquet",
                                                       ".sqlite", ".cache", ".arrow", ".zip", ".zst"):
            need(p in self.exact, "BODY_NOT_IN_SIX_FROZEN_C140_BLOCKS")
            self.opens[str(p)] += 1


def setup():
    pins = [read_pin(path, checksum)[0] for path, checksum in FIXED.items()]
    spec = read(next(r for r in pins if r["path"] == str(REGISTER)))
    catalog = {(r["source_id"], c) for r in spec["sources"] for c in r["components"]}
    need(len(catalog) == 316, "FROZEN_316_CATALOG")
    codec_ref = read(next(r for r in pins if r["path"] == str(CODEC_PLAN)))["codec"]
    codec_path = Path(codec_ref["path"])
    need(read_pin(codec_path)[0] == codec_ref, "ORIGINAL_C140_CODEC_CHANGED")
    sys.path[:0] = [str(ADAPTER), str(WIRE)]
    sys.dont_write_bytecode = True
    import compact
    from wire_book import WireBook
    module_spec = spec_from_file_location("_approved_technical265_c140", codec_path)
    codec = module_from_spec(module_spec)
    sys.modules[module_spec.name] = codec
    module_spec.loader.exec_module(codec)
    return codec, WireBook, compact, catalog, [*pins, codec_ref, read_pin(WIRE / "wire_book.py")[0],
                                               read_pin(ADAPTER / "compact.py")[0], read_pin(ADAPTER / "annual.py")[0]]


def accepted_case(case, barrier):
    ready = read(case["ready"])
    root = PROJECT / case["ready"]["path"]
    native = case["native"]
    manifest_ref, = ready["natives"]
    manifest = read(manifest_ref)
    expected = case["expected_full_key_count"]
    expected_samples = case["original_fixed_numeric_sample_count"]
    need(ready["keys"] == manifest["keys"] == expected and ready["binding"] == manifest["binding"]
         and ready["states"] == manifest["states"] and ready["binding"]["scope"] == [native], "ACCEPTED_CASE_BINDING")
    proofs = case["proofs"]
    if native == 122988:
        verdict = read(proofs["terminal"])
        launch_ref = read_pin(PROBE / "900105_check.launch.json")[0]
        wait_ref = read_pin(PROBE / "900105_check.exit.json")[0]
        result_ref = read_pin(Path(verdict["receipt"]))[0]
        launch, wait = read(launch_ref), read(wait_ref)
        need(verdict["status"] == "ANNUAL_NATIVE_CHECK_PASSED" and launch["worker_pid"] == wait["supervisor_pid"]
             and wait["native_exit"] == wait["supervisor_exit"] == 0 and wait["reason"] is None, "ACTUAL_ORIGINAL_2010_B_REQUIRED")
    else:
        launch_ref, wait_ref = (proofs[k] for k in ("launch", "exit"))
        launch, wait = read(launch_ref), read(wait_ref)
        result_ref = read_pin(root.parents[2] / f"CHECK_{native}.json")[0]
        verdict = read(result_ref)
        need(wait["source"] == "OWN_SUBPROCESS_WAIT" and launch["pid"] == wait["pid"] and launch["identity"] == wait["identity"]
             and wait["native_exit"] == 0 and wait["reason"] is None and verdict["ready"]["sha256"] == case["ready"]["sha256"],
             "ACTUAL_ORIGINAL_2025_B_REQUIRED")
    need(verdict["counts"] == {
        "structure": {"mode": "full", "checked": expected, "expected": expected, "differences": 0},
        "numeric": {"mode": "prespecified_sample", "checked": expected_samples, "expected": expected_samples, "differences": 0},
    }, "ORIGINAL_STRUCTURE_AND_INDEPENDENT_SAMPLE_COUNTS")
    original_commits = manifest["blocks"]
    need(len(original_commits) == 63 and original_commits == sorted(original_commits, key=lambda x: x["path"], reverse=True)
         and set(ref["sha256"] for ref in original_commits) == {r["sha256"] for r in case["all_commits"]},
         "FROZEN_ORIGINAL_LATEST_PREFIX_ORDER")
    chosen = original_commits[:3]
    values = [read(ref) for ref in chosen]
    parent = root.parent / str(native)
    need([Path(r["path"]) for r in chosen] == [parent / f"block_{o:03d}" / "COMMIT.json" for o in (248, 244, 240)],
         "FIXED_THREE_ORIGINAL_OFFSETS")
    first = values[0]["window"]
    need(Path(first["path"]) == parent / "coordinate_window.parquet"
         and all(c["window"] == first and c["binding"] == manifest["binding"] and c["native"] == native for c in values),
         "SAME_FROZEN_WINDOW_ACROSS_PREFIX")
    barrier.exact.add(Path(first["path"]))
    barrier.exact.update(Path(t["path"]) for c in values for t in c["tables"].values())
    return chosen, values, {
        "case": f'{native}/{case["calendar_year"]}', "native": native, "year": case["calendar_year"], "window": first,
        "ordered_commits": chosen[:2], "held_out_commit": chosen[2], "binding": manifest["binding"],
        "reference_ready": case["ready"], "native_manifest": manifest_ref,
        "original_b": {"result": result_ref, "launch": launch_ref, "wait": wait_ref, "samples": expected_samples},
    }


def baseline(compact, codec, book, window, refs, commits, visits=None, absorb=True):
    result = []
    for ref, commit in zip(refs, commits, strict=True):
        result.append(compact.read_committed(codec, commit, Path(ref["path"]).parent, book, window, absorb=absorb, visit=visits))
        guard()
    return result


def row_sequence(codec):
    hasher = sha256()
    counted = Counter()

    def visit(row):
        hasher.update(codec.fiscal.line(row))
        counted[row["status"]] += 1

    return visit, hasher, counted


def seal(path, body):
    with path.open("xb") as output:
        output.write(wire(body))
    return read_pin(path)[0]


def one_case(case, out, barrier, codec, book_cls, compact, catalog):
    refs, commits, scope = accepted_case(case, barrier)
    prefix, prior = refs[:2], commits[:2]
    window = codec.Window(codec.table_from_pin(scope["window"], "window", 16 << 20))

    def original(book, visit=None):
        return baseline(compact, codec, book, window, prefix, prior, visit)

    # Full original row-level readback before publication of the private proof.
    old = book_cls(codec)
    visit, observed, statuses = row_sequence(codec)
    expected = original(old, visit)
    blocks = []
    for ref, commit, (keys, state) in zip(prefix, prior, expected, strict=True):
        need(keys == grid(case["native"], commit["dates"], catalog) and state == commit["states"], "ORIGINAL_GRID_AND_STATES")
        blocks.append({"commit": ref, "grid_sha256": digest(sorted(keys)), "identity": {
            k: commit[k] for k in ("canonical", "binding", "native", "dates", "window", "keys", "states")}})
    authority = scope | {"blocks": blocks, "original_prefix_wire_sha256": observed.hexdigest(),
                         "original_prefix_states": dict(statuses), "private_only": True}
    proof = seal(out / f'{case["native"]}_PRIOR_ORIGINAL_READBACK.json', authority)

    def candidate(book):
        # A real caller has to pass an independently observed receipt ID. Here it
        # is sealed by the isolated original readback just above.
        return replay_prefix(prefix, read(proof), book, window, catalog)

    # Side B preserves the original book lifecycle and may pass the original
    # reader over both reused blocks and the first unread continuation block.
    new = book_cls(codec)
    replayed, replay_bytes = candidate(new)
    need(replayed == expected and (old.items, old.groups, old.pending) == (new.items, new.groups, new.pending),
         "EXACT_ASSET_DICTIONARY_STATE")
    raw_visit, check_hash, check_statuses = row_sequence(codec)
    need(baseline(compact, codec, new, window, prefix, prior, raw_visit, absorb=False) == expected
         and observed.digest() == check_hash.digest() and statuses == check_statuses, "EVERY_FROZEN_ROW_WIRE_UNCHANGED")
    prefix_assets, prefix_groups, prefix_pending = dict(new.items), {k: list(v) for k, v in new.groups.items()}, list(new.pending)
    following = []
    for book in (old, new):
        visit_next, digest_next, states_next = row_sequence(codec)
        got, = baseline(compact, codec, book, window, refs[2:], commits[2:], visit_next)
        following.append((got, digest_next.hexdigest(), dict(states_next)))
    need(following[0] == following[1] and following[0][1] == commits[2]["canonical"]
         and (old.items, old.groups, old.pending) == (new.items, new.groups, new.pending), "ORIGINAL_HELD_OUT_READBACK")
    checks = []
    for label, forged, reason in (
        ("prior_offset_reorder", authority | {"ordered_commits": list(reversed(prefix))}, "TRUSTED_ORDERED_PREFIX_REQUIRED"),
        ("wrong_window", authority | {"window": authority["window"] | {"sha256": "0" * 64}},
         "PRIOR_FULL_CANONICAL_ATTESTATION_REQUIRED"),
        ("wrong_native", authority | {"native": case["native"] + 1}, "PRIOR_FULL_CANONICAL_ATTESTATION_REQUIRED"),
    ):
        try:
            replay_prefix(prefix, forged, book_cls(codec), window, catalog)
        except ValueError as error:
            need(str(error) == reason, f"UNEXPECTED_REFUSAL:{label}")
            checks.append(label)
        else:
            raise AssertionError(label)
    # Private corruption of an actual copied member. The immutable original is never edited.
    src_ref = prior[0]["tables"]["facts"]
    src_raw = content(Path(src_ref["path"]), src_ref, 128 << 20)
    altered = out / f'{case["native"]}_ISOLATED_MEMBER_TAMPER.bin'
    with altered.open("xb") as dst:
        dst.write(src_raw[:-1] + bytes([src_raw[-1] ^ 1]))
    try:
        content(altered, src_ref | {"path": str(altered)}, 128 << 20)
    except ValueError as error:
        need(str(error) == "EXACT_COMMITTED_MEMBER_SHA", "UNEXPECTED_PHYSICAL_DRIFT_RESPONSE")
        checks.append("changed_same_size_physical_member_sha")
    else:
        raise AssertionError("same_size_member_change_accepted")

    # Separate profile; uninstrumented A/B alternates below, timing includes SHA
    # reads, Arrow materialization used by that side, and proof reload.
    pr = cProfile.Profile()
    pr.runcall(original, book_cls(codec))
    pr.dump_stats(out / f'{case["native"]}_ORIGINAL_PREFIX.pstats')
    profile = sorted(pstats.Stats(pr).stats.items(), key=lambda x: x[1][2], reverse=True)[:12]
    info = [{"function": k[2], "file": k[0], "line": k[1], "calls": v[1],
             "self_seconds": v[2], "cumulative_seconds": v[3]} for k, v in profile]
    timings = {"original": [], "candidate": []}
    for rep in range(5):
        order = [("original", original), ("candidate", candidate)]
        for side, fn in order if rep % 2 == 0 else list(reversed(order)):
            gc.collect()
            book = book_cls(codec)
            w0, c0 = perf_counter(), process_time()
            got = fn(book)
            wall, cpu = perf_counter() - w0, process_time() - c0
            if side == "candidate":
                got, measured_bytes = got
                need(measured_bytes == replay_bytes, "ACTUAL_BODY_CHECK_BYTE_COUNT")
            need(got == expected and (book.items, book.groups, book.pending) ==
                 (prefix_assets, prefix_groups, prefix_pending), "TIMED_WORK_COMPLETED")
            timings[side].append({"wall_s": wall, "cpu_s": cpu})
            guard()
    def summarize(values):
        return {metric: {"median": median(a[metric] for a in values),
                         "min": min(a[metric] for a in values), "max": max(a[metric] for a in values)}
                for metric in ("wall_s", "cpu_s")}
    return {"case": scope["case"], "proof": proof, "original_B": scope["original_b"],
            "native": scope["native"], "resume_offsets": [248, 244], "held_out_offset": 240,
            "prefix_keys": sum(c["keys"] for c in prior), "states": dict(statuses),
            "all_replayed_rows_original_wire_exact": True, "original_continuation_canonical": commits[2]["canonical"],
            "held_out_structure_keys": commits[2]["keys"], "all_seven_member_shas_each_time": True,
            "checked_bytes_each_restart": replay_bytes, "same_assets_groups_and_pending_state": True,
            "forgery_checks": checks, "profile_separate": info, "timings": timings,
            "summary": {side: summarize(values) for side, values in timings.items()}, "errors": 0}


def main():
    root = Path(sys.argv[1]).resolve()
    need(root.parent == HOME and root.name.startswith("run-") and root.is_dir(), "EXACT_PRIVATE_EVIDENCE_ROOT")
    need(os.nice(0) >= 15 and all(os.environ.get(v) == "2" for v in THREADS), "LOW_PRIORITY_AND_TWO_THREAD_ENV")
    barrier = LocalOutputGuard(root)
    sys.addaudithook(barrier.audit)
    codec, book_cls, compact, catalog, pins = setup()
    cases = json.loads(SCOPE.read_bytes())["cases"]
    need([r["native"] for r in cases] == [122988, 641950], "ONLY_TWO_FROZEN_SECURITY_YEARS")
    result = [one_case(case, root, barrier, codec, book_cls, compact, catalog) for case in cases]
    print(json.dumps({"status": "PASS_PRIVATE_PINNED_PREFIX_REPLAY", "cases": result, "pins": pins,
                      "unique_payload_paths": len(barrier.opens), "payload_open_counts": barrier.opens,
                      "pid": os.getpid(), "peak_rss_bytes": rss(), "factor_recalculations": 0,
                      "production_lock_opened": False, "market_input_body_opens": 0, "formal_credit": 0},
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
