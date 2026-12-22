"""Run and verify one private native worker, or run the original B checker."""
from collections import Counter
from pathlib import Path
from resource import RUSAGE_SELF, getrusage
from time import perf_counter, process_time
import json
import os
import shutil
import sys

from lanes import count_contract, open_lane
from product_archive import AUTHORISED, archive
from shared import MEMORY_CAP, PROJECT, WAVE, checked, need, pin, read, sha, wire, write


class ReadGate:
    payloads = {".parquet", ".npz", ".npy", ".gz", ".zip", ".zst", ".csv", ".duckdb", ".db", ".sqlite", ".cache"}

    def __init__(self, run, native_root, cache, archive_target=None):
        self.run = run
        self.native_root = native_root
        self.cache = cache
        self.archive_target = archive_target
        self.allowed = set()
        self.forbidden = set()
        self.opens = Counter()
        sys.addaudithook(self.audit)

    def allow(self, *paths):
        self.allowed.update(paths)

    def forbid(self, *paths):
        self.forbidden.update(paths)

    def archive_path(self, path):
        target = self.archive_target
        if target is None:
            return False
        if path.is_relative_to(target) or (path.is_relative_to(AUTHORISED) and path in target.parents):
            return True
        parent = target.parent
        return path.is_relative_to(parent) and path != parent and path.relative_to(parent).parts[0].startswith(
            "." + target.name + "_archive_")

    def audit(self, event, args):
        if event == "fcntl.flock":
            need(self.cache is not None, "No lock in original A/B worker")
            fd = os.fstat(args[0])
            locks = list(self.cache.glob("*/*/writer.lock"))
            need(len(locks) == 1 and (fd.st_dev, fd.st_ino) == (locks[0].stat().st_dev, locks[0].stat().st_ino),
                 "Only the private trajectory writer lock is allowed")
        if event in {"os.mkdir", "os.remove", "os.rmdir", "os.rename", "os.link", "os.symlink"}:
            for name in args[:2 if event in {"os.rename", "os.link", "os.symlink"} else 1]:
                path = Path(os.fsdecode(name)).resolve()
                need(path.is_relative_to(self.run) or self.archive_path(path), "Mutation outside private run " + str(path))
        if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        flags = args[2]
        if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
            need(path.is_relative_to(self.run) or self.archive_path(path), "Write outside private run " + str(path))
        if path in self.forbidden or "dependency_windows" in path.parts:
            raise ValueError("Original quote/forbidden input open " + str(path))
        if path.is_relative_to(self.run) and "trajectory" in path.relative_to(self.run).parts:
            need(self.cache is not None and path.is_relative_to(self.cache), "Cold worker cannot access trajectory cache")
        if path.is_relative_to(PROJECT) and path.suffix in self.payloads:
            need(path in self.allowed or path.is_relative_to(self.native_root)
                 or (self.cache is not None and path.is_relative_to(self.cache)) or self.archive_path(path),
                 "Payload open outside explicit read set " + str(path))
            if path in self.allowed:
                self.opens[str(path)] += 1


def file_bytes(ref):
    return ref["bytes"], ref["sha256"]


def compare(lane, output, offset, gate):
    reference_path = lane.commits[offset]
    ref = read(reference_path)
    current_path = output / f"block_{offset:03d}" / "COMMIT.json"
    current = read(current_path)
    fields = ("binding", "canonical", "dates", "keys", "native", "states")
    difference = [k for k in fields if current[k] != ref[k]]
    need(current["dates"] == lane.days[offset:offset + 4] and current["keys"] == 316 * len(current["dates"]),
         f"Grid divergence at block {offset}")
    need(set(current["tables"]) == set(ref["tables"]) and len(current["tables"]) == 7,
         f"Physical table set divergence at block {offset}")
    diffs = {}
    for kind, current_ref in current["tables"].items():
        original_ref = ref["tables"][kind]
        original_table = reference_path.parent / (kind + ".parquet")
        gate.allow(original_table)
        checked(original_ref, original_table)
        checked(current_ref, current_path.parent / (kind + ".parquet"))
        if file_bytes(current_ref) != file_bytes(original_ref):
            diffs[kind] = dict(original=original_ref, candidate=current_ref)
    original_window = reference_path.parent.parent / "coordinate_window.parquet"
    gate.allow(original_window)
    checked(ref["window"], original_window)
    checked(current["window"], output / "coordinate_window.parquet")
    if file_bytes(current["window"]) != file_bytes(ref["window"]):
        difference.append("coordinate_window")
    row = dict(offset=offset, dates=current["dates"], keys=current["keys"], states=current["states"],
               canonical=current["canonical"], tables=current["tables"], original=pin(reference_path),
               candidate=pin(current_path), differing_fields=difference, differing_tables=diffs)
    return row


def source_copy(lane, out):
    frame = out / "source_frame"
    frame.mkdir(parents=True)
    for original in lane.frames:
        copied = frame / original.name
        with original.open("rb") as source, copied.open("xb") as target:
            shutil.copyfileobj(source, target)
        need(file_bytes(pin(copied)) == file_bytes(pin(original)), "Copied frozen source frame drift")
    need(not list(out.glob("block_*")), "First compute requires empty output")


def journal_rows(output, lane, old, logs, expected_offsets):
    journal, = set(output.glob("RUN_*.jsonl")) - logs
    events = [json.loads(line) for line in journal.read_bytes().splitlines()]
    need(events[0] == dict(event="START", pid=os.getpid(), binding=lane.root["binding"])
         and [v["offset"] for v in events if v["event"] == "BLOCK_COMMITTED"] == expected_offsets
         and all(v["event"] not in {"BEFORE_OPEN", "VERIFIED_BUFFER_AND_FOOTER", "NATIVE_FRAME_COMMITTED"}
                 for v in events), "Actual same-process new blocks and zero raw price opens")
    if len(old) + len(expected_offsets) == 63:
        end = events[-1]
        need(end == dict(event="READY", keys=lane.root["keys"], opened=0, resumed=len(old),
                         published=len(expected_offsets)), "Completed annual journal")
    for offset, previous in old.items():
        checked(previous, output / str(lane.native) / f"block_{offset:03d}" / "COMMIT.json")
    return pin(journal)


def phase(lane, destination, side, done, next_count, gate, receipt):
    output = destination / "runs" / str(lane.native)
    private_native = output / str(lane.native)
    started = perf_counter()
    source_s = 0.0
    if done == 0:
        source_copy(lane, private_native)
        source_s = perf_counter() - started
    prior_offsets = lane.offsets[:done]
    new_offsets = lane.offsets[done:done + next_count]
    old = {offset: pin(private_native / f"block_{offset:03d}" / "COMMIT.json") for offset in prior_offsets}
    need({p.name for p in private_native.glob("block_*")} == {f"block_{offset:03d}" for offset in prior_offsets}
         and not (output / "READY.json").exists() and len(new_offsets) == next_count, "Exact private start")
    logs = set(output.glob("RUN_*.jsonl"))
    annual = lane.run
    cache = None
    if side == "hot":
        from trajectory import HotTrajectory
        cache = HotTrajectory(lane, gate.cache, private_native, done, next_count)
        annual = cache.instrumented_run()
    complete = done + next_count == len(lane.offsets)
    run_wall = perf_counter()
    run_cpu = process_time()
    result = annual(lane.req, output, appointments=list(lane.spec["appointments"].values()),
                    targets=lane.targets, stop_after=None if complete else next_count)
    run_cpu = process_time() - run_cpu
    run_wall = perf_counter() - run_wall
    need(result["complete"] is complete and result["published"] == next_count and result["opens"] == []
         and result["keys"] == sum(316 * len(lane.days[o:o + 4]) for o in lane.offsets[:done + next_count]),
         "Actual computation result")
    t = perf_counter()
    journal = journal_rows(output, lane, old, logs, new_offsets)
    rows = [compare(lane, private_native, offset, gate) for offset in new_offsets]
    elapsed_verify = perf_counter() - t
    common = dict(pid=os.getpid(), native=lane.native, year=lane.req["year"], side=side,
                  input_request_sha256=sha(wire(lane.req)), reference_ready=lane.case["ready"], source_files=[pin(p) for p in lane.frames],
                  raw_price_opens=0, source_copy_s=source_s, prefix_count=done, result=result, journal=journal,
                  new_blocks=rows, native_phase_wall_s=run_wall, native_phase_cpu_s=run_cpu,
                  verification_wall_s=elapsed_verify,
                  calendar=lane.req["calendar"], formula=lane.req["production_profile"],
                  stc=lane.req["stc_profile"], boundary=read(private_native / "source_frame/BOUNDARY.json")["boundary"],
                  original_code=lane.original_code, fixed_b_sample_keys=lane.samples, fixed_b_oracle=lane.oracle,
                  original_b_proofs=lane.proof)
    if any(row["differing_fields"] or row["differing_tables"] for row in rows):
        write(receipt, common | dict(status="DISABLED_OUTPUT_DIFFERENCE",
                                    external_payload_opens=gate.opens, peak_rss=getrusage(RUSAGE_SELF).ru_maxrss))
        return 2
    cache_report = {"status": "DISABLED_IN_ORIGINAL_A"} if cache is None else cache.finish()
    peak = getrusage(RUSAGE_SELF).ru_maxrss
    need(peak < MEMORY_CAP, "Worker exceeded 1 GiB high water")
    write(receipt, common | dict(status="PASS", cache=cache_report, external_payload_opens=gate.opens, peak_rss=peak))
    return 0


def check(lane, source, gate, receipt):
    side = source.name
    label = f"{lane.native}_{side}_06"
    process = read(gate.run / "processes" / (label + ".json"))
    actual = read(checked(process["receipt"]))
    need(process["exit"] == 0 and process["pid"] == actual["pid"] and actual["result"]["complete"]
         and actual["status"] == "PASS", "B archiving requires actual complete computation")
    origin_ready = actual["result"]["ready"]
    archive_clock = perf_counter()
    archive_receipt, ready = archive(source, gate.archive_target, lane, origin_ready)
    archive_wall = perf_counter() - archive_clock
    root = Path(ready["path"]).parent
    frozen = {path: pin(path) for path in root.rglob("*") if path.is_file()}
    source_opens_before_checker = gate.opens.copy()
    clock = perf_counter()
    counts = lane.cold_b(gate.archive_target)
    checker_wall = perf_counter() - clock
    need(counts == count_contract(lane.case)
         and frozen == {path: pin(path) for path in root.rglob("*") if path.is_file()},
         "Original B contract or read-only archived product drift")
    peak = getrusage(RUSAGE_SELF).ru_maxrss
    need(peak < MEMORY_CAP, "B peak RSS cap")
    write(receipt, dict(status="PASS_ORIGINAL_B", pid=os.getpid(), counts=counts, checker_wall_s=checker_wall,
                        archive_wall_s=archive_wall, archive_provenance=archive_receipt,
                        peak_rss=peak, original=lane.proof, ready=ready, source_ready=origin_ready,
                        candidate_cache_reads=0, frozen_samples=lane.samples,
                        setup_external_payload_opens=source_opens_before_checker,
                        checker_external_payload_opens=gate.opens - source_opens_before_checker,
                        read_only_output_files=len(frozen)))
    return 0


def main():
    path, native, side, start, quota, result_name = sys.argv[1:]
    run = Path(path).resolve()
    native, start, quota = int(native), int(start), int(quota)
    need(run.parent == WAVE and run.name.startswith("run_") and run.is_dir()
         and native in {122988, 641950} and side in {"cold", "hot", "b_cold", "b_hot"}
         and Path(result_name).name == result_name, "Exact private worker arguments")
    target = run / str(native) / side.removeprefix("b_")
    archive_target = None
    if side.startswith("b_"):
        archive_name = target.name if result_name == f"{native}_{side}.json" else Path(result_name).stem
        archive_target = AUTHORISED / run.name / str(native) / archive_name
    gate = ReadGate(run, target, run / str(native) / "trajectory" if side == "hot" else None, archive_target)
    lane = open_lane(native, gate)
    receipt = run / "receipts" / result_name
    if side.startswith("b_"):
        return check(lane, target, gate, receipt)
    return phase(lane, target, side, start, quota, gate, receipt)


if __name__ == "__main__":
    raise SystemExit(main())
