"""Exercise a private, recoverable C140 publish of one already-accepted security-year."""
import argparse
from dataclasses import dataclass
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
PACK = HERE.parent
ADAPTER = PACK / "canonical_c140_archive_adapter_candidate"
V2 = ADAPTER / "bundle3_extension_candidate"
LABEL, NATIVE, YEAR = "2010-122760", 122760, "2010"
KEYS, SAMPLES, BLOCKS, MEMBERS = 7268, 8, 6, 52
B_SHA = "1657aa0126baf5f6291c814bb282fb3e148fb8e965c3c5ae75af09b780451c97"
CAPACITY_SHA = "cf7212a3dcf7ad87c508b681fce16115b73e257baa8b588f66593b5536e613f7"
SELECTION_SHA = "467c1b44489ca55a327dc9b3eaf7915f5179d6589ce39065d0d4dfeec0769e06"
V2_SHA = "84cc75467238a92b8d776673d7af0acc679339344b187f7cc11f4628e03b71a5"
VERSION_SHA = "2834044adc04b78f73c7772c2a2cbbeaceb57c7828e91ab19384bcf383db0627"
LIMIT = 8 << 20
BUDGET = 32 << 20
ZSTD = "/opt/homebrew/bin/zstd"


def need(valid, reason):
    if not valid:
        raise ValueError(reason)


def wire(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def location(path):
    need(path.is_absolute() and path.resolve() == path and path.is_file(), "CANONICAL_FILE_REQUIRED:" + str(path))
    with path.open("rb") as file:
        raw = file.read(LIMIT + 1)
    need(len(raw) <= LIMIT, "SCOPE_FILE_CAP:" + str(path))
    return raw


def pin(path, raw=None):
    raw = location(path) if raw is None else raw
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def checked(path, expected):
    raw = location(path)
    observed = pin(path, raw)
    need((observed == expected if isinstance(expected, dict) else observed["sha256"] == expected),
         "FILE_PIN_DRIFT:" + str(path))
    return raw


def exact(ref):
    return json.loads(checked(Path(ref["path"]), ref))


def write(path, raw):
    with path.open("xb") as file:
        file.write(raw)
        file.flush()
        os.fsync(file.fileno())


def syncdir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def load(path, digest, name=None):
    raw = checked(path, digest)
    label = name or "_future_c140_" + path.stem
    spec = spec_from_file_location(label, path)
    module = module_from_spec(spec)
    sys.modules[label] = module
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


def boundary(event, args):
    if event.startswith("socket.") or event in ("fcntl.flock", "fcntl.lockf", "os.symlink", "os.link"):
        raise PermissionError("PRIVATE_OFFLINE_NO_PRODUCTION_LEASE_OR_LINK")
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0]))
        flags = args[2] or 0
        if path.is_absolute():
            need(not path.name.endswith(".lock"), "NO_LOCK_BODY")
        if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            need((path.is_absolute() and path.resolve().is_relative_to(HERE)) or path == Path(os.devnull),
                 "PRIVATE_WRITE_ROOT_REQUIRED:" + str(path))
        if path.is_absolute() and not path.resolve().is_relative_to(HERE):
            permitted_roles = {".py", ".pyc", ".json", ".zst"}
            if path.is_relative_to(PACK) and path.suffix == ".parquet":
                need(path.is_relative_to(V2 / "jobs"), "ONLY_ORIGINAL_SEALED_RECOVERY_PRODUCT")
            elif path.is_relative_to(PACK.parents[5]):
                need(path.suffix in permitted_roles or flags & os.O_DIRECTORY,
                     "UNAPPROVED_ORIGINAL_DATA_OPEN:" + str(path))
    if event in ("os.rename", "os.remove", "os.rmdir", "os.mkdir"):
        paths = args[:2] if event == "os.rename" else args[:1]
        for part in paths:
            path = Path(os.fsdecode(part))
            if path.is_absolute():
                need(path.resolve().is_relative_to(HERE), "PRIVATE_MUTATION_REQUIRED:" + str(path))
    if event == "subprocess.Popen":
        permitted = {sys.executable, ZSTD}
        need(os.fsdecode(args[0]) in permitted, "ONLY_LOCAL_C140_AND_ZSTD_SUBPROCESS")


def c140():
    versioned = load(V2 / "versioned_entry_v2.py", V2_SHA)
    v1 = versioned.load_v1()
    replay, candidate, originals = v1.core()
    return versioned, v1, replay, candidate, originals


def frame_tool():
    load(PACK / "probe.py", "4f421ad01f987665b4cd0832f4584fb9ebdce81a9e09fb65e0a1703f2e60f702", "probe")
    load(PACK / "parquet_spans.py", "021326b937e7619f63ac358d79fef290d06bf086f0dc9d2e39108305cb9be594", "parquet_spans")
    frame = load(PACK / "parquet_frame_repack.py", "4ccc615d3e8e40f231c02d48dbe3679853eefe1ca57ab036020d14b966bde794")
    need(frame.ZSTD == ZSTD, "FROZEN_ZSTD_COMMAND_DRIFT")
    frame.CAP = LIMIT
    frame.LIMIT = LIMIT
    return frame


def attest_phase(entry, role):
    start, wait = exact(entry["launch"]), exact(entry["wait"])
    need(start["pid"] == entry["pid"] == wait["pid"] and wait["native_exit"] == 0
         and f"{role}.launch.json" == Path(entry["launch"]["path"]).name
         and f"{role}.exit.json" == Path(entry["wait"]["path"]).name, "ORIGINAL_NATIVE_PHASE_RECEIPT_DRIFT:" + role)
    return exact(entry["receipt"])


def source_product():
    versioned, v1, replay, _, originals = c140()
    extension = json.loads(checked(V2 / "FINAL_READBACK.json", versioned.EXTENSION_SHA))
    prior = extension["prior_cold_seal"]
    need(Path(prior["path"]) == replay.COLD / "FINAL_READBACK.json" and prior["sha256"] == v1.COLD_SEAL_SHA
         and extension["parent_v1_controller_acceptance"]["sha256"] == versioned.V1_CONTROLLER_SHA,
         "EXACT_V2_PRIOR_COLD_AUTHORITY")
    history = exact(prior)
    exact(extension["parent_v1_controller_acceptance"])
    released = json.loads(checked(V2 / "VERSION_RELEASE.json", VERSION_SHA))
    need(released["official_writes"] == 0 and released["official_credit"] == 0, "WRONG_V2_CANDIDATE_AUTHORITY")
    archives = [row["archive"] for row in history["bundles"] + extension["bundles"]]
    need(len(archives) == 3 and len({ref["sha256"] for ref in archives}) == 3
         and all(Path(ref["path"]).is_file() and Path(ref["path"]).stat().st_size == ref["bytes"] for ref in archives),
         "THREE_SEALED_ARCHIVE_REFERENCES_REQUIRED")
    options = json.loads(checked(V2 / "EXAMPLES.json", "08a9c7381056d9253663a8d33adb67f886a20469d0cedeb4acf0b5f916d05366"))[LABEL]
    paths = {"scope", "b-receipt", "expected", "archive", "restored-root"}
    args = SimpleNamespace(**{k.replace("-", "_"): Path(v) if k in paths else v for k, v in options.items()})
    replay.COLD = V2
    v1.COLD_SEAL_SHA, v1.COLD_CODE_SHA = versioned.EXTENSION_SHA, versioned.EXTENSION_CODE_SHA
    product = v1.bind(args, replay, originals)
    a_b, = [record for record in extension["archive_original_AB"] if record["scope"] == LABEL]
    a, = a_b["records_A"]
    b = a_b["record_B"]
    attest_phase(a, "compute")
    check = attest_phase(b, "check")
    need(a["complete"] is True and a["keys"] == KEYS and b["samples"] == SAMPLES
         and a_b["ready"] == a["ready"] == check["ready"] == product.previous["ready"]
         and b["receipt"] == product.previous_ref and b["receipt"]["sha256"] == B_SHA
         and product.selected["year"] == YEAR and product.selected["native"] == NATIVE
         and product.selected["blocks"] == BLOCKS and product.selected["keys"] == KEYS
         and check == product.previous and product.ns2_row_context is None, "REAL_COMPLETE_SAMPLE_A_B_REQUIRED")
    source_manifest = json.loads(product.manifest)
    selected_scope, = [entry for entry in source_manifest["scopes"] if entry["label"] == LABEL]
    manifest = {"format": source_manifest["format"], "scopes": [selected_scope],
                "members": {name: obj for name, obj in source_manifest["members"].items() if name.startswith(LABEL + "/")}}
    need(len(manifest["members"]) == MEMBERS and sum(x["bytes"] for x in manifest["members"].values()) < LIMIT,
         "PRIVATE_SINGLE_COMPLETE_SECURITY_YEAR_BUDGET")
    inputs = {"label": LABEL, "year": YEAR, "native": NATIVE, "logical": str(product.logical), "keys": KEYS,
              "samples": SAMPLES, "blocks": BLOCKS, "previous": product.previous_ref, "request": product.request,
              "targets": product.targets, "expected": product.previous["expected"], "spec": product.oracle["prespecified"],
              "scope_release": product.scope_release, "original_A_B": a_b, "archive_seals": archives,
              "old_cold_readback": pin(V2 / "verification-001/2010-122760/RESULT.json",
                                      checked(V2 / "verification-001/2010-122760/RESULT.json",
                                              "7770ed1e80bc4c9374ee6842f442130cef92408e33f6c13d764477b7a16d8e12")),
              "historical_sample_replay": True, "formal_credit": 0}
    return product, replay, manifest, inputs


def native_check(directory, inputs_sha, manifest_sha, content):
    _, v1, replay, candidate, originals = c140()
    data = checked(directory / "manifest.json", manifest_sha)
    inputs = json.loads(checked(directory / "inputs.json", inputs_sha))
    previous = exact(inputs["previous"])
    scope_release = exact(inputs["scope_release"])
    oracle, spec = exact(inputs["expected"]), exact(inputs["spec"])
    need(inputs["previous"]["sha256"] == B_SHA and inputs["label"] == LABEL and inputs["year"] == YEAR
         and inputs["native"] == NATIVE and previous["expected"] == inputs["expected"]
         and oracle["prespecified"] == inputs["spec"] and scope_release["effects"] is False,
         "MIXED_SECURITY_YEAR_INPUTS")
    selected = {"year": YEAR, "native": NATIVE, "blocks": BLOCKS, "b": {"samples": SAMPLES}}
    product = v1.Product(selected, Path(inputs["logical"]), content, data, {}, previous, inputs["previous"],
                         inputs["scope_release"], inputs["request"], spec, oracle,
                         {int(key): days for key, days in inputs["targets"].items()}, None)
    v1.isolate_reads(product, replay)
    result = v1.invoke_product(product, replay, candidate, originals)
    need(result["structure"]["checked"] == KEYS and result["numeric"]["checked"] == SAMPLES,
         "NATIVE_STRUCTURE_OR_FIXED_SAMPLE_DRIFT")
    return {"status": "ORIGINAL_C140_NATIVE_READBACK_PASSED", "scope": LABEL, "pid": os.getpid(),
            "checks": result, "input_sha256": inputs_sha, "manifest_sha256": manifest_sha,
            "source_product_read_fallback": False, "formal_credit": 0}


def run_checker(directory, content):
    d = pin(directory / "inputs.json")["sha256"]
    m = pin(directory / "manifest.json")["sha256"]
    argv = [sys.executable, "-I", "-B", str(Path(__file__).resolve()), "native-check",
            str(directory), d, m, str(content)]
    child = subprocess.run(argv, env=os.environ | {"OPENBLAS_NUM_THREADS": "1", "OMP_NUM_THREADS": "1",
                                                 "VECLIB_MAXIMUM_THREADS": "1", "MKL_NUM_THREADS": "1"},
                           capture_output=True, text=True, check=False, timeout=120)
    need(child.returncode == 0 and not child.stderr, "ACTUAL_ORIGINAL_C140_CHECK_FAILED:" + child.stderr[-1200:] + child.stdout[-800:])
    result = json.loads(child.stdout)
    need(result["status"] == "ORIGINAL_C140_NATIVE_READBACK_PASSED" and result["scope"] == LABEL
         and result["manifest_sha256"] == m and result["input_sha256"] == d, "ACTUAL_ORIGINAL_C140_CHECK_MISMATCH")
    return {"argv": argv, "actual_exit": child.returncode, "stdout": result}


def allocation(root):
    file_map = {}
    for path in root.rglob("*"):
        if path.is_file():
            info = path.stat()
            file_map[info.st_dev, info.st_ino] = (info.st_size, info.st_blocks * 512)
    return {"files": len(file_map), "logical_bytes": sum(item[0] for item in file_map.values()),
            "allocated_bytes": sum(item[1] for item in file_map.values())}


@dataclass
class Measure:
    root: Path
    checkpoints: list

    def add(self, stage):
        measured = allocation(self.root)
        need(measured["allocated_bytes"] <= BUDGET, "PRIVATE_FILESYSTEM_BUDGET_EXCEEDED:" + stage)
        self.checkpoints.append({"stage": stage, **measured})

    @property
    def peak(self):
        return max(row["allocated_bytes"] for row in self.checkpoints)


def job_path(label):
    need(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,49}", label), "INVALID_PRIVATE_JOB_LABEL")
    path = HERE / "jobs" / label
    need(path.resolve() == path and path.is_relative_to(HERE), "PRIVATE_JOB_PATH_REQUIRED")
    return path


def store_scratch(job):
    return TemporaryDirectory(dir=job, prefix="scratch-")


def copy_real_product(product, replay, manifest, target):
    target.mkdir()
    data = wire(manifest)
    existing = replay.ArchiveProduct(product.manifest, sha256(product.manifest).hexdigest(),
                                     logical_root=product.logical, custody_root=product.content.parent.parent,
                                     content_root=product.content)
    with existing.opened():
        for name, ref in manifest["members"].items():
            path = target / name
            need(path.resolve() == path and path.is_relative_to(target), "PRIVATE_MEMBER_PATH")
            path.parent.mkdir(parents=True, exist_ok=True)
            expected = {"path": ref["original"], "bytes": ref["bytes"], "sha256": ref["sha256"]}
            write(path, existing.read(expected, LIMIT))
        existing.require_complete()
    return data


def pack_frame(frame, manifest, content, scratch, destination, measure):
    container = scratch / "full.frame"
    frame.write_sample(manifest, content, container)
    measure.add("complete_temporary_product_and_raw_frame")
    command = [ZSTD, "-q", "-T1", "-19", "--long=25", "-c", str(container)]
    with destination.open("xb") as archive:
        child = subprocess.run(command, stdout=archive, stderr=subprocess.PIPE, check=False, timeout=45)
        archive.flush()
        os.fsync(archive.fileno())
    need(child.returncode == 0 and not child.stderr and destination.stat().st_size < LIMIT, "NATIVE_ZSTD_WRITE_FAILED")
    measure.add("raw_frame_packed_frame_and_temporary_product")
    container.unlink()
    return child.returncode


def discard_interrupted_scratch(job):
    residue = sorted(job.glob("scratch-*"))
    for path in residue:
        need(path.parent == job and path.resolve() == path and path.is_dir()
             and re.fullmatch(r"scratch-[a-z0-9_]{8}", path.name),
             "INVALID_PRIVATE_SCRATCH_REQUIRES_PRESERVATION")
        shutil.rmtree(path)
    return [path.name for path in residue]


def crash(job, name, measure, **extra):
    checkpoint = {"status": name, "pid": os.getpid(), "scope": LABEL, "peak": measure.peak,
                  "checkpoints": measure.checkpoints, **extra}
    write(job / (name + ".json"), wire(checkpoint))
    syncdir(job)
    os.kill(os.getpid(), signal.SIGKILL)


def object_seal(path):
    rec = json.loads(location(path / "seal.json"))
    original = pin(Path(rec["source"]["path"]))
    need(rec["scope"] == LABEL and rec["source"] == original and original["sha256"] == B_SHA
         and rec["keys"] == KEYS and rec["samples"] == SAMPLES
         and rec["stage_check"]["actual_exit"] == 0 and rec["archive_restore"]["members"] == MEMBERS
         and rec["stage_check"]["stdout"]["manifest_sha256"] == rec["manifest"]["sha256"]
         and rec["stage_check"]["stdout"]["input_sha256"] == rec["inputs"]["sha256"]
         and rec["archive_restore"]["archive_sha256"] == rec["frame"]["sha256"]
         and all(rec[key]["path"] == item and pin(path / item) | {"path": item} == rec[key]
                 for item, key in (("frame.zst", "frame"), ("manifest.json", "manifest"), ("inputs.json", "inputs"))),
         "SEALED_OBJECT_OR_NATIVE_CHECK_DRIFT")
    return rec


def create_object(job, dest, measure, crash_after_staging):
    frame = frame_tool()
    product, replay, manifest, inputs = source_product()
    with store_scratch(job) as temporary:
        scratch = Path(temporary)
        staged = scratch / "object"
        staged.mkdir()
        raw_content = scratch / "complete-content"
        data = copy_real_product(product, replay, manifest, raw_content)
        write(staged / "inputs.json", wire(inputs))
        write(staged / "manifest.json", data)
        measure.add("complete_private_original_product")
        if crash_after_staging:
            crash(job, "ACTUAL_CRASH_POINT_COMPLETE_STAGING_BEFORE_CHECK", measure, scratch=scratch.name)
        native = run_checker(staged, raw_content)
        packed_exit = pack_frame(frame, manifest, raw_content, scratch, staged / "frame.zst", measure)
        cold = scratch / "prepublication-cold"
        count = frame.restore_sample(staged / "frame.zst", [ZSTD, "-dc"], cold, manifest)
        need(count == MEMBERS, "NEW_ARCHIVE_RESTORES_EXACT_MEMBER_SET")
        measure.add("complete_product_plus_archive_plus_digest_verified_restore")
        stable = {key: pin(staged / name) | {"path": name}
                  for key, name in (("frame", "frame.zst"), ("manifest", "manifest.json"), ("inputs", "inputs.json"))}
        seal = {"scope": LABEL, "source": inputs["previous"], "keys": KEYS, "samples": SAMPLES, "blocks": BLOCKS,
                "archive_format": "TECH265-FRAME-REPACK-V2", "stage_check": native,
                "archive_restore": {"members": count, "archive_sha256": stable["frame"]["sha256"]},
                "zstd_exit": packed_exit, **stable}
        write(staged / "seal.json", wire(seal))
        measure.add("all_payloads_and_verified_seal")
        syncdir(staged)
        dest.parent.mkdir(exist_ok=True)
        os.rename(staged, dest)
        syncdir(dest.parent)
    measure.add("durable_archive_object_temporary_payload_removed")


def register(job, crash_after_seal, crash_after_staging):
    job.mkdir(parents=True, exist_ok=True)
    need(shutil.disk_usage(job).free >= (8 << 30) + BUDGET, "PRIVATE_VOLUME_EXECUTION_FLOOR")
    measure = Measure(job, [])
    measure.add("initial")
    capacity = json.loads(checked(PACK / "CONTROLLER_CAPACITY_READBACK_2128.json", CAPACITY_SHA))
    database = job / "catalog.sqlite3"
    dest = job / "objects" / LABEL
    with sqlite3.connect(database, timeout=4) as db:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("CREATE TABLE IF NOT EXISTS archive_catalog(scope TEXT PRIMARY KEY, identity TEXT NOT NULL, seal_sha TEXT NOT NULL)")
        db.commit()
        db.execute("BEGIN IMMEDIATE")
        removed = discard_interrupted_scratch(job)
        prior = db.execute("SELECT identity, seal_sha FROM archive_catalog WHERE scope=?", (LABEL,)).fetchone()
        if prior:
            seal = object_seal(dest)
            need(prior == (B_SHA, pin(dest / "seal.json")["sha256"]), "MIXED_EXISTING_CATALOG_ROW")
            outcome = "ALREADY_PUBLISHED"
        else:
            complete = dest.is_dir()
            if not complete:
                create_object(job, dest, measure, crash_after_staging)
            seal = object_seal(dest)
            if crash_after_seal:
                crash(job, "ACTUAL_CRASH_POINT_AFTER_DURABLE_OBJECT_BEFORE_CATALOG", measure,
                      object_seal=pin(dest / "seal.json"))
            db.execute("INSERT INTO archive_catalog(scope, identity, seal_sha) VALUES(?,?,?)",
                       (LABEL, B_SHA, pin(dest / "seal.json")["sha256"]))
            measure.add("sqlite_precommit_including_private_journal")
            outcome = "RECOVERED_AND_PUBLISHED" if complete else "PUBLISHED"
        db.commit()
    syncdir(job)
    measure.add("durable_catalog_and_archive_only")
    physical = allocation(dest)
    return {"status": outcome, "scope": LABEL, "keys": KEYS, "fixed_samples": SAMPLES,
            "peak_checkpoint_allocated_bytes": measure.peak, "checkpoints": measure.checkpoints,
            "archive_object": physical, "whole_private_job_after": allocation(job),
            "budget_bytes": BUDGET, "interrupted_private_scratch_removed": removed, "archive_frame_file": pin(dest / "frame.zst"),
            "source_sha256": seal["source"]["sha256"],
            "capacity_comparison_at_2128_bytes_per_remaining_key": capacity["available_bytes_per_remaining_key_at_execution_floor"],
            "formal_credit": 0}


def lookup(job, scope):
    database = job / "catalog.sqlite3"
    need(database.is_file(), "CATALOG_UNPUBLISHED")
    with sqlite3.connect(database.as_uri() + "?mode=ro", uri=True) as db:
        found = db.execute("SELECT identity, seal_sha FROM archive_catalog WHERE scope=?", (scope,)).fetchone()
    need(scope == LABEL and found is not None, "SCOPE_NOT_PUBLISHED")
    dest = job / "objects" / scope
    seal = object_seal(dest)
    need(found == (B_SHA, pin(dest / "seal.json")["sha256"]), "CATALOG_SEAL_MISMATCH")
    return dest, seal


def cold_read(job, scope, mixed):
    dest, seal = lookup(job, scope)
    measure = Measure(job, [])
    measure.add("published_only_before_cold_read")
    content_manifest = json.loads(checked(dest / "manifest.json", seal["manifest"]["sha256"]))
    if mixed:
        selection = json.loads(checked(PACK / "frame_repack_expanded_candidate/SELECTION.json", SELECTION_SHA))
        wrong, = [row for row in selection["scopes"] if row["label"] == "2025-641950"]
        content_manifest["members"] = {name: {"original": pin["path"], "bytes": pin["bytes"], "sha256": pin["sha256"]}
                                       for name, pin in wrong["members"].items()}
    frame = frame_tool()
    with store_scratch(job) as scratch:
        target = Path(scratch) / "cold-content"
        members = frame.restore_sample(dest / "frame.zst", [ZSTD, "-dc"], target, content_manifest)
        need(not mixed and members == MEMBERS, "MIXED_BATCH_OR_SCOPE_FRAME")
        measure.add("new_frame_restore_for_native_cold_check")
        result = run_checker(dest, target)
    measure.add("archive_only_after_native_reader")
    return {"status": "REOPENED_CATALOG_AND_COLD_C140_PASSED", "scope": scope,
            "archive_frame": pin(dest / "frame.zst"), "native_readback": result,
            "members": members, "peak_checkpoint_allocated_bytes": measure.peak,
            "checkpoints": measure.checkpoints, "formal_credit": 0}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="action", required=True)
    publish = modes.add_parser("publish")
    publish.add_argument("job")
    injection = publish.add_mutually_exclusive_group()
    injection.add_argument("--crash-after-seal", action="store_true")
    injection.add_argument("--crash-after-staging", action="store_true")
    for action in ("lookup", "read", "probe-mixed"):
        sub = modes.add_parser(action)
        sub.add_argument("job")
        sub.add_argument("scope", nargs="?", default=LABEL)
    child = modes.add_parser("native-check")
    child.add_argument("directory", type=Path)
    child.add_argument("inputs_sha")
    child.add_argument("manifest_sha")
    child.add_argument("content", type=Path)
    args = parser.parse_args()
    sys.addaudithook(boundary)
    if args.action == "native-check":
        need(args.directory.resolve() == args.directory and args.content.resolve() == args.content
             and args.directory.is_relative_to(HERE / "jobs") and args.content.is_relative_to(HERE / "jobs"),
             "NATIVE_CHECK_REQUIRES_PRIVATE_ARCHIVE_PATHS")
        return native_check(args.directory, args.inputs_sha, args.manifest_sha, args.content)
    job = job_path(args.job)
    if args.action == "publish":
        return register(job, args.crash_after_seal, args.crash_after_staging)
    if args.action == "lookup":
        dest, seal = lookup(job, args.scope)
        return {"status": "CATALOG_LOOKUP_PUBLISHED", "scope": seal["scope"], "keys": seal["keys"],
                "fixed_samples": seal["samples"], "frame": pin(dest / "frame.zst"), "manifest": seal["manifest"]}
    database = job / "catalog.sqlite3"
    need(database.is_file(), "CATALOG_UNPUBLISHED")
    with sqlite3.connect(database.as_uri() + "?mode=rw", uri=True, timeout=4) as writer:
        writer.execute("BEGIN IMMEDIATE")
        discard_interrupted_scratch(job)
        return cold_read(job, args.scope, args.action == "probe-mixed")


if __name__ == "__main__":
    try:
        result = main()
    except (AssertionError, OSError, TypeError, ValueError, KeyError, subprocess.SubprocessError, sqlite3.Error) as error:
        print(json.dumps({"status": "PRIVATE_LIFECYCLE_REFUSED", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(75)
    print(json.dumps(result, ensure_ascii=False, indent=2))
