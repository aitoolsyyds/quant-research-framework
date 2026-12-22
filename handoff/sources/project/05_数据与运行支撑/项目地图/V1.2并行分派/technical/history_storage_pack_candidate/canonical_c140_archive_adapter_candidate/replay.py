"""Reproduce the formal checker on the recovered 2010 / 109505 outcome."""
import argparse
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import resource
import shutil
import sys
import time
from types import ModuleType, SimpleNamespace

from archive_product import ArchiveProduct, need

HERE = Path(__file__).resolve().parent
PROJECT = next(p for p in HERE.parents if p.name == "量化研究")
PACK = HERE.parent
EXPANDED = PACK / "frame_repack_expanded_candidate"
COLD = EXPANDED / "cross_root_restore_candidate"
RESTORED = COLD / "jobs/supervised-bundle-1-rzxcp5a9/content"
FACTOR = PROJECT / "因子研究与量化选股"
PIPELINE = FACTOR / "本地自动流水线_2026-12-03"
ADAPTER = PIPELINE / "technical_adapter/price265_full_native_adapter_v1"
UPSTREAM_CODE_SEAL = ADAPTER.parent / "price_production_adopted_stc/delivery_manifest.json"
WIRE = PIPELINE / "tech265_capacity_checkpoint_wire_v2"
CODEC = (FACTOR / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
         / "C_技术265列式有界对照入口_v140/codec.py")
OWNER = (FACTOR / "Goal接手推进_2026-12-03/technical_generic_scope_execution_v2/scopes"
         / "bucket_01/2010")
LOGICAL = OWNER / "runs/109505"
STC = PIPELINE / "validation/price265_2010_44/stc_supplement/stc_reference.py"
LABEL = "2010-109505"
NATIVE = 109505
ARCHIVE_SHA = "7ba93a5c7bd82af70ab7b0c699d518468893d327fd41413a993f674b355c57a5"
MANIFEST_SHA = "45b52f33b0cf403262b315ec50a1de924f1fab2e53f96087a400a2e72e1cf981"
CODE = {
    ADAPTER / "compact.py": ("7786571189dbb84aa8d539f231dc0b5623408f5a3e58eaf9f3ff91da2397942e",
                            "34c864614671373ae87ef1b08832c03211af23453b87801800ddfdb89a8422a2"),
    ADAPTER / "entry.py": ("7df1915def3d80b27e05aefcac2fffed42161f0c2df4af07a8acb1a6b975015f",
                           "bd778a925f72ec1d70fd75ca9de299616808230cefdc27464c3507a2a93cfc80"),
    CODEC: ("b57d84579b85fb7cbdcaaecdcd45417829256021f8ff99f61e13f7d32822e30e",
            "48e28cf657fe52438bef2b1bd663c8ed3de5a1ccb5c450c4e72b32064ebf9b08"),
    WIRE / "wire_book.py": ("dfc1d3fa4dbb7c9c331bc285e6868304a911b4868859162c189a45c5d77bbefa",),
    STC: ("ee21c834027e5faa5364521c0765db72965d244ebd1fad64237fa696d1bd7a76",),
}


def wire(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(raw):
    return sha256(raw).hexdigest()


def pinned(path, expected):
    need(path == path.resolve(strict=True), "REPLAY_CANONICAL_PATH")
    raw = path.read_bytes()
    if isinstance(expected, str):
        need(digest(raw) == expected, "REPLAY_SOURCE_SHA: " + str(path))
    else:
        need(dict(path=str(path), bytes=len(raw), sha256=digest(raw)) == expected,
             "REPLAY_PROOF_PIN: " + str(path))
    return raw


def load(path, name, raw=None):
    if raw is None:
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    else:
        module = ModuleType(name)
        module.__file__ = str(path)
        sys.modules[name] = module
        exec(compile(raw, str(path), "exec"), vars(module))
    return module


def write(path, payload):
    with path.open("xb") as output:
        output.write(payload)


def receipt_inputs():
    helper = COLD / "restore_bundle.py"
    restore = load(helper, "_existing_frame_cold_restore",
                   pinned(helper, "74c622168f03a6dbb8b823bf3a3a221925829efe174f830f92324fc18381ee8c"))
    sealed_path = COLD / "FINAL_READBACK.json"
    sealed = json.loads(pinned(sealed_path, "1ac9602de46fd3a6021c38e43a8a18b642ab983dbcc09cb6d9716fd57699b962"))
    bundle, = (row for row in sealed["bundles"] if row["bundle"] == "bundle-1")
    archive_path, archive_ref, _, manifest, _ = restore.preflight("bundle-1", None, ARCHIVE_SHA)
    need(bundle["archive"] == archive_ref and Path(bundle["content_root"]) == RESTORED,
         "REPLAY_PRIOR_FRAME_CUSTODY")
    pinned(archive_path, archive_ref)
    previous = json.loads(pinned(Path(bundle["complete"]["path"]), bundle["complete"]))
    need(previous["keys"] == bundle["keys"]
         and previous["sha_verified_files_before_after_c140"] == len(manifest["members"])
         and previous["same_device_as_archive"] is True, "REPLAY_PRIOR_RESTORE_WITNESS")
    raw = wire(manifest)
    need(digest(raw) == MANIFEST_SHA, "REPLAY_MANIFEST_SHA")
    source = next(row for row in manifest["scopes"] if row["label"] == LABEL)
    need(source["original_root"] == str(LOGICAL) and source["keys"] == 79_632 and source["blocks"] == 63,
         "REPLAY_EXPECTED_YEAR_SCOPE")
    selection = json.loads(pinned(EXPANDED / "SELECTION.json", restore.VETTED[EXPANDED / "SELECTION.json"]))
    selected = next(row for row in selection["scopes"] if row["label"] == LABEL)
    return raw, archive_ref, selected


def frozen_inputs(selected):
    previous_ref = selected["b"]["receipt"]
    previous = json.loads(pinned(Path(previous_ref["path"]), previous_ref))
    release = json.loads(pinned(OWNER / "PRODUCTION_RELEASE.json",
                               "b96f4101bcec044bae992809156c0b9ce3c5ee88e56e74db96087c9f4f66e2d3"))
    pins = {ref["path"]: ref for ref in release["pins"]}
    paths = {n: OWNER / (n + ".json") for n in
             ("EXPECTED_READY", "SCOPE_READY", "TARGETS", "PRESPECIFIED_READY")}
    oracle, scope, target, prespecified = [
        json.loads(pinned(path, pins[str(path)])) for path in paths.values()
    ]
    need(previous["expected"] == pins[str(paths["EXPECTED_READY"])]
         and previous["checker_source"] == pins[str(ADAPTER / "entry.py")]
         and previous["counts"]["numeric"]["checked"] == selected["b"]["samples"] == 16
         and oracle["before_production"] is True, "REPLAY_EXISTING_INDEPENDENT_NUMERIC_SCOPE")
    complete, = (r for r in scope["input_controls"] if Path(r["path"]).name == "INPUT_COMPLETE.json")
    days = target["targets"][str(NATIVE)]
    request = dict(
        target_sha256=digest(wire({str(NATIVE): days})), chunk_days=4,
        input_manifest_sha256=digest(wire([pins[str(paths[n])] for n in
                                         ("SCOPE_READY", "TARGETS", "PRESPECIFIED_READY", "EXPECTED_READY")]
                                        + [complete, *scope["parts"]])),
    )
    dependencies = oracle["ordered_dependencies"]
    need(Path(dependencies["path"]) == OWNER / "ordered_sample_dependencies.json",
         "REPLAY_EXACT_FROZEN_DEPENDENCY_OUTPUT")
    return previous_ref, previous, dependencies, request, prespecified, oracle, {NATIVE: days}


def read_boundary(work, dependency):
    blocked = []

    def audit(event, args):
        if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf", "subprocess.Popen"}:
            blocked.append(event)
            raise PermissionError("REPLAY_READ_ONLY_OFFLINE:" + event)
        if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        original = Path(os.fsdecode(args[0]))
        flags = args[2]
        write_flags = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
        if not original.is_absolute():
            need(len(original.parts) == 1 and original.name != ".." and not flags & write_flags,
                 "REPLAY_ANCHORED_MEMBER_ONLY")
            return
        # The test fixture may deliberately contain a symlink out of its archive content root.
        relative_write = original.is_relative_to(work)
        if flags & write_flags:
            need(relative_write and original.resolve().is_relative_to(work), "REPLAY_PRIVATE_WRITES_ONLY")
            return
        given = original.resolve()
        if not given.is_relative_to(PROJECT):
            return
        allowed = ((given == COLD / "jobs" and flags & os.O_DIRECTORY)
                   or given.is_relative_to(RESTORED) or given.is_relative_to(HERE)
                   or given.is_relative_to(PROJECT / ".venv-qlib") or given in {dependency, UPSTREAM_CODE_SEAL}
                   or (given.is_relative_to(FACTOR) and given.suffix in {".py", ".pyc"}))
        if not allowed or given.name.endswith(".lock"):
            blocked.append(str(given))
            raise PermissionError("REPLAY_REFUSES_PRODUCTION_BODY:" + str(given))

    sys.addaudithook(audit)
    return blocked


def read_file(path, cap):
    need(path.resolve(strict=True) == path, "REPLAY_LEGACY_CANONICAL")
    with path.open("rb") as source:
        raw = source.read(cap + 1)
    need(len(raw) <= cap, "REPLAY_LEGACY_CAP")
    return raw


def path_pin(path, raw=None):
    if raw is None:
        raw = read_file(path, 16 << 20)
    return dict(path=str(path), bytes=len(raw), sha256=digest(raw))


def readonly_base(codec, dependency, legacy=None):
    def consume(ref, limit):
        path = Path(ref["path"])
        need(path == Path(dependency["path"]) and ref == dependency and ref["bytes"] <= limit,
             "REPLAY_ONLY_BOUND_FROZEN_B_DEPENDENCIES")
        return pinned(path, ref)

    def pin(path):
        need(legacy is not None and path.is_relative_to(legacy), "REPLAY_PROHIBITS_LOGICAL_PATH_OPEN")
        return path_pin(path)

    def obj(ref):
        need(legacy is not None and Path(ref["path"]).is_relative_to(legacy),
             "REPLAY_PROHIBITS_LOGICAL_PATH_OPEN")
        return json.loads(pinned(Path(ref["path"]), ref))

    return SimpleNamespace(runtime=lambda _: (None, codec, None, None), consume=consume, pin=pin, obj=obj)


def make_legacy(source, target):
    """Use unchanged tables and rebuild only local locator pins, from leaf to READY."""
    shutil.copytree(source, target)
    native = target / str(NATIVE)
    coord = path_pin(native / "coordinate_window.parquet")
    ready_path = target / "READY.json"
    native_ready_path = native / "READY.json"
    ready = json.loads(ready_path.read_bytes())
    native_ready = json.loads(native_ready_path.read_bytes())
    refs = []
    for ref in native_ready["blocks"]:
        old = Path(ref["path"])
        commit_path = native / old.parent.name / old.name
        commit = json.loads(commit_path.read_bytes())
        commit["window"] = coord
        commit["tables"] = {k: v | {"path": str(commit_path.parent / (k + ".parquet"))}
                            for k, v in commit["tables"].items()}
        commit_path.write_bytes(wire(commit))
        refs.append(path_pin(commit_path))
    native_ready["blocks"] = refs
    native_ready_path.write_bytes(wire(native_ready))
    ready["natives"] = [path_pin(native_ready_path)]
    ready_path.write_bytes(wire(ready))


def expect_rejection(name, func, marker):
    started = time.monotonic()
    try:
        func()
    except (ValueError, OSError) as error:
        detail = str(error)
        need(marker in detail, "REPLAY_WRONG_REFUSAL:" + name + ":" + detail)
        return dict(case=name, reason=detail, seconds=time.monotonic() - started)
    raise ValueError("REPLAY_UNEXPECTED_SUCCESS:" + name)


def boundary_checks(work, manifest, entry, codec, raw_compact, checker, args, dependency):
    output = []
    source = RESTORED / LABEL
    private = work / "faults"
    fixture = private / LABEL
    fixture.mkdir(parents=True)
    native = fixture / str(NATIVE)
    native.mkdir()
    for rel in ("SCOPE.json", "READY.json", f"{NATIVE}/READY.json", f"{NATIVE}/coordinate_window.parquet"):
        shutil.copyfile(source / rel, fixture / rel)
    ready = json.loads((native / "READY.json").read_bytes())
    first = Path(ready["blocks"][0]["path"]).parent.name
    shutil.copytree(source / str(NATIVE) / first, native / first)
    commit = json.loads((native / first / "COMMIT.json").read_bytes())
    book = entry.Book(codec)
    window_pin = path_pin(native / "coordinate_window.parquet")
    window = codec.Window(codec.table_from_pin(window_pin, "window", 16 << 20))
    for module in (raw_compact, sys.modules["compact"]):
        output.append(expect_rejection("relocated_default_" + module.__name__,
                      lambda: module.read_committed(codec, commit, native / first, book, window, absorb=True),
                      "COMPACT_MEMBER_PATH"))

    def run(raw=manifest, checksum=MANIFEST_SHA, *, logical=LOGICAL):
        access = ArchiveProduct(raw, checksum, logical_root=LOGICAL, custody_root=work, content_root=private)
        with access.opened():
            return entry.check_product(readonly_base(codec, dependency), *args[:3], args[3], checker,
                                       args[4], logical, archive=access)

    output.append(expect_rejection("wrong_manifest_sha", lambda: run(checksum="0" * 64), "ARCHIVE_MANIFEST_SHA"))
    output.append(expect_rejection("outside_logical_product", lambda: run(logical=work.parent),
                                   "ARCHIVE_WRONG_LOGICAL_PRODUCT"))
    tampered = json.loads(manifest)
    tampered["members"][f"{LABEL}/READY.json"]["original"] = str(work / "outside-READY.json")
    malicious = wire(tampered)
    output.append(expect_rejection("outside_logical_member_with_new_manifest_sha",
                                   lambda: run(malicious, digest(malicious)), "ARCHIVE_MEMBER_LOGICAL_OWNER"))
    fact = native / first / "facts.parquet"
    real = fact.read_bytes()
    fact.write_bytes(real[:64] + bytes([real[64] ^ 1]) + real[65:])
    output.append(expect_rejection("same_length_tampered_fact", run, "ARCHIVE_MEMBER_SHA"))
    fact.write_bytes(real)
    window_path = native / "coordinate_window.parquet"
    hold = work / "known-expected-window.parquet"
    window_path.rename(hold)
    output.append(expect_rejection("missing_window", run, "[Errno 2]"))
    window_path.symlink_to(hold)
    output.append(expect_rejection("external_window_symlink", run, "[Errno 62]"))
    window_path.unlink()
    os.link(hold, window_path)
    output.append(expect_rejection("external_window_hardlink", run, "ARCHIVE_MEMBER_FILE_OR_SIZE"))
    window_path.unlink()
    hold.rename(window_path)
    product = ArchiveProduct(manifest, MANIFEST_SHA, logical_root=LOGICAL,
                             custody_root=work, content_root=private)
    with product.opened():
        output.append(expect_rejection("direct_outside_address",
                                       lambda: product.pin(work / "outside-READY.json"),
                                       "ARCHIVE_UNBOUND_LOGICAL_MEMBER"))
    return output


def main(work):
    need(work.parent == HERE and work.resolve(strict=True) == work and work.name.startswith("run-"),
         "REPLAY_WRITES_REQUIRE_PRIVATE_RUN")
    os.nice(12)
    resource.setrlimit(resource.RLIMIT_CPU, (180, 195))
    run_started = time.monotonic()
    manifest, archive, selected = receipt_inputs()
    previous_ref, previous, dependency, req, spec, oracle, targets = frozen_inputs(selected)
    seen_policy_denials = read_boundary(work, Path(dependency["path"]))
    import pyarrow as pa
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    originals = {path: pinned(path, shas[0]) for path, shas in CODE.items()}
    overlays = {path: pinned(HERE / "overlay" / path.name, shas[1])
                for path, shas in CODE.items() if len(shas) > 1}
    sys.path[:0] = [str(ADAPTER), str(WIRE)]
    raw_compact = load(ADAPTER / "compact.py", "_unpatched_compact", originals[ADAPTER / "compact.py"])
    load(ADAPTER / "compact.py", "compact", overlays[ADAPTER / "compact.py"])
    book = load(WIRE / "wire_book.py", "wire_book", originals[WIRE / "wire_book.py"])
    entry = load(ADAPTER / "entry.py", "_patched_production_entry", overlays[ADAPTER / "entry.py"])
    entry.Book = book.WireBook
    codec = load(CODEC, "_patched_production_c140", overlays[CODEC])
    original_codec = load(CODEC, "_unpatched_production_c140", originals[CODEC])
    checker = load(STC, "_original_independent_stc", originals[STC])
    args = (req, spec, oracle, oracle["stc_expected_rows"], targets)
    access = ArchiveProduct(manifest, MANIFEST_SHA, logical_root=LOGICAL,
                            custody_root=COLD / "jobs", content_root=RESTORED)
    print("running original B on cold archive members", file=sys.stderr, flush=True)
    archive_started = time.monotonic()
    with access.opened():
        actual = entry.check_product(readonly_base(codec, dependency), *args[:4], checker,
                                     targets, LOGICAL, archive=access)
    archive_seconds = time.monotonic() - archive_started
    need(actual == previous["counts"], "REPLAY_ORIGINAL_B_COUNT_OR_COMPARISON_DRIFT")
    root_members = [k for k in json.loads(manifest)["members"] if k.startswith(LABEL + "/")]
    cases = boundary_checks(work, manifest, entry, codec, raw_compact, checker, args, dependency)
    legacy = work / "same-root-control"
    make_legacy(RESTORED / LABEL, legacy)
    print("running patched B on compatible same-root product", file=sys.stderr, flush=True)
    legacy_started = time.monotonic()
    legacy_actual = entry.check_product(readonly_base(codec, dependency, legacy), *args[:4],
                                        checker, targets, legacy)
    legacy_seconds = time.monotonic() - legacy_started
    need(legacy_actual == actual, "REPLAY_LEGACY_PATH_COMPARISON_DRIFT")
    # Direct original C140 with its own codec and unchanged same-root path on the first real block.
    native = legacy / str(NATIVE)
    first, *_ = json.loads((native / "READY.json").read_bytes())["blocks"]
    commit = json.loads(pinned(Path(first["path"]), first))
    locators = original_codec.Window(original_codec.table_from_pin(commit["window"], "window", 16 << 20))
    keys, states = raw_compact.read_committed(original_codec, commit, Path(first["path"]).parent,
                                              book.WireBook(original_codec), locators, absorb=True)
    need(len(keys) == commit["keys"] and states == commit["states"], "REPLAY_ORIGINAL_C140_LEGACY_PATH")
    need(seen_policy_denials == [], "REPLAY_POLICY_DENIALS")
    print(json.dumps({
        "status": "C140_ARCHIVE_EXPLICIT_CANONICAL_CHECK_PASSED",
        "pid": os.getpid(), "native": NATIVE, "year": 2010, "observations": len(targets[NATIVE]),
        "blocks": selected["blocks"], "states": selected["states"], "archive": archive,
        "archive_manifest_sha256": MANIFEST_SHA, "archive_members_checked": len(root_members),
        "prior_B": previous_ref, "independent_B_frozen_dependency_output": dependency,
        "archive_original_B": actual, "archive_seconds": archive_seconds,
        "patched_legacy_B": legacy_actual, "same_root_seconds": legacy_seconds,
        "unpatched_legacy_first_block_keys": len(keys), "rejections": cases,
        "elapsed_seconds": time.monotonic() - run_started, "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "runtime_writes_outside_private_candidate": 0, "production_lock_opened": False, "additional_factor_computation": 0,
        "formal_publication_or_credit": 0,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("work", type=Path)
    main(parser.parse_args().work.absolute())
