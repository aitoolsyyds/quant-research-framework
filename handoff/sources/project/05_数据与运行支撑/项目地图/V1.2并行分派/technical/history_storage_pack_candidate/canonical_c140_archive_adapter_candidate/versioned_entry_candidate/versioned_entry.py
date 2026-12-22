"""Read one already-managed C140 product through a sealed archive recovery."""
import argparse
import ast
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import sys
import time
from types import ModuleType, SimpleNamespace

HERE = Path(__file__).resolve().parent
PARENT = HERE.parent
RELEASE_SHA = "69714ebfd71eb567e811dd068037d12ea7033ec4e22fb182ff41c2b4fffa224f"
COLD_SEAL_SHA = "1ac9602de46fd3a6021c38e43a8a18b642ab983dbcc09cb6d9716fd57699b962"
COLD_CODE_SHA = "74c622168f03a6dbb8b823bf3a3a221925829efe174f830f92324fc18381ee8c"
NS2_QA = "ALL_ROWS_NS2_ROLE_AND_OUTER_SEED_BINDING"


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def file_pin(path, raw):
    return dict(path=str(path), bytes=len(raw), sha256=sha256(raw).hexdigest())


def read(path, expected, cap=16 << 20):
    need(path.is_absolute() and path.resolve() == path and path.is_file(), "EXACT_PINNED_FILE:" + str(path))
    with path.open("rb") as file:
        raw = file.read(cap + 1)
    result = file_pin(path, raw)
    need(len(raw) <= cap and (result["sha256"] == expected if isinstance(expected, str) else result == expected),
         "ARCHIVE_INPUT_PIN_DRIFT:" + str(path))
    return raw


def module(path, name, raw):
    loaded = ModuleType(name)
    loaded.__file__ = str(path)
    sys.modules[name] = loaded
    exec(compile(raw, str(path), "exec"), vars(loaded))
    return loaded


def core():
    release = json.loads(read(PARENT / "RELEASE.json", RELEASE_SHA))
    code = {Path(ref["path"]): ref for ref in release["candidate_code"]}
    archive_path = PARENT / "archive_product.py"
    module(archive_path, "archive_product", read(archive_path, code[archive_path]))
    replay_path = PARENT / "replay.py"
    replay = module(replay_path, "_sealed_c140_support", read(replay_path, code[replay_path]))
    source_paths = {Path(ref["path"]): ref for ref in release["original_sources"]}
    return replay, code, source_paths


@dataclass(frozen=True)
class Product:
    selected: dict
    logical: Path
    content: Path
    manifest: bytes
    archive: dict
    previous: dict
    previous_ref: dict
    scope_release: dict
    request: dict
    spec: dict
    oracle: dict
    targets: dict
    ns2_row_context: object


def bind(args, replay, source_paths):
    restore_path = replay.COLD / "restore_bundle.py"
    restore = module(restore_path, "_sealed_archive_preflight", read(restore_path, COLD_CODE_SHA))
    final = json.loads(read(replay.COLD / "FINAL_READBACK.json", COLD_SEAL_SHA))
    bundles = [b for b in final["bundles"] if b["bundle"] == args.bundle]
    need(len(bundles) == 1, "ARCHIVE_NOT_COLD_RESTORED_AND_SEALED")
    bundle = bundles[0]
    need(str(args.archive) == bundle["archive"]["path"] and args.archive_sha256 == bundle["archive"]["sha256"],
         "ARCHIVE_FRAME_NOT_SEALED_FOR_BUNDLE")
    need(str(args.restored_root) == bundle["content_root"], "ARCHIVE_RESTORED_ROOT_NOT_SEALED_FOR_BUNDLE")
    source, ref, _, manifest, _ = restore.preflight(args.bundle, None, args.archive_sha256)
    need(source == args.archive and ref == bundle["archive"], "ARCHIVE_FRAME_PROOF_DRIFT")

    selection_ref = replay.EXPANDED / "SELECTION.json"
    selection = json.loads(read(selection_ref, restore.VETTED[selection_ref]))
    rows = [s for s in selection["scopes"] if s["b"]["receipt"]["path"] == str(args.b_receipt)
            and s["original_root"] in bundle["logical_roots"]]
    need(len(rows) == 1, "ARCHIVE_B_RECEIPT_NOT_SEALED_FOR_BUNDLE")
    selected = rows[0]
    native = selected["native"]
    logical = Path(selected["original_root"])
    owner = logical.parent.parent
    need(logical == owner / "runs" / str(native) and args.b_receipt == owner / f"CHECK_{native}.json"
         and args.scope == owner / "SCOPE_READY.json" and args.expected == owner / "EXPECTED_READY.json",
         "ARCHIVE_SCOPE_OWNER_MISMATCH")

    previous = json.loads(read(args.b_receipt, selected["b"]["receipt"]))
    ready = selected["members"][selected["label"] + "/READY.json"]
    need(previous["native"] == native and previous["ready"] == {k: ready[k] for k in ("path","sha256","bytes")}
         and previous["checker_source"] == source_paths[replay.ADAPTER / "entry.py"]
         and previous["effects"] is False, "ARCHIVE_PRIOR_B_BINDING")
    release_path = owner / "PRODUCTION_RELEASE.json"
    release_raw = read(release_path, args.scope_release_sha256)
    scope_release = json.loads(release_raw)
    need(scope_release["effects"] is False, "ARCHIVE_SCOPE_NOT_OFFLINE")
    pins = {r["path"]: r for r in scope_release["pins"]}
    extra_qa = previous.get("namespace_qa")
    need(extra_qa in (None, NS2_QA), "ARCHIVE_UNKNOWN_PRIOR_B_PROFILE")
    basis_owner = owner
    if extra_qa == NS2_QA:
        basis_owner = (replay.FACTOR / "Goal接手推进_2026-12-03/technical_ns2_oracle_candidate_v2"
                       / "scopes" / f"bucket_{native % 64:02}" / selected["year"] / "ns2")
        need(scope_release.get("namespace") == "ns2" and scope_release.get("source_expected") == str(basis_owner),
             "ARCHIVE_UNBOUND_NS2_ORACLE_OWNER")
    scope_ref = pins[str(basis_owner / "SCOPE_READY.json")]
    expected_ref = pins[str(basis_owner / "EXPECTED_READY.json")]
    need(expected_ref | {"path": str(args.expected)} == previous["expected"]
         and pins[str(replay.STC)]["sha256"] == replay.CODE[replay.STC][0],
         "ARCHIVE_SCOPE_RELEASE_AND_PRIOR_B_DIVERGE")

    scope = json.loads(read(args.scope, scope_ref | {"path": str(args.scope)}))
    oracle = json.loads(read(args.expected, previous["expected"]))
    target_ref = pins[str(basis_owner / "TARGETS.json")]
    spec_ref = pins[str(basis_owner / "PRESPECIFIED_READY.json")]
    target = json.loads(read(Path(target_ref["path"]), target_ref))
    spec = json.loads(read(Path(spec_ref["path"]), spec_ref))
    need(scope["year"] == target["year"] == oracle["year"] == selected["year"]
         and scope["bucket"] == target["bucket"] == oracle["bucket"] == native % 64
         and oracle["before_production"] is True and oracle["prespecified"] == spec_ref,
         "ARCHIVE_SCOPE_YEAR_BUCKET_OR_B_BASIS")
    days = target["targets"][str(native)]
    year_catalog = json.loads(read(Path(selected["frozen_catalogue"]["path"]), selected["frozen_catalogue"]))
    year_job, = (row for row in year_catalog["jobs"] if row["native"] == native)
    need(days == sorted(set(days)) and len(days) == selected["days"] == year_job["observations"]
         and len(days) * 316 == selected["keys"] == year_job["component_keys"]
         and sha256(replay.wire(days)).hexdigest() == year_job["observation_dates_sha256"]
         and len({tuple(key) for key in spec["catalog_components"]}) == 316, "ARCHIVE_FROZEN_TARGET_AXIS")
    targets = {native: days}
    request = dict(target_sha256=sha256(replay.wire({str(native): days})).hexdigest(), chunk_days=4)
    ns2_context = None
    if extra_qa == NS2_QA:
        request_ref = pins[str(owner / "requests" / f"{native}.json")]
        original_request = json.loads(read(Path(request_ref["path"]), request_ref))
        input_ref = original_request["ns2_input_manifest"]
        need(input_ref == pins[str(owner / "manifests" / f"{native}.json")]
             and request["target_sha256"] == original_request["target_sha256"]
             and original_request["ns2_native"] == native
             and original_request["input_manifest_sha256"] == input_ref["sha256"],
             "ARCHIVE_NS2_FROZEN_REQUEST")
        input_manifest = json.loads(read(Path(input_ref["path"]), input_ref))
        need(input_manifest["native"] == native
             and input_manifest["target_sha256"] == request["target_sha256"]
             and input_manifest["source_role_input"] == original_request["source_role_input"]
             and input_manifest["profile"] == original_request["ns2_input_profile"],
             "ARCHIVE_NS2_INPUT_SCOPE")
        ns2_context = input_manifest, pins
        request["input_manifest_sha256"] = input_ref["sha256"]
    else:
        need("namespace_qa" not in previous, "ARCHIVE_UNKNOWN_PRIOR_B_PROFILE")
        complete, = (ref for ref in scope["input_controls"] if Path(ref["path"]).name == "INPUT_COMPLETE.json")
        request["input_manifest_sha256"] = sha256(replay.wire(
            [scope_ref, target_ref, spec_ref, expected_ref, complete, *scope["parts"]])).hexdigest()
    frozen = [row for row in oracle["expected_rows"] + oracle["stc_expected_rows"]
              if row["key"][1] == f"SHARADAR:{native}" and row["key"][0] in days]
    need(len(frozen) == len({tuple(r["key"]) for r in frozen}) == selected["b"]["samples"]
         and previous["counts"] == {
             "structure": dict(mode="full", checked=selected["keys"], expected=selected["keys"], differences=0),
             "numeric": dict(mode="prespecified_sample", checked=len(frozen), expected=len(frozen), differences=0)},
         "ARCHIVE_PRIOR_B_FROZEN_SAMPLE_AXIS")
    dependencies = Path(oracle["ordered_dependencies"]["path"])
    permitted_dependency = dependencies == owner / "ordered_sample_dependencies.json"
    if ns2_context is not None:
        permitted_dependency = (dependencies == basis_owner / "ordered_sample_dependencies.json"
                                and oracle["ordered_dependencies"] == pins[str(dependencies)])
    need(permitted_dependency, "ARCHIVE_UNBOUND_B_DEPENDENCY_OWNER")

    completion = json.loads(read(Path(bundle["complete"]["path"]), bundle["complete"]))
    binding = json.loads(read(Path(completion["binding"]["path"]), completion["binding"]))
    result_wait = json.loads(read(Path(bundle["wait"]["path"]), bundle["wait"]))
    result_launch = json.loads(read(Path(bundle["launch"]["path"]), bundle["launch"]))
    need(result_wait["source"] == "OWN_SUBPROCESS_WAIT" and result_wait["actual_exit"] == 0
         and result_wait["pid"] == result_launch["pid"]
         and binding["archive"] == ref and binding["private_content"] == str(args.restored_root)
         and binding["logical_roots"] == bundle["logical_roots"]
         and completion["same_device_as_archive"] is True
         and completion["physical_root_device_inode"] == bundle["physical_root"],
         "ARCHIVE_COLD_COMPLETION_BINDING_DRIFT")
    need(args.restored_root.resolve(strict=True) == args.restored_root,
         "ARCHIVE_COMPLETED_RECOVERY_ROOT_REQUIRED")
    root_stat = args.restored_root.stat()
    need([root_stat.st_dev, root_stat.st_ino] == bundle["physical_root"], "ARCHIVE_RECOVERY_ROOT_INODE_DRIFT")
    read(source, ref)
    return Product(selected, logical, args.restored_root, replay.wire(manifest), ref, previous,
                   selected["b"]["receipt"], file_pin(release_path, release_raw), request, spec, oracle, targets,
                   ns2_context)


def row_qa(product, replay):
    manifest, pins = product.ns2_row_context
    path = (replay.FACTOR / "Goal接手推进_2026-12-03/technical_ns2_production_candidate_v3/production.py")
    source = ast.parse(read(path, pins[str(path)]))
    outer = next(n for n in source.body if isinstance(n, ast.FunctionDef) and n.name == "binding")
    qa = next(n for n in outer.body if isinstance(n, ast.FunctionDef) and n.name == "qa")
    context = SimpleNamespace(PROFILE=manifest["profile"], source_role_sha=manifest["source_role_audit_sha256"],
                              acceptance_ref=manifest["source_role_input"])
    namespace = dict(need=need, context=context, ctx=context, digest=lambda x: sha256(replay.wire(x)).hexdigest())
    exec(compile(ast.fix_missing_locations(ast.Module(body=[qa],type_ignores=[])), str(path), "exec"), namespace)
    return namespace["qa"]


def invoke_product(product, replay, candidate, originals):
    import pyarrow as pa
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    base_file = replay.ADAPTER / "entry.py"
    source_lookup = {}
    for origin, pin in originals.items():
        read(origin, pin)
        overlay = PARENT / "overlay" / origin.name
        source_lookup[origin] = read(overlay, candidate[overlay])
    sys.path[:0] = [str(replay.ADAPTER), str(replay.WIRE)]
    module(replay.ADAPTER / "compact.py", "compact", source_lookup[replay.ADAPTER / "compact.py"])
    wire_path = replay.WIRE / "wire_book.py"
    book = module(wire_path, "wire_book", read(wire_path, replay.CODE[wire_path][0]))
    entry = module(base_file, "_versioned_c140_entry", source_lookup[base_file])
    codec = module(replay.CODEC, "_versioned_c140_codec", source_lookup[replay.CODEC])
    checker = module(replay.STC, "_sealed_independent_stc", read(replay.STC, replay.CODE[replay.STC][0]))
    raw = source_lookup[base_file].decode()
    node = next(n for n in ast.parse(raw).body if isinstance(n, ast.FunctionDef) and n.name == "check_product")
    code = ast.get_source_segment(raw, node)
    old = "    wanted=16 if len(targets)==1 else 56"
    need(code.count(old) == 1, "ARCHIVE_ORIGINAL_B_SAMPLE_COUNT_SITE")
    code = code.replace(old, "    wanted=EXACT_B_SAMPLE_COUNT")
    namespace = vars(entry) | dict(Book=book.WireBook, EXACT_B_SAMPLE_COUNT=product.selected["b"]["samples"])
    if product.ns2_row_context is not None:
        visit = "                k=tuple(row[x] for x in PRODUCER.KEY)"
        need(code.count(visit) == 1, "ARCHIVE_ORIGINAL_NS2_VISITOR_SITE")
        code = code.replace(visit, "                NS2_ROW_QA(row)\n" + visit)
        namespace["NS2_ROW_QA"] = row_qa(product, replay)
    exec(compile(code, str(base_file) + ":archive-only", "exec"), namespace)
    access = replay.ArchiveProduct(product.manifest, sha256(product.manifest).hexdigest(), logical_root=product.logical,
                                   custody_root=product.content.parent.parent, content_root=product.content)
    base = replay.readonly_base(codec, product.oracle["ordered_dependencies"])
    with access.opened():
        need(access.pin(product.logical / "READY.json") == product.previous["ready"], "ARCHIVE_ORIGINAL_READY_BINDING")
        actual = namespace["check_product"](base, product.request, product.spec, product.oracle,
                                            product.oracle["stc_expected_rows"], checker, product.targets, product.logical,
                                            archive=access)
    need(actual == product.previous["counts"], "ARCHIVE_ORIGINAL_B_COUNT_DRIFT")
    return actual


def isolate_reads(product, replay):
    deps = Path(product.oracle["ordered_dependencies"]["path"])
    namespace_source = (replay.FACTOR / "Goal接手推进_2026-12-03/technical_ns2_production_candidate_v3/production.py")
    extra = {namespace_source} if product.ns2_row_context is not None else set()
    def hook(event, args):
        if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf", "subprocess.Popen"}:
            raise PermissionError("ARCHIVE_OFFLINE_NO_PRODUCTION_LEASE")
        if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        path = Path(os.fsdecode(args[0]))
        flags = args[2]
        need(not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND),
             "ARCHIVE_ENTRY_READ_ONLY")
        if not path.is_absolute():
            need(path.name == str(path) and path.name != "..", "ARCHIVE_ANCHORED_MEMBER_ONLY")
            return
        path = path.resolve()
        if path.is_relative_to(replay.PROJECT):
            need((path == product.content.parent.parent and flags & os.O_DIRECTORY)
                 or path.is_relative_to(product.content) or path.is_relative_to(replay.PROJECT / ".venv-qlib")
                 or path.is_relative_to(PARENT / "overlay")
                 or path in {deps, replay.UPSTREAM_CODE_SEAL} | extra
                 or (path.is_relative_to(replay.FACTOR) and path.suffix in {".py", ".pyc"}),
                 "ARCHIVE_REFUSES_PRODUCTION_BODY:" + str(path))
            need(not path.name.endswith(".lock"), "ARCHIVE_OFFLINE_NO_PRODUCTION_LEASE")
    sys.addaudithook(hook)


def parser():
    ap = argparse.ArgumentParser(description=__doc__)
    for flag in ("scope", "b-receipt", "expected", "archive", "restored-root"):
        ap.add_argument("--" + flag, type=Path, required=True)
    for flag in ("scope-release-sha256", "bundle", "archive-sha256"):
        ap.add_argument("--" + flag, required=True)
    return ap


def main(args):
    began = time.monotonic()
    os.nice(12)
    resource.setrlimit(resource.RLIMIT_CPU, (120, 130))
    replay, candidate, originals = core()
    product = bind(args, replay, originals)
    isolate_reads(product, replay)
    actual = invoke_product(product, replay, candidate, originals)
    print(json.dumps(dict(status="C140_VERSIONED_ARCHIVE_READBACK_PASSED", version=1, pid=os.getpid(),
                          year=product.selected["year"], native=product.selected["native"],
                          original_scope=str(args.scope), original_scope_release=product.scope_release,
                          original_B=product.previous_ref, frozen_expected=product.previous["expected"],
                          archive=product.archive, manifest_sha256=sha256(product.manifest).hexdigest(),
                          restored_root=str(product.content), blocks=product.selected["blocks"],
                          archive_members=len(product.selected["members"]), checks=actual,
                          namespace_qa=product.previous.get("namespace_qa"),
                          elapsed_seconds=time.monotonic()-began,
                          peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                          production_lock_opened=False, official_writes=0, official_credit=0),
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main(parser().parse_args())
    except (ValueError, KeyError, OSError) as error:
        print(json.dumps(dict(status="C140_VERSIONED_ARCHIVE_REFUSED", reason=str(error)),
                         ensure_ascii=False), flush=True)
        raise SystemExit(75)
