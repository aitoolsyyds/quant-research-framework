"""Frozen native A and B. The controller is the sole entry point that grants a live lease."""
import ast
from collections import Counter
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import preflight as prior

frozen = prior.frozen
need = frozen.need
PAIR = prior.PAIR
STEPS = (0, 12, 24, 36, 48, 60, 63)
KEYS = prior.KEYS
CAP = 1 << 30


def plan():
    inventory_ref, inventory = frozen.load(HERE.parent / "RESULT.json")
    reference, prep, annual, samples = frozen.read_sides()
    need(inventory["frozen_plan"] == reference and tuple(map(int, inventory["pair"])) == PAIR,
         "ORIGINAL_2010_CENSUS_DRIFT")
    sources = {native: prep["source_map"][str(native)] for native in PAIR}
    for native, source in sources.items():
        dates = source["dates"]
        recorded = inventory["ten"][str(native)]
        need(dates == annual["native_schedule"][str(native)]["days"] and len(dates) == len(set(dates)) == 252
             and (dates[0], dates[-1]) == ("2010-01-04", "2010-12-31")
             and source["keys"] == KEYS and source["expected_binding"] == recorded["native_binding"]
             and source["expected_binding"]["scope"] == [native]
             and not any(row["key"][1] == f"SHARADAR:{native}" for row in samples)
             and source["budget"] == {"output_bytes": 256 << 20, "rss_bytes": CAP, "threads": 2,
                                      "max_new_blocks": 12, "disk_reserve_bytes": 8 << 30}
             and Path(source["output_root"]) == frozen.PREP / "runs" / str(native)
             and Path(source["output_root"]).resolve() == Path(source["output_root"]),
             "ORIGINAL_2010_OWNER_DATES_BINDING_SAMPLES_OR_BUDGET_DRIFT")
    for name in ("original_A_entry", "original_bounded_A_release", "kernel"):
        reference_a = json.loads(inventory["native_original_preflights"]["runtime"]["stdout"])[name]
        need(frozen.pin(Path(reference_a["path"])) == reference_a, "ORIGINAL_NATIVE_BASIS_DRIFT:" + name)
    return inventory_ref, prep, annual, sources


def prefix(source, blocks, pristine=False):
    native = source["native"]
    root = Path(source["output_root"])
    folder = root / str(native)
    if pristine:
        need(not root.exists(), "FRESH_ORIGINAL_OWNER_ALREADY_EXISTS:" + str(root))
        return []
    dates, binding = source["dates"], source["expected_binding"]
    offsets = list(reversed(range(0, len(dates), 4)))[:blocks]
    found = set(folder.glob("block_*/COMMIT.json"))
    expected = [folder / f"block_{offset:03}" / "COMMIT.json" for offset in offsets]
    need(found == set(expected) and not list(folder.glob(".*_pending_*")),
         "NATIVE_PREFIX_INCOMPLETE_GAPPED_OR_DUPLICATE")
    need(frozen.load(root / "SCOPE.json")[1] == binding,
         "INDEPENDENT_2010_SCOPE_OR_BINDING")
    frame = folder / "source_frame"
    manifest = frozen.load(frame / "window_manifest.json")[1]
    boundary = frozen.load(frame / "BOUNDARY.json")[1]["boundary"]
    need(manifest["binding"] == binding | {"native": native, "end": dates[-1]}
         and boundary["native_id"] == native and boundary["qualification_target_sha256"] == binding["schedule"]
         and (frame / "window.parquet").stat().st_size == manifest["parquet"]["bytes"],
         "ORIGINAL_2010_FRAME_BINDING")
    refs = []
    for offset, path in zip(offsets, expected, strict=True):
        ref, commit = frozen.load(path)
        need(path.resolve() == path and commit["binding"] == binding and commit["native"] == native
             and commit["dates"] == dates[offset:offset+4] and commit["keys"] == 1264
             and sum(commit["states"].values()) == 1264, "WRONG_2010_COMMIT_PROJECTION")
        refs.append(ref)
    ready = [root / "READY.json", folder / "READY.json"]
    if blocks != STEPS[-1]:
        need(not any(path.exists() for path in ready), "PREMATURE_FROZEN_READY")
    else:
        outer, inner = (frozen.load(path)[1] for path in ready)
        need(outer["binding"] == inner["binding"] == binding and outer["keys"] == inner["keys"] == KEYS
             and outer["effects"] is False and outer["natives"] == [frozen.pin(ready[1])]
             and inner["blocks"] == refs,
             "ORIGINAL_FULL_2010_READY_REQUIRED")
    return refs


def guard_a(source, annual, prior_blocks):
    root = Path(source["output_root"])
    folder = root / str(source["native"])
    scope = frozen.exact(annual["base_scope"]["scope"])
    parts = {Path(ref["path"]) for ref in annual["real_prepared_parts"]}
    tables = {Path(scope[key]["path"]) for key in ("calendar", "qual_npz")}
    opens = Counter()
    persisted = [folder / f"block_{offset:03}" for offset in list(reversed(range(0, 252, 4)))[:prior_blocks]]
    if prior_blocks:
        persisted.extend((folder / "source_frame", folder / "coordinate_window.parquet", root / "SCOPE.json"))

    def restrict(event, args):
        if event in ("subprocess.Popen", "socket.connect", "os.system", "os.posix_spawn"):
            raise PermissionError("NATIVE_A_LOCAL_PINNED_INPUTS_ONLY")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            need(path.name not in {"v12-heavy.lock", "export.lock"}, "NATIVE_A_MUST_INHERIT_LOCK")
            if path in parts:
                need(prior_blocks == 0 and not opens[path], "A_HAS_REOPENED_PREPARED_D74")
                opens[path] += 1
            elif not path.is_relative_to(root) and path.name.lower().endswith(
                    (".parquet", ".csv", ".csv.gz", ".npz", ".npy", ".arrow", ".feather", ".zip", ".tsv", ".tsv.gz")):
                need(path in tables, "NATIVE_A_UNAUTHORIZED_TABLE:" + str(path))
            flags = args[2] or 0
            changes = (path,) if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND) else ()
        elif event in {"os.remove", "os.rmdir", "os.mkdir", "os.chmod", "os.truncate"}:
            changes = args[:1]
            if event == "os.mkdir" and Path(os.fsdecode(changes[0])) == root.parent and root.parent.is_dir():
                return
        elif event == "os.rename":
            changes = args[:2]
        elif event in {"os.link", "os.symlink"}:
            raise PermissionError("NATIVE_A_LINK_FORBIDDEN")
        else:
            return
        for name in changes:
            path = Path(os.fsdecode(name)).resolve()
            need(path.is_relative_to(root) and not any(path.is_relative_to(old) for old in persisted),
                 "NATIVE_A_WRITE_OUTSIDE_NEW_SCOPE:" + str(path))

    sys.addaudithook(restrict)
    return opens


def a_phase(prep, annual, source, step):
    left, right = STEPS[step-1:step+1]
    before = prefix(source, left, pristine=left == 0)
    sys.path.insert(0, str(frozen.PREP))
    import adapter
    opens = guard_a(source, annual, left)
    result = adapter.compute_one_native(source["native"], max_new=right-left)
    parts = prep["market_part_refs"] if left == 0 else []
    need(result["keys"] == right*1264 and result["published"] == right-left
         and result["complete"] is (right == STEPS[-1]) and result["opens"] == parts
         and opens == Counter(Path(ref["path"]) for ref in parts),
         "ORIGINAL_A_QUOTA_KEYS_OR_PREPARED_BODY_OPENS")
    committed = prefix(source, right)
    need(committed[:left] == before, "A_CHANGED_PRIOR_COMMITTED_BLOCKS")
    return {"start": left, "end": right, "keys": result["keys"], "new_commit_refs": committed[left:],
            "prepared_parts_opened": len(parts), "raw_vendor_body_opens": 0}


def b_phase(prep, annual, source):
    prefix(source, STEPS[-1])
    reference, path, entry, wire = prior.kernel(prep, annual)
    code = path.read_text()
    function = next(node for node in ast.parse(code).body
                    if isinstance(node, ast.FunctionDef) and node.name == "check_product")
    body = ast.get_source_segment(code, function)
    rule = "    wanted=16 if len(targets)==1 else 56"
    need(body.count(rule) == 1, "ORIGINAL_B_SAMPLE_PROJECTION_ONLY")
    namespace = vars(entry) | {"Book": wire}
    exec(compile(body.replace(rule, "    need(samples.keys() == set(), 'ORIGINAL_ZERO_SAMPLES')\n    wanted=0"),
                 str(path), "exec"), namespace)
    base, request, spec, _, _, oracle, stc, _, checker, targets = entry.basis()
    native = source["native"]
    need(targets[native] == source["dates"], "ORIGINAL_B_WRONG_ECONOMIC_DATES")
    request = request | {"target_sha256": source["expected_binding"]["schedule"], "chunk_days": 4}
    result = namespace["check_product"](base, request, spec, oracle, stc, checker,
                                        {native: targets[native]}, Path(source["output_root"]))
    need(result == {"structure": {"mode": "full", "checked": KEYS, "expected": KEYS, "differences": 0},
                    "numeric": {"mode": "prespecified_sample", "checked": 0, "expected": 0, "differences": 0}},
         "NATIVE_B_2010_STRUCTURE_OR_ORIGINAL_SAMPLE_PROJECTION")
    return {"original_B": reference, "counts": result,
            "ready": frozen.pin(Path(source["output_root"]) / "READY.json"), "formal_credit": 0}
