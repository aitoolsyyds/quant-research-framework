"""Use the original per-scope annual calculation and original cold checker."""
from collections import Counter
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys
from types import SimpleNamespace

from shared import ANNUAL, CAPACITY, NS2, PIPE, SCOPE, WIRE, checked, need, pin, read


def load(path, name):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def count_contract(case):
    keys, samples = case["expected_full_key_count"], case["original_fixed_numeric_sample_count"]
    return dict(structure=dict(mode="full", checked=keys, expected=keys, differences=0),
                numeric=dict(mode="prespecified_sample", checked=samples, expected=samples, differences=0))


def open_lane(native, read_gate):
    case, = (case for case in read(SCOPE)["cases"] if case["native"] == native)
    ready = checked(case["ready"])
    root = read(ready)
    original = ready.parent / str(native)
    native_ready = read(checked(root["natives"][0], original / "READY.json"))
    commits = {}
    for ref in case["all_commits"]:
        path = checked(ref)
        offset = int(path.parent.name.removeprefix("block_"))
        commits[offset] = path
    declared = [checked(ref) for ref in native_ready["blocks"]]
    need(declared == [commits[o] for o in sorted(commits, reverse=True)]
         and root["keys"] == native_ready["keys"] == case["expected_full_key_count"]
         and root["states"] == native_ready["states"]
         and len(declared) == 63, "Original 63-block READY does not match scope")

    frame_paths = [original / "source_frame" / Path(ref["path"]).name for ref in case["frozen_frame"]]
    read_gate.allow(*frame_paths)
    frames = [checked(ref, path) for ref, path in zip(case["frozen_frame"], frame_paths, strict=True)]
    scope_proofs = {label: checked(ref) for label, ref in case["proofs"].items()}
    sys.path[:0] = [str(WIRE), str(ANNUAL)]
    import annual
    import entry
    from wire_book import WireBook

    proof = {}
    original_code = []
    if native == 122988:
        terminal = read(scope_proofs["terminal"])
        launch = CAPACITY / "900105_check.launch.json"
        exit_path = CAPACITY / "900105_check.exit.json"
        original_b = read(exit_path)
        need(read(launch)["worker_pid"] == original_b["supervisor_pid"]
             and original_b["native_exit"] == original_b["supervisor_exit"] == 0
             and original_b["reason"] is None and terminal["counts"] == count_contract(case),
             "Capacity original B wait and contract")
        proof["original_b_exit"] = pin(exit_path)
        proof["original_b_launch"] = pin(launch)
        proof["original_b_receipt"] = pin(Path(terminal["receipt"]))
        snap = read(CAPACITY / "snapshot.json")
        for path, digest in snap["source_code"].items():
            ref = pin(path)
            need(ref["sha256"] == digest, "Capacity continuation source drift")
            original_code.append(ref)
        approval_path, digest = read(launch)["adapter_argv"][-3:-1]
        approval = pin(approval_path)
        need(approval["sha256"] == digest, "Capacity approval SHA drift")
        calendar = read(CAPACITY / "PREFLIGHT.json").get("calendar")
        if calendar:
            read_gate.allow(Path(calendar["path"]))
        # A job() call reconstructs the exact historically adopted request,
        # without invoking the real scheduler or its publishing/receipt path.
        base, req, spec, oracle_pin, oracle, stc, checker, targets = entry.job("capacity", approval)
        annual.Book = entry.Book = WireBook
        run = annual.run
        cache_fn = run

        def cold_b(lane_root):
            out = lane_root / "runs" / str(native)
            return entry.check_product(base, req, spec, oracle, stc, checker, targets, out)

    else:
        reference = ready.parent.parent.parent
        launch, exit_path = (scope_proofs[k] for k in ("launch", "exit"))
        start, finish = read(launch), read(exit_path)
        need(start["pid"] == finish["pid"] and start["identity"] == finish["identity"]
             and finish["source"] == "OWN_SUBPROCESS_WAIT" and finish["native_exit"] == 0
             and finish["reason"] is None, "NS2 original B wait and PID")
        b_receipt = reference / f"CHECK_{native}.json"
        previous_b = read(b_receipt)
        need(previous_b["counts"] == count_contract(case) and checked(previous_b["ready"]) == ready
             and checked(previous_b["checker_source"]) == ANNUAL / "entry.py", "NS2 frozen B receipt")
        proof["original_b_receipt"] = pin(b_receipt)

        frozen_req = read(reference / "requests" / f"{native}.json")
        read_gate.allow(Path(frozen_req["calendar"]["path"]))
        checked(frozen_req["calendar"])
        release = reference / "PRODUCTION_RELEASE.json"
        # The original recover.py checks the exact scope release before binding.
        for ref in read(release)["pins"]:
            path = Path(ref["path"])
            need(path not in {Path(r["path"]) for r in frozen_req["parts"]}, "Unexpected raw quote pin in release")
            read_gate.allow(path)
            checked(ref)
        sys.path.insert(0, str(NS2))
        production = load(NS2 / "production.py", "_wave17_original_ns2_production")
        adapter = production.binding(reference)
        pair, original_entry, book, base, req, spec, oracle, targets = adapter.basis(native)
        need(req == frozen_req and original_entry is entry and book is WireBook, "Original scoped factory")
        run = pair.run
        cache_fn = dict(zip(run.__code__.co_freevars, (cell.cell_contents for cell in run.__closure__)))["fn"]
        need(cache_fn.__code__ is annual.run.__code__, "NS2 original annual bytecode")
        original_code.extend([pin(release), pin(NS2 / "production.py"),
                              pin(NS2 / "scope_factory.py"), pin(reference / "requests" / f"{native}.json")])
        oracle_pin = previous_b["expected"]

        def cold_b(lane_root):
            # Delegate to the original NS2 checker, including its per-row
            # namespace/evidence assertions and original fixed subset count.
            qa = dict(zip(adapter.check.__code__.co_freevars,
                          (cell.cell_contents for cell in adapter.check.__closure__)))["qa"]
            if not (lane_root / "EXPECTED_READY.json").exists():
                original_oracle = checked(oracle_pin)
                with (lane_root / "EXPECTED_READY.json").open("xb") as stream:
                    stream.write(original_oracle.read_bytes())
            need(pin(lane_root / "EXPECTED_READY.json")["sha256"] == oracle_pin["sha256"],
                 "Exact B provenance metadata copy")
            isolated_view = SimpleNamespace(HERE=lane_root, PIPE=PIPE, basis=lambda _: (
                pair, entry, book, base, req, spec, oracle, targets))
            return production.check(isolated_view, native, qa, False)["counts"]

    read_gate.allow(Path(req["calendar"]["path"]))
    checked(req["calendar"])
    # Keep the separate original B oracle, including its ordered leaf list.
    for ref in (oracle_pin, oracle["ordered_dependencies"]):
        read_gate.allow(Path(ref["path"]))
        checked(ref)
    read_gate.forbid(*(Path(ref["path"]) for ref in req["parts"]))
    days = targets[native]
    keys = case["expected_full_key_count"]
    binding = root["binding"]
    need(req["year"] == str(case["calendar_year"]) and req["production_profile"] == case["original_numeric_profile"]
         and req["threads"] == 2 and req["chunk_days"] == 4 and len(days) * 316 == keys
         and binding == dict(schedule=req["target_sha256"], input=req["input_manifest_sha256"], mode=req["mode"],
                             format="NATIVE_SHARED_COMPACT_V1", chunk_days=4, scope=[native]),
         "Native request versus frozen scope")
    need(set(commits) == set(range(0, len(days), req["chunk_days"])), "Original block geometry")
    samples = [r["key"] for r in oracle["expected_rows"] + (stc if native == 122988 else oracle["stc_expected_rows"])
               if r["key"][1] == f"SHARADAR:{native}" and r["key"][0] in days]
    need(len({tuple(k) for k in samples}) == len(samples) == case["original_fixed_numeric_sample_count"]
         and len(spec["catalog_components"]) == 316, "Original B sample and catalog counts")
    original_code.extend([pin(ANNUAL / name) for name in ("annual.py", "entry.py", "compact.py")])
    original_code.append(pin(WIRE / "wire_book.py"))
    return SimpleNamespace(native=native, req=req, base=base, run=run, cache_fn=cache_fn, cold_b=cold_b,
                           spec=spec, targets=targets, days=days, original=original, root=root,
                           commits=commits, offsets=sorted(commits, reverse=True), frames=frames, case=case,
                           proof=proof | {label: pin(p) for label, p in scope_proofs.items()},
                           original_code=original_code, oracle=oracle_pin, samples=samples)
