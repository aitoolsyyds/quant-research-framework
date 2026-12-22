"""On private fixture inputs, exercise the C100 loader and original C98 lane loop."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import audit as evidence

ENTRY = Path(__file__).resolve()
HOME = ENTRY.parent
FIRST = (28, 31)
ARTIFICIAL = "PRIVATE_FIXTURE_FIRST_READ_CANDIDATE_ONLY"


def exact_folder(folder):
    evidence.need(folder.resolve() == folder and folder.is_dir() and folder.parent == HOME
                  and folder.name.startswith("price77-private-"), "PRICE77_TEST_PRIVATE_ROOT_REQUIRED")


def child_guard(folder):
    def verify(event, args):
        if event.startswith(("socket.", "subprocess.")):
            raise PermissionError("PRICE77_PRIVATE_EXTERNAL_EFFECT_DENIED")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if path.is_relative_to(evidence.PROJECT):
                evidence.need(path.suffix in {".json", ".jsonl", ".log", ".py", ".pyc", ".lock"}
                              or (path.is_relative_to(folder) and path.name == "bucket_commit.json.pending"),
                              "PRICE77_PRIVATE_BODY_OPEN_DENIED:" + path.name)
            if path.name.endswith(".lock") or args[2] & evidence.WRITE:
                evidence.need(path.is_relative_to(folder), "PRICE77_PRIVATE_WRITE_OR_LOCK_OUTSIDE_TEST")
        if event in {"os.mkdir", "os.remove", "os.rmdir", "os.rename", "os.chmod"}:
            for item in args[:2] if event == "os.rename" else args[:1]:
                path = Path(os.fsdecode(item))
                evidence.need(path.resolve().is_relative_to(folder), "PRICE77_PRIVATE_MUTATION_OUTSIDE_TEST")
    return verify


def repaired_worker():
    manifest_path = evidence.C100 / "delivery_manifest.json"
    auth = evidence.doc(evidence.FIX_AUTH, evidence.FIX_SHA)[1]
    manifest = evidence.doc(manifest_path, auth["delivery_manifest_sha256"])[1]
    path = evidence.C100 / "entry.py"
    _, raw = evidence.control(path, manifest["members"]["entry.py"])
    spec = importlib.util.spec_from_file_location("_price77_pinned_original_c100", path)
    entry = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = entry
    exec(compile(raw, str(path), "exec"), vars(entry))
    result = entry.load_worker()
    loader = sys.modules["bucket_run"]
    evidence.need(loader.Path is Path and loader.read is sys.modules["basis"].up.read
                  and Path(result.__file__).resolve() == evidence.C98 / "worker.py",
                  "PRICE77_C100_REPAIR_IMPORT_BINDING_DRIFT")
    return result


def run_worker(folder, effect):
    exact_folder(folder)
    sys.addaudithook(child_guard(folder))
    worker = repaired_worker()
    frozen = evidence.doc(evidence.C96 / "scope_and_readplan.json")[1]
    plan = evidence.doc(evidence.C98 / "batch_plan.json")[1]
    planned = {row["bucket"]: row for row in plan["buckets"]}
    up_context = SimpleNamespace(a={"scope_plan": plan["scope"]}, s=frozen, idsources=plan["source_ids"])
    worker.up = SimpleNamespace(setup=lambda: up_context)
    setup = worker.set_up

    def scoped():
        plan, digest, facts, buckets, meta = setup()
        evidence.need(all(next(k for k in plan["lanes"][i] if k in evidence.TARGETS) == FIRST[i] for i in (0, 1)),
                      "PRICE77_BOUNDED_PRIVATE_LANE_HEADS_DRIFT")
        return plan | {"lanes": [[FIRST[0]], [FIRST[1]]]}, digest, facts, buckets, meta

    def mocked_calc(context, root, claim, resume):
        k = context.bucket["bucket"]
        evidence.need(claim == ARTIFICIAL and not resume and k in FIRST and root.parent == worker.ROOT,
                      "PRICE77_PRIVATE_INVOCATION_OR_FRESH_MODE_DRIFT")
        target = root / "run1"
        target.mkdir()
        worker.save(target / "TEST_ONLY.json", worker.wire({"pid": os.getpid(), "replacement_calculator": True,
                                                          "scope": k, "bodies_opened": 0, "formal_credit": 0}))
        if k == FIRST[1]:
            raise RuntimeError("PRIVATE_INTENTIONAL_BEFORE_READ_FAILURE")
        worker.save(target / "result.json", worker.wire({"keys": planned[k]["keys"],
                    "key_sha256": planned[k]["key_sha256"], "private_fixture_only": True, "computed_keys": 0}))
        return 0

    worker.H, worker.ROOT = folder, folder / "buckets"
    worker.set_up = scoped
    worker.authority = lambda *_: ARTIFICIAL
    worker.real = sys.modules["_c100_c99"].with_failure_receipt(mocked_calc)
    if effect == "lane0":
        sys.argv = [str(ENTRY), "--lane", "0"]
    elif effect == "lane1":
        sys.argv = [str(ENTRY), "--lane", "1"]
    else:
        evidence.need(effect == "empty-resume", "PRICE77_PRIVATE_MODE_UNKNOWN")
        sys.argv = [str(ENTRY), "--resume-bucket", str(FIRST[0])]
    return worker.main()


def run_fixture():
    with TemporaryDirectory(dir=HOME, prefix="price77-private-") as first_tmp, \
         TemporaryDirectory(dir=HOME, prefix="price77-private-") as resume_tmp:
        first, resume = Path(first_tmp).resolve(), Path(resume_tmp).resolve()

        def actual(root, mode, expected_exit, expected_status):
            cmd = [sys.executable, "-B", str(ENTRY), "child", str(root), mode]
            with subprocess.Popen(cmd, cwd=evidence.PROJECT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  start_new_session=True, text=True) as child:
                out, err = child.communicate(timeout=30)
                pid, status = child.pid, child.returncode
            evidence.need(status == expected_exit, "PRICE77_PRIVATE_CHILD_EXIT_DRIFT:" + out[-800:] + err[-1800:])
            tag = root / (f"resume_28_{pid}_result.json" if mode == "empty-resume" else f"lane_{mode[-1]}_{pid}_result.json")
            ref, result = evidence.doc(tag)
            row, = result["records"]
            evidence.need(result["pid"] == pid and row["status"] == expected_status
                          and row["bucket"] == (31 if mode == "lane1" else 28),
                          "PRICE77_PRIVATE_CHILD_RECEIPT_OUTSIDE_NARROW_SCOPE")
            if mode == "empty-resume":
                evidence.need("NO_OWNED_PREFIX_TO_RESUME_WITHOUT_NEW_READ" in row["error"],
                              "PRICE77_EMPTY_RESUME_DID_NOT_REFUSE")
            return {"pid": pid, "exit": status, "native_receipt_sha256": ref["sha256"],
                    "record": row, "role": mode}

        ok = actual(first, "lane0", 0, "COMPLETE_MATCH")
        success = first / "buckets/bucket_28/bucket_commit.json"
        committed = evidence.control(success)[0]
        repeated = actual(first, "lane0", 0, "ALREADY_COMMITTED")
        failed = actual(first, "lane1", 2, "FAILED_RETAINED_NO_CACHE_REOPEN")
        failure = first / "buckets/bucket_31/run1_failure.json"
        failure_ref, cause = evidence.doc(failure)
        evidence.need(cause["pid"] == failed["pid"] and "PRIVATE_INTENTIONAL_BEFORE_READ_FAILURE" in cause["error"],
                      "PRICE77_PRIVATE_FAILURE_RECEIPT_NOT_ACTUAL")
        reentry = actual(first, "lane1", 2, "EXISTING_UNCOMMITTED_RETAINED_NO_CACHE_REOPEN")
        absent = actual(resume, "empty-resume", 2, "FAILED_RETAINED_NO_CACHE_REOPEN")
        evidence.need(committed == evidence.control(success)[0] and failure_ref == evidence.control(failure)[0]
                      and {q.name for q in (first / "buckets").iterdir() if q.is_dir()} == {"bucket_28", "bucket_31"}
                      and not list((resume / "buckets").glob("bucket_*"))
                      and not list(first.rglob("read_ledger.jsonl")) and not list(first.rglob("window.parquet")),
                      "PRICE77_PRIVATE_PROOF_REENTRY_TOUCHED_OLD_OR_UNSELECTED_BUCKETS")
    return {"status": "PRICE77_ORIGINAL_C100_PRIVATE_LANE_REHEARSAL_PASSED", "buckets": list(FIRST),
            "actual_child_waits": [ok, repeated, failed, reentry, absent],
            "same_success_commit_on_reentry": True, "same_failure_receipt_on_reentry": True,
            "actual_calculator_replaced_with_private_fixture": True,
            "computed_production_keys": 0, "independent_numeric_readback_claimed": False, **evidence.ZERO}


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "child":
        raise SystemExit(run_worker(Path(sys.argv[2]), sys.argv[3]))
    evidence.need(len(sys.argv) == 1, "PRICE77_PRIVATE_COMMAND_ONLY")
    print(json.dumps(run_fixture(), ensure_ascii=False, indent=2))
