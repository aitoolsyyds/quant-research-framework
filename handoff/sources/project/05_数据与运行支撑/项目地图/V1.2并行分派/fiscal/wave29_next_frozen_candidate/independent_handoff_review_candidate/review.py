"""Replay the sealed Wave29 day() and untouched receipts with virtual private mutations."""
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace

HERE = Path(__file__).resolve().parent
BATCH = HERE.parent
MANAGED = BATCH / "managed_candidate"
REPAIR = BATCH / "controller_handoff_repair"
SOURCE = MANAGED / "custody.py"
ARCHIVE = REPAIR / "custody.py.before"
REVIEWED_SHA = "d52f967173712f1873e493f9a623cf489a1f2aa51077ac32e7739dd301c436f4"


def load(path, data):
    module = ModuleType("_custody_review")
    module.__file__ = str(path)
    exec(compile(data, str(path), "exec"), module.__dict__)
    return module


def need(condition, message):
    if not condition:
        raise ValueError(message)


def check():
    present = SOURCE.read_bytes()
    if sha256(present).hexdigest() == REVIEWED_SHA:
        reviewed = present
    else:
        reviewed = (HERE / "reviewed_custody_snapshot.py").read_bytes()
    assert sha256(reviewed).hexdigest() == REVIEWED_SHA
    current = load(SOURCE, reviewed)
    previous = load(SOURCE, ARCHIVE.read_bytes())
    real = {}
    edits = {}

    def disk(path):
        if path not in real:
            real[path] = path.read_bytes()
        return real[path]

    def content(path):
        return edits[path] if path in edits else disk(path)

    def pin(path, raw=None):
        body = content(path) if raw is None else raw
        return {"path": str(path), "bytes": len(body), "sha256": sha256(body).hexdigest()}

    def bound(ref):
        return exact(Path(ref["path"]), ref)

    def exact(path, ref):
        need(pin(path) == ref, "INDEPENDENT_WRONG_PATH_OR_BYTES_OR_SHA256:" + path.name)
        return json.loads(content(path))

    def read(path):
        return json.loads(disk(path))

    def edit(path, value):
        edits[path] = json.dumps(value, ensure_ascii=False).encode()

    stage_path = MANAGED / "attempt-001/STAGING.json"
    unsigned_path = REPAIR / "UNSIGNED_PREVIEW.json"
    stage = read(stage_path)
    unsigned = read(unsigned_path)
    stated = stage["predecessors"]
    books = stated["current_bookkeeping"]["books"]
    progress = bound(next(ref for name, ref in books.items() if "阶段进度" in name))
    event_path = Path(next(ref for name, ref in books.items() if name.endswith(".jsonl"))["path"])
    events = [json.loads(line) for line in disk(event_path).splitlines()]
    assert all(pin(Path(ref["path"])) == ref for ref in books.values())

    binding = unsigned["order_binding"]
    assert set(binding) == {"formal_files", "predecessors", "queue_order", "schema", "scope",
                            "shared_lock", "staging", "task_identity"}
    assert binding["staging"] == pin(stage_path)
    assert binding["formal_files"] == books == stage["baseline"]["fiscal_transaction_files"]
    assert binding["predecessors"] == stated and binding["scope"] == stage["scope"]
    assert binding["shared_lock"] == stage["shared_lock"] == stated["same_inode"]
    assert unsigned["status"] == "WAVE29_REVIEW_ONLY_UNSIGNED" and unsigned["production_started"] is False
    assert stage["effects"] is False and stage["formal_write"] is False
    assert (stage["scope"], stage["periods"], stage["expected_keys"], stage["expected_samples"],
            len(stage["prepared_manifest"])) == ("fiscal162.202101.202102", ["202101", "202102"], 861516, 5832, 709)
    assert (stage["baseline"]["official_months"], stage["baseline"]["official_keys"]) == (132, 50920974)
    assert stage["code"][str(SOURCE)] == pin(SOURCE, reviewed)

    mock = SimpleNamespace(P=SimpleNamespace(pin=pin, exact=exact), bound=bound, need=need)
    args = (mock, stated["same_inode"], stated["cross26"], stated["fiscal132"], books, progress, events)
    actual = current.day(*args)
    assert actual == stated["daily_month"]

    outer_path = current.DAY_OUTER / "RESULT.json"
    final_path = current.DAY_ADOPT / "FINAL_READBACK.json"
    post_path = current.DAY_ADOPT / "FORMAL_POST.json"
    outer = read(outer_path)
    final = read(final_path)
    post = read(post_path)
    corrected = outer | {"status": "DAILY03_MONTH36_NATIVE_AND_FORMAL_READ_BACK"}
    results = {}

    def run_case(name, expected, code=current):
        try:
            code.day(*args)
            result = "PASS"
        except ValueError as error:
            result = str(error)
        assert result == expected, (name, result)
        results[name] = result
        edits.clear()

    refusal = "WAVE29_EXACT_DAY03_MONTH36_NATIVE_AND_FORMAL_PAIR_REQUIRED"
    run_case("previous_code_with_real_receipts", refusal, previous)
    edits[outer_path] = disk(outer_path) + b"\n"
    run_case("wrong_digest_in_legacy_label_real_outer", refusal)
    edit(outer_path, corrected | {"pair": ["other39-daily6.02.2024", "month61.33.2018"]})
    run_case("corrected_label_wrong_old_scope", refusal)
    edit(final_path, final | {"native_result": final["native_result"] | {"sha256": "0" * 64}})
    run_case("wrong_native_result_pin", "INDEPENDENT_WRONG_PATH_OR_BYTES_OR_SHA256:RESULT.json")
    edit(post_path, post | {"pair": current.DAILY_SCOPE})
    edit(final_path, final | {"formal_post": pin(post_path)})
    edit(outer_path, corrected | {"formal": pin(final_path)})
    run_case("relinked_formal_post_using_wrong_pair_type", refusal)
    edit(outer_path, corrected)
    run_case("changed_outer_bytes_with_accepted_corrected_label", "PASS")
    assert actual == current.day(*args)

    print(json.dumps({
        "at": datetime.now(timezone.utc).isoformat(),
        "actual_staged_day_replayed": actual,
        "reviewed_code": pin(SOURCE, reviewed),
        "actual_post_native_result": post["pair"],
        "stage": pin(stage_path),
        "unsigned": pin(unsigned_path),
        "scope": stage["scope"],
        "keys_samples_source_count": [stage["expected_keys"], stage["expected_samples"], len(stage["prepared_manifest"])],
        "official_prior": [stage["baseline"]["official_months"], stage["baseline"]["official_keys"]],
        "cases": results,
        "lock_opened": False,
        "cross_run": False,
        "issued_or_formal_write": False,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    check()
