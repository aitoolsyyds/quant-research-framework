"""Exercise the managed preview with the actual prehistory and private bad formal receipts."""

from contextlib import redirect_stdout
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
from pathlib import Path
from tempfile import mkdtemp
import json
import sys


HERE = Path(__file__).resolve().parent


def load(name):
    path = HERE / f"{name}.py"
    spec = spec_from_file_location(f"_wave31_boundary_{name}", path)
    module = module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def main():
    m, c = load("managed"), load("chain")
    witness = json.loads((HERE / "ACTUAL_MANAGED_PREVIEW_V2.json").read_bytes())
    real = c.JOINT
    checks = []
    fixture = Path(mkdtemp(prefix="private-joint-predecessor-", dir=HERE))
    missing, altered = fixture / "missing", fixture / "altered"
    missing.mkdir()
    altered.mkdir()
    (altered / "FINAL_READBACK.json").write_text('{"status":"NATIVE_PAIR_FORMAL_READBACK_PASSED","fixture":true}\n')
    refs = {name: c.pin(c.CONTROL / name) for name in c.BOOK_NAMES}
    before_lock = (c.LANES / "v12-heavy.lock").lstat()
    assert not m.HOME.exists() and not m.ORDER.exists() and not m.STAGING.exists()

    def private_probe(entry, deadline):
        assert entry == "chain.py", "D111 native replay must wait behind real joint formal receipt"
        return c.main()

    m.readonly_child = private_probe
    for root, expected_exit, reason in (
        (missing, 75, "WAIT_ACTUAL_RETRY002_JOINT_FORMAL_FINAL_AND_LIVE_THREE_BOOKS"),
        (altered, 2, "UNCHANGED_RECEIPT_REQUIRED:FINAL_READBACK.json"),
    ):
        c.JOINT = root
        out = StringIO()
        with redirect_stdout(out):
            returned = m.preview()
        result = json.loads(out.getvalue())
        assert returned == expected_exit and result["reason"] == reason, result
        assert all(result[key] is False for key in ("issued", "production_started", "production_lock_opened", "formal_written"))
        checks.append({"private_condition": root.name, "actual_managed_preview_exit": returned, "actual_reason": reason})
    c.JOINT = real
    after_lock = (c.LANES / "v12-heavy.lock").lstat()
    assert all(c.pin(c.CONTROL / name) == refs[name] for name in c.BOOK_NAMES)
    assert (before_lock.st_dev, before_lock.st_ino, before_lock.st_mtime_ns) == (
        after_lock.st_dev, after_lock.st_ino, after_lock.st_mtime_ns)
    assert not m.HOME.exists() and not m.ORDER.exists() and not m.STAGING.exists()
    assert witness["status"] == "WAVE31_READ_ONLY_SELECTED_PREDECESSORS_VERIFIED"
    assert witness["predecessors"]["current_bookkeeping"]["books"] == refs
    print(json.dumps({"status": "ALL_PRIVATE_JOINT_PREDECESSOR_BOUNDARIES_OBSERVED", "checks": checks,
                      "fixture": str(fixture), "three_books_identical": True, "production_controller_directory_exists": False,
                      "stage_exists": False, "order_exists": False, "production_started": False,
                      "production_lock_opened": False, "formal_written": False}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
