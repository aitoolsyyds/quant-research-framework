"""Read the real Wave25 evidence and exercise the actual Wave26 schema in a temporary directory."""

import ast
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import FunctionType, SimpleNamespace

HERE = Path(__file__).resolve().parent
WAVE = HERE.parent
ORIGINAL = WAVE / "adoption_candidate/adopt.py"
CANDIDATE = HERE / "adopt_rebound_source.py.txt"
OLD26 = "d399a9dc2f745d955745d56ec9d7a08bb8176cb94baed845d5285cbc91e321b0"
NEW26 = "ba426e0e6ba7b49c7b9fe2a31ae5ec11c54b926d45c973b3457e47fc2e1ed259"
OLD25 = "0453ef88ad880a8dd58acddca1296c63926b18f554abf870b958cb113d575d74"
NEW25 = "0afab8a3bb94bb00050bba2228d9ce0a1497a1e8dfe1257f02b6a30546a9b4ff"


def audit(event, args):
    if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf"}:
        raise PermissionError("OFFLINE_LOCKFREE_VERIFY_ONLY")
    if event != "open" or isinstance(args[0], int):
        return
    path = Path(os.fsdecode(args[0])).resolve()
    if path.suffix in {".lock", ".parquet", ".gz", ".zst", ".zip", ".feather", ".npy", ".npz", ".arrow"}:
        raise PermissionError("NO_PRODUCTION_LOCK_OR_DATA_BODY:" + str(path))
    if args[2] & (os.O_CREAT | os.O_APPEND | os.O_TRUNC | os.O_RDWR | os.O_WRONLY):
        if not path.is_relative_to(HERE) and path != Path(os.devnull):
            raise PermissionError("NO_WRITES_OUTSIDE_REBIND_CANDIDATE:" + str(path))


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def reject(call, text, kind=ValueError):
    try:
        call()
    except kind as error:
        if text not in str(error):
            raise
    else:
        raise AssertionError("Expected rejection: " + text)


def verify():
    assert digest(ORIGINAL) == OLD26 and digest(CANDIDATE) == NEW26
    w25 = WAVE.with_name("wave25_next_frozen_candidate") / "adoption_candidate"
    assert digest(w25 / "adopt.py") == NEW25
    assert digest(w25 / "recovery_001/adopt_pre_native_schema.py") == OLD25
    old = subprocess.run([sys.executable, "-I", "-B", str(ORIGINAL), "attempt-001", "gate"],
                         capture_output=True, text=True, check=False, timeout=45)
    assert old.returncode != 0 and "WAVE25_ORIGINAL_ADOPTION_DRIVER_CHANGED" in old.stderr
    # In-memory execution retains the exact canonical __file__ without installing anything.
    source = CANDIDATE.read_text()
    rebound = {"__file__": str(ORIGINAL), "__name__": "candidate_read_only_verification"}
    exec(compile(source, str(CANDIDATE), "exec"), rebound)
    assert rebound["DRIVER"] == ORIGINAL and rebound["older"].DRIVER == w25 / "adopt.py"
    native = sys.modules["managed"]
    older = rebound["older"]
    inherited = rebound["base_native_custody"].__code__.co_consts
    assert "wave24_scope" in inherited and "wave25_scope" not in inherited and "wave26_scope" not in inherited
    w25_proof = older.native_custody()
    w25_record = native.P.read(Path(w25_proof["native_readback"]["path"]))
    assert w25_record["scope"] == w25_record["wave24_scope"] == "fiscal162.202004.202005"
    assert "wave25_scope" not in w25_record and "wave26_scope" not in w25_record

    # Use the actual borrowed Wave26 collector with a private pre-release payload and fake refs.
    # Calling publish=False keeps the collector itself read-only.
    fixture = {"formal_posted": False, "scope": native.SCOPE, "keys": native.KEYS,
               "fixed_samples": native.SAMPLES, "original_launch": "discarded from physical terminal",
               "publication_baseline": "discarded from physical terminal"}
    stage, order, release = ({"sha256": value} for value in ("stage", "order", "closed"))
    normalized = {key: value for key, value in fixture.items() if key not in {"original_launch", "publication_baseline"}}
    with TemporaryDirectory(dir=HERE, prefix="private-rebind-") as root:
        path = Path(root) / "NATIVE_TERMINAL_READBACK.json"
        context = native.collect.__globals__ | {
            "BOARD": path.parent, "real_terminal": lambda _ns: (normalized, stage, order),
            "observed_release": lambda *_: release,
        }
        collect = FunctionType(native.collect.__code__, context)
        physical = collect(None, False)
        assert physical["scope"] == physical["wave24_scope"] == "fiscal162.202006.202007"
        assert "wave25_scope" not in physical and "wave26_scope" not in physical and not path.exists()
        observed = {"native_readback": {}, "stage": stage, "order": order}
        engine_node = next(fn for fn in ast.parse(source).body if isinstance(fn, ast.FunctionDef) and fn.name == "engine")
        matcher = next(fn for fn in engine_node.body if isinstance(fn, ast.FunctionDef) and fn.name == "original_terminal")
        check = rebound | {"native": SimpleNamespace(BOARD=path.parent), "observed": observed, "terminal": lambda: fixture | {"release": release}}
        exec(compile(ast.Module(body=[matcher], type_ignores=[]), str(CANDIDATE), "exec"), check)

        def check_fixture(record):
            path.write_text(json.dumps(record))
            observed["native_readback"] = native.P.pin(path)
            return check["original_terminal"].__wrapped__()

        assert check_fixture(physical)["scope"] == native.SCOPE
        reject(lambda: check_fixture(physical | {"wave24_scope": w25_record["scope"]}), "WAVE26_REAL_TERMINAL_REPLAY_CHANGED")
        reject(lambda: check_fixture(physical | {"wave26_scope": native.SCOPE}), "WAVE26_REAL_TERMINAL_REPLAY_CHANGED")
        wrong_label = physical.copy()
        wrong_label["wave26_scope"] = wrong_label.pop("wave24_scope")
        reject(lambda: check_fixture(wrong_label), "WAVE26_REAL_TERMINAL_REPLAY_CHANGED")

    assert rebound["source_engine"]() is not None
    read_review = older.checked_review()
    driver = json.loads((w25 / "INDEPENDENT_REVIEW.json").read_bytes())["driver"]
    assert driver == native.P.pin(w25 / "adopt.py") and read_review[3] == w25_proof
    final = w25 / "FINAL_READBACK.json"
    if final.is_file():
        previous, actual = rebound["previous_engine"]()
        assert actual == w25_proof and "adapter_for" in previous
        final_doc = native.P.read(final)
        formal_previous_readback = {"status": "PASSED_REAL_WAVE25_FORMAL126_POST_AND_REVIEW",
                                    "final": native.P.pin(final), "actual_post_wait": final_doc["post_wait"],
                                    "independent_review": final_doc["independent_review"],
                                    "formal": final_doc["formal_receipt"]}
    else:
        formal_previous_readback = "PENDING_CANONICAL_WAVE25_FORMAL_RECEIPT"
    return {"status": "WAVE26_REBIND_EXACT_PRIVATE_AND_REAL_PREDECESSOR_READBACK_PASSED",
            "current_driver_old_exit": old.returncode, "current_driver_old_reason": "WAVE25_ORIGINAL_ADOPTION_DRIVER_CHANGED",
            "canonical_wave25_review_driver": driver, "canonical_wave25_native": w25_proof["native_readback"],
            "actual_wave25_formal_predecessor": formal_previous_readback,
            "wave26_physical_key_from_actual_collector": "wave24_scope", "wave26_physical_scope": physical["scope"],
            "wrong_scope_extra_or_renamed_key_rejected": True, "canonical_wave26_changed": False,
            "production_lock_opened": False, "production_started": False, "formal_write": False}


if __name__ == "__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    sys.addaudithook(audit)
    print(json.dumps(verify(), indent=2, ensure_ascii=False))
