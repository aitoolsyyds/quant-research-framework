"""Verify the actual Fiscal142, Cross112 and day09/month36 handoff."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import preflight as candidate

OLD_SHA = "fe8347895bcb3b0ab625ab814669e88f4fdb047e4e54d8934a64726ea437d2f1"


def selected():
    old = candidate.module(candidate.W30 / "preflight.py", OLD_SHA, "_fiscal142_metadata_contract")
    old.metadata_guard(set())
    fiscal_pin = old.pin(candidate.FINAL, candidate.FINAL_SHA)
    fiscal = old.exact(fiscal_pin)
    final_ref = old.pin(candidate.PAIR_FORMAL) if candidate.PAIR_FORMAL.is_file() else None
    final = old.exact(final_ref) if final_ref else None
    books = {name: old.pin(Path(ref["path"])) for name, ref in fiscal["formal_books"].items()}
    _, fiscal_info = candidate.official_142(old, books, final)
    terminal = old.pin(candidate.PAIR_JOB / "NATIVE_TERMINAL_READBACK.json", candidate.PAIR_NATIVE_SHA)
    predecessors = candidate.actual_shared(old, terminal, final_ref, fiscal_info)
    locator = old.pin(candidate.PAIR / "PREDECESSORS.json", candidate.PAIR_STAGE_SHA)
    stage = old.exact(locator)
    shared = stage["shared_lock"]
    closed = old.exact(predecessors["day09_month36_actual_release"])
    lock = Path(shared["path"])
    info = lock.lstat()
    candidate.need(not lock.is_symlink()
                   and shared == {key: closed[key] for key in ("path", "device", "inode")}
                   == {"path": str(lock.resolve()), "device": info.st_dev, "inode": info.st_ino},
                   "DAY09_MONTH36_ORIGINAL_RELEASED_INODE_CHANGED")
    candidate.need(all(old.pin(Path(ref["path"])) == ref for ref in books.values())
                   and (old.pin(candidate.PAIR_FORMAL) if final_ref else None) == final_ref,
                   "CURRENT_FORMAL_MOVED_DURING_CHAIN")
    result = {
        "scope": candidate.SCOPE, "same_inode": shared, "locator": locator, "cross112": stage["cross_if_preceded"],
        "fiscal142": {"formal": fiscal_pin, "native_terminal": fiscal_info["wave33_original_terminal"],
                      "actual_parent": fiscal_info["wave33_original_parent"],
                      "same_inode_release": fiscal_info["wave33_same_inode_release"],
                      "actual_formal_wait": fiscal_info["wave33_publisher_wait"], "formal_at": fiscal["at"]},
        "joint": {"formal": final_ref, "actual_native": terminal,
                  "actual_native_wait": predecessors["day09_month36_actual_parent"],
                  "actual_same_inode_release": predecessors["day09_month36_actual_release"],
                  "formal_books": books},
    }
    if final_ref is None:
        return result | {"status": predecessors["status"], "pending_receipt": str(candidate.PAIR_FORMAL)}, 75
    result["joint"].update(post_wait=final["post_wait"], formal_at=final["at"])
    return result | {"status": "ACTUAL_SELECTED_FISCAL142_CROSS112_JOINT911_669_VERIFIED"}, 0


if __name__ == "__main__":
    candidate.need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ORIGINAL_ISOLATED_CHAIN_REQUIRED")
    try:
        answer, code = selected()
    except (ValueError, OSError, KeyError, TypeError, AssertionError) as error:
        answer, code = {"status": "REFUSE_PRESERVE", "scope": candidate.SCOPE, "reason": str(error)}, 2
    print(json.dumps(answer | {"production_lock_opened": False, "production_started": False}, ensure_ascii=False))
    raise SystemExit(code)
