"""Bind the managed slot to the actual 140 → Cross096 → day910/month668 completion."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import preflight as prior

FISCAL = HERE.parents[1]
W30 = FISCAL / "wave30_202103_202104_readonly_candidate"
OLD_SHA = "fe8347895bcb3b0ab625ab814669e88f4fdb047e4e54d8934a64726ea437d2f1"
TERMINAL_SHA = "52f6b125a6c80946dc50c3b4a4db43c97d2d4aa6d9fd8dc94d7c0c704e6dd8c3"
PAIR_STAGE_SHA = "0269a891a7380e93d4c10bfb245eca510b7ac6769166b4d381231ef209ebe3a5"


def selected():
    old = prior.module(W30 / "preflight.py", OLD_SHA, "_original_managed54_fiscal_metadata")
    old.metadata_guard(set())
    if not prior.PAIR_FORMAL.is_file():
        return {"status": "WAIT_ACTUAL_DAY07_MONTH33_FORMAL_910_668", "scope": prior.SCOPE}, 75
    final_ref = old.pin(prior.PAIR_FORMAL, prior.PAIR_FORMAL_SHA)
    final = old.exact(final_ref)
    books = {name: old.pin(Path(ref["path"])) for name, ref in final["formal_books"].items()}
    _, fiscal_info = prior.official_140(old, books, final)
    terminal = old.pin(prior.PAIR_JOB / "NATIVE_TERMINAL_READBACK.json", TERMINAL_SHA)
    predecessors = prior.actual_shared(old, terminal, final_ref, fiscal_info)
    locator = old.pin(prior.PAIR / "PREDECESSORS.json", PAIR_STAGE_SHA)
    stage = old.exact(locator)
    shared = stage["shared_lock"]
    closed = old.exact(predecessors["day07_month33_actual_release"])
    lock = Path(shared["path"])
    info = lock.lstat()
    prior.need(shared == {"path": closed["path"], "device": closed["device"], "inode": closed["inode"]}
               == {"path": str(lock.resolve()), "device": info.st_dev, "inode": info.st_ino},
               "DAY07_MONTH33_ORIGINAL_RELEASED_INODE_CHANGED")
    prior.need(all(old.pin(Path(ref["path"])) == ref for ref in books.values()), "CURRENT_FORMAL_MOVED_DURING_CHAIN")
    fiscal = old.exact(fiscal_info["wave32_formal"])
    result = {"status": "ACTUAL_SELECTED_FISCAL140_CROSS096_JOINT910_668_VERIFIED", "scope": prior.SCOPE,
              "same_inode": shared, "locator": locator, "cross096": stage["cross_if_preceded"],
              "fiscal140": {"formal": fiscal_info["wave32_formal"], "native_terminal": fiscal_info["wave32_original_terminal"],
                            "actual_parent": fiscal_info["wave32_original_parent"],
                            "same_inode_release": fiscal_info["wave32_same_inode_release"],
                            "actual_formal_wait": fiscal_info["wave32_publisher_wait"], "formal_at": fiscal["at"]},
              "joint": {"formal": final_ref, "actual_native": terminal, "actual_native_wait": final["native_wait"],
                        "post_wait": final["post_wait"], "actual_same_inode_release": final["same_inode_release"],
                        "formal_at": final["at"], "formal_books": books}}
    return result, 0


if __name__ == "__main__":
    prior.need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ORIGINAL_ISOLATED_CHAIN_REQUIRED")
    try:
        answer, code = selected()
    except (ValueError, OSError, KeyError, TypeError, AssertionError) as error:
        answer, code = {"status": "REFUSE_PRESERVE", "scope": prior.SCOPE, "reason": str(error)}, 2
    print(json.dumps(answer | {"production_lock_opened": False, "production_started": False}, ensure_ascii=False))
    raise SystemExit(code)
