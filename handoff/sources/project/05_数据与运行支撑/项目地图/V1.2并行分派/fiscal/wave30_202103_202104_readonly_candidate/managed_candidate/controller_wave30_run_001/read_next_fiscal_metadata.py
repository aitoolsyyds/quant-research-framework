"""Read the frozen D111 task 52 against the current accepted custody baseline."""

from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys


FISCAL = Path(__file__).resolve().parents[3]
CHECKER = FISCAL / "wave29_next_frozen_candidate/controller_handoff_repair/check_next_fiscal_metadata.py"
CHECKER_SHA256 = "5751a980bb6be5231463382e619de1606fec7e511b6ec54f6d681b5416f1c1a3"
NEXT = "fiscal162.202105.202106"


def check_bookmarks(config):
    axis = config["FISCAL162_formal_axis_current"]
    accepted = set(axis["accepted_periods"])
    assert len(accepted) == len(axis["accepted_periods"]) == 134
    assert axis["accepted_keys"] == 51_782_490
    assert {"202101", "202102"} <= accepted
    assert {"202103", "202104", "202105", "202106"}.isdisjoint(accepted)


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and len(sys.argv) == 1
    raw = CHECKER.read_bytes()
    assert CHECKER.resolve() == CHECKER and sha256(raw).hexdigest() == CHECKER_SHA256
    spec = spec_from_file_location("_wave30_next_fiscal_original_d111_metadata", CHECKER)
    original = module_from_spec(spec)
    sys.modules[spec.name] = original
    exec(compile(raw, str(CHECKER), "exec"), vars(original))
    original.check_bookmarks = check_bookmarks
    result = original.record(NEXT)
    assert result["queue_ordinal"] == 52 and result["native"]["scope"] == NEXT
    assert result["native"]["numeric_body_opens"] == 0
    assert not any(result[name] for name in ("production_started", "production_lock_opened", "formal_written"))
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
