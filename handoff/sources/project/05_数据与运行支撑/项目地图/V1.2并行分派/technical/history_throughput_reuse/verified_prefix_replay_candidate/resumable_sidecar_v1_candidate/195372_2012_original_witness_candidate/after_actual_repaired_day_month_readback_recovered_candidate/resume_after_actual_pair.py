"""Wait for the repaired actual pair, then resume the exact 195372 witness."""

from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import subprocess
import sys


HERE = Path(__file__).resolve().parent
RELEASE = "2293b6c3c2c3bf147172794cfbd18530e568b5ad0ff989192d6dfd5a2f2a5288"
SOURCE = HERE.parent / "after_cross016_024_candidate/controller_after_day_month.py"
if sha256(SOURCE.read_bytes()).hexdigest() != "3cfc4ec1ae0c7991c9f4888bd394cdeae754889ee06f2f1e7d88c1fb44e0ac7b":
    raise ValueError("Original technical controller changed")
spec = spec_from_file_location("_original_technical_owner", SOURCE)
original = module_from_spec(spec)
spec.loader.exec_module(original)


def release():
    return original.support.released(HERE, "RELEASE.json", RELEASE, "members")


def main():
    original.need(sys.argv[1:] in (["verify"], ["run"]), "Use verify or run")
    actual = release()
    if sys.argv[1] == "verify":
        print(json.dumps(actual, ensure_ascii=False))
        return 0
    original.PAIR = original.LANES / "monthly/daily_month_next_after_wave27_import_recovery_candidate"
    original.PRIOR = original.PAIR / "controller_after_cross_run_002"
    original.ORIGINAL_FINAL = original.PAIR / "adoption_candidate/FINAL_READBACK.json"
    original.ENTRY = HERE / "controller.py"
    original.release = release
    audit = HERE / "controller_after_formal_readback_recovery"
    audit.mkdir()
    try:
        original.run(audit, actual)
    except (ValueError, OSError, TypeError, KeyError, subprocess.SubprocessError) as error:
        original.seal(audit / "FAILURE.json", {"status": "PRESERVE_ORIGINAL_195372_STATE",
                      "at": original.now().isoformat(), "reason": str(error), "scope": original.SCOPE})
        print(str(error), file=sys.stderr)
        return 75
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
