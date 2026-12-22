"""Exercise original metadata-only stage with real custody and private outputs."""
import os
from pathlib import Path
import shutil
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent
MANAGED = ROOT / "managed_pair_candidate"
PRIVATE = MANAGED / sys.argv[1]
if not PRIVATE.name.startswith("private_stage_rehearsal_") or PRIVATE.parent != MANAGED:
    raise ValueError("EXCLUSIVE_PRIVATE_STAGE_NAME_REQUIRED")
MARKER = "private-stage-rehearsal-no-coordinator-authority"
sys.path.insert(0, str(MANAGED))

import contract
import controller
import month_adapter
import native
import prepare_pair
import preflight_candidate
import release


def main():
    PRIVATE.mkdir(exist_ok=True)
    for name in [*contract.CODE, "QUEUE_SCAN.json"]:
        dest = PRIVATE / name
        dest.parent.mkdir(parents=True, exist_ok=True)
        if dest.is_file():
            if dest.read_bytes() != (MANAGED / name).read_bytes():
                raise ValueError("PRIVATE_STAGE_INPUT_CHANGED:" + name)
        else:
            shutil.copyfile(MANAGED / name, dest)
    with (patch.dict(os.environ, {"CODEX_THREAD_ID": MARKER}),
          patch.multiple(prepare_pair, HERE=PRIVATE, CUSTODY=PRIVATE / "PREDECESSORS.json",
                         INPUTS=PRIVATE / "PAIR_INPUTS.json", ISSUER=MARKER),
          patch.multiple(contract, HERE=PRIVATE, ISSUER=MARKER),
          patch.object(preflight_candidate, "HERE", PRIVATE)):
        status = preflight_candidate.preflight_main(stage=True)
        if status == 0 and MARKER not in (PRIVATE / "PAIR_INPUTS.json").read_text():
            raise RuntimeError("PRIVATE_STAGE_AUTHORITY_REQUIRED")
        return status


if __name__ == "__main__":
    raise SystemExit(main())
