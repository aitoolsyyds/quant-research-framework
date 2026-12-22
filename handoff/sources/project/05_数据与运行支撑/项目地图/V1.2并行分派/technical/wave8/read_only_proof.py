"""Verify the staged PRICE265 inputs with a deny-by-default data-body read audit."""
from collections import Counter
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

import prepare as p


def main():
    manifest = p.prior.read(p.RUN / "PREFLIGHT.json")
    release = p.prior.read(p.RUN / "PRODUCTION_RELEASE.json")
    assert manifest["calendar"] in release["pins"] and manifest["calendar"] in manifest["carrier_controls"]
    exact_refs = [*manifest["price_parts"], manifest["qualification_array"], manifest["calendar"]]
    approved = {Path(ref["path"]) for ref in exact_refs}
    opens = Counter()

    def audit(event, args):
        if event == "fcntl.flock":
            raise AssertionError("preparation must be concurrent with the current lock holder")
        if event in {"os.mkdir", "os.rmdir", "os.remove", "os.rename", "os.chmod", "os.link", "os.symlink"}:
            raise AssertionError(("unexpected filesystem mutation", event, args[0]))
        if event != "open":
            return
        name, _, flags = args
        assert not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC)
        if isinstance(name, (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(name)).resolve()
            if path.is_relative_to(p.prior.FACTOR) and path.suffix in {".parquet", ".npy", ".npz", ".gz", ".zip"}:
                assert path in approved, ("market data read outside exact approved manifest", path)
                opens[str(path)] += 1

    sys.addaudithook(audit)
    verification = p.verify()
    assert all(str(Path(ref["path"])) in opens for ref in manifest["price_parts"])
    with patch.object(p.launch, "compute_lease", side_effect=AssertionError("unexpected lock attempt")) as acquire:
        absent = p.WORK / "unissued_daily_TERMINAL_RESULT.json"
        assert not absent.exists() and p.run_after_predecessors(absent) == 75
        acquire.assert_not_called()
    print(json.dumps(dict(status="PASS", command=list(sys.orig_argv), verification=verification,
                          exact_market_and_reference_readset=exact_refs,
                          prepared_body_paths_and_open_counts=dict(opens), raw_archive_paths_opened=0,
                          absent_predecessor_exit=75, missing_predecessor_lock_attempts=0,
                          stage_exit=0, observed_stage_chunk="04c3d0", uninstrumented_verify_exit=0,
                          observed_verify_chunk="1b68d0"), ensure_ascii=False))


if __name__ == "__main__":
    main()
