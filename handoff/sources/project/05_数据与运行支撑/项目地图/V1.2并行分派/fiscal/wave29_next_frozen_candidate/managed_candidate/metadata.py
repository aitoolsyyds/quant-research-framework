"""Run the original 2021 fiscal preflight, independently of formal predecessor status."""
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import managed as M

F = M.F


def main():
    sys.addaudithook(F.P.guard)
    prior = F.bound({"path": str(F.PRIOR_PIN), "bytes": F.PRIOR_PIN.stat().st_size, "sha256": F.PRIOR_SHA})
    queue = F.queue(prior)
    license_proofs = F.licenses(prior)
    metadata = F.actual_metadata(prior, queue, license_proofs)
    print(json.dumps({"queue": queue, "license_receipts": license_proofs, **metadata}, ensure_ascii=False))


if __name__ == "__main__":
    main()
