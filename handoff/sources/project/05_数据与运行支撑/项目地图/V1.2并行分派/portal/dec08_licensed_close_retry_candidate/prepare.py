"""Prepare only the selected second attempt through the unchanged native 05 validator."""

from argparse import ArgumentParser
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from retry import ATTEMPT, PROPOSALS, bind_follower, native, need, own_start, prepare, read, verify_claim


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--grant", required=True, type=Path)
    parser.add_argument("--batch-id", required=True)
    args = parser.parse_args()
    started = own_start(ATTEMPT, read(ATTEMPT / "START.json")["first_actual_empty"]["sha256"])
    verify_claim(ATTEMPT, started)
    received, payload = ATTEMPT / "RECEIPT.json", ATTEMPT / "licensed_prices_private.csv"
    batch = bind_follower(ATTEMPT).complete(received, payload, args.grant, started)
    need(batch == args.batch_id, "RETRY_GRANT_BATCH_DOES_NOT_MATCH")
    print(json.dumps(prepare(ATTEMPT, PROPOSALS, args.grant, batch, native.utc().isoformat()), ensure_ascii=False))
