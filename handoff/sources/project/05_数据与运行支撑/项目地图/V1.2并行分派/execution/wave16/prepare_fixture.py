"""Write the explicitly local 02-shaped fixture and native option stage requests."""
from decimal import Decimal
from pathlib import Path
import json
import sys

from spx_native import HERE, INSTRUMENT, POLICY, SCOPE, TARGET_SCHEMA, accepted_terms, hash_body, market_cuts, read_json


def fixture(out):
    out = out.resolve()
    assert out.parent == HERE or HERE in out.parents
    out.mkdir()
    policy, terms = read_json(POLICY), accepted_terms()
    quote, settlement = terms["quote"], terms["cash_settlement_reference"]
    cuts = market_cuts(policy, terms)
    target = {"schema_version": TARGET_SCHEMA, "publisher": "wave16_local_research_fixture",
              "asset_class": policy["asset_class"], "scope": SCOPE, "mode": "local_historical_replay",
              "strategy_id": policy["strategy_id"], "instrument_id": INSTRUMENT, "currency": "USD",
              "quantity": 1, "side": "buy_to_open", "quote_sha256": hash_body(quote), "policy_sha256": hash_body(policy),
              "decision_at": "2023-08-25T19:44:59Z", "earliest_execution_at": cuts["open"],
              "expires_at": "2023-08-25T19:46:00Z"}
    key = hash_body(target)
    bundle = {"target": {"status": "TARGET", "target_id": key, "target": target}}
    for stage in ("open", "mark", "expiry", "cash_delivery"):
        request = {"kind": stage, "instrument_id": INSTRUMENT, "target_id": key,
                   "mode": "local_historical_replay", "modeled_at_utc": cuts[stage]}
        if stage == "open":
            request.update(reference_sha256=hash_body(quote), option_points=quote["ask"])
        elif stage == "mark":
            mid = (Decimal(quote["bid"]) + Decimal(quote["ask"])) / 2
            request.update(reference_sha256=hash_body(quote), option_points=str(mid))
        elif stage == "expiry":
            request.update(reference_sha256=hash_body(settlement), set_value=settlement["value"])
        bundle[stage] = request
    for name, value in bundle.items():
        (out / (name + ".json")).write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")
    return target["instrument_id"]


if __name__ == "__main__":
    print(fixture(Path(sys.argv[1])))
