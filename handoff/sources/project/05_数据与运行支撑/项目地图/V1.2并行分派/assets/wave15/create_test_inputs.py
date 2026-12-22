"""Freeze labeled synthetic ETF test cases and an isolated control grant."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT = HERE / "fixtures"
SCOPE = "synthetic_etf_simulation_control_only"
A, B = "SHARADAR:999999981", "SHARADAR:999999982"


def encode(body):
    return json.dumps(body, sort_keys=True, separators=(",", ":")).encode()


def freeze(path, body):
    data = encode(body)
    path.write_bytes(data)
    return sha256(data).hexdigest()


def main():
    OUT.mkdir(exist_ok=True)
    days = ["2022-06-16", "2022-06-17", "2022-06-21", "2022-06-22"]
    times = [day + ("T13:30:00Z" if index <= 1 else "T20:00:00Z") for index, day in enumerate(days)]
    decisions = [day + ("T13:29:00Z" if index <= 1 else "T19:59:00Z") for index, day in enumerate(days[:3])]
    policy = {
        "scope": SCOPE, "strategy_id": "wave15-mom12m-etf", "policy_id": "wave15-synthetic-risk-v1",
        "account_id": "wave15-control-etf", "currency": "USD", "route": "SYNTH_ARCX",
        "valid_from": "2022-06-01T00:00:00Z", "valid_until": "2022-07-01T00:00:00Z",
        "received_at": "2022-06-01T00:01:00Z",
        "budget": "1000.00", "fee_bps": 25, "share_increment": "1",
        "max_positions": 1,
        "order_authorization": False, "user_business_approval": None,
        "limits": {"max_order_qty": "10", "max_position_pct": "100",
                   "max_gross_exposure_pct": "100", "max_drawdown_pct": "10"},
    }
    members = [{"security_id": asset, "asset_class": "ETF", "currency": "USD", "listing_mic": "ARCX",
                "unit": "one_fund_share", "valid_from": policy["valid_from"], "valid_until": policy["valid_until"],
                "qualification_received_at": "2022-06-01T00:02:00Z"}
               for asset in (A, B)]
    scores = [{"security_id": asset, "score": score, "input_received_at": days[0] + "T13:25:00Z",
               "observed_at": days[0] + "T13:20:00Z", "rating_received_at": days[0] + "T13:26:00Z"}
              for asset, score in ((A, "0.35"), (B, "0.20"))]
    quotes = [{"id": "open" if idx == 0 else "exit", "security_id": A, "currency": "USD",
               "route": policy["route"], "unit": "one_fund_share", "observed_at": days[idx] + "T13:27:00Z",
               "received_at": days[idx] + "T13:28:00Z", "valid_until": days[idx] + "T13:32:00Z",
               "withdrawn_at": None, "withdrawal_received_at": None, "bid": bid, "ask": ask,
               "bid_shares": 15, "ask_shares": 15}
              for idx, (bid, ask) in enumerate((("99.99", "100.00"), ("101.00", "101.01")))]
    scenario = {"scope": SCOPE, "batch_id": "wave15-synthetic-etf-batch", "strategy_id": policy["strategy_id"],
                "authority_id": "wave15-delegated-test-only", "account": policy["account_id"],
                "factor": "Mom12m", "version": "synthetic-raw-rating-v1", "period": "202206",
                "policy": policy, "members": members, "scores": scores, "quotes": quotes,
                "cutoff": decisions[0], "decisions": decisions, "cuts": times,
                "target_expiries": [days[0] + "T13:31:00Z", days[1] + "T13:31:00Z", days[2] + "T20:01:00Z"],
                "report_inputs_ready_at": "2022-06-22T20:05:00Z",
                "cash_distribution": {"security_id": A, "cash_per_unit": "1.25",
                                      "received_at": "2022-06-14T20:00:00Z", "ex_at": times[1], "pay_at": times[-1]}}
    def edit(section, values, index=None):
        result = deepcopy(scenario)
        destination = result[section] if index is None else result[section][index]
        destination.update(values)
        return result

    scenarios = {
        "positive": scenario,
        "no-approval": deepcopy(scenario),
        "mixed-stock": edit("members", {"asset_class": "COMMON_STOCK"}, 1),
        "late-membership": edit("members", {"qualification_received_at": days[0] + "T13:29:01Z"}, 1),
        "late-policy-receipt": edit("policy", {"received_at": days[0] + "T13:29:01Z"}),
        "late-rating": edit("scores", {"rating_received_at": days[0] + "T13:29:00.000001Z"}, 1),
        "no-quote-receipt": edit("quotes", {"received_at": None}, 0),
        "late-quote": edit("quotes", {"received_at": days[0] + "T13:29:01Z"}, 0),
        "withdrawn": edit("quotes", {"withdrawn_at": days[0] + "T13:29:25Z",
                         "withdrawal_received_at": days[0] + "T13:29:26Z"}, 0),
        "withdrawn-before-decision-late-receipt": edit("quotes", {"withdrawn_at": days[0] + "T13:28:55Z",
                          "withdrawal_received_at": days[0] + "T13:29:26Z"}, 0),
        "expired-quote": edit("quotes", {"valid_until": days[0] + "T13:30:00Z"}, 0),
        "insufficient-size": edit("quotes", {"ask_shares": 8}, 0),
        "wrong-route": edit("quotes", {"route": "WRONG_ROUTE"}, 0),
        "late-policy": edit("policy", {"valid_from": days[0] + "T13:29:01Z"}),
        "risk-denied": edit("policy", {"limits": {**policy["limits"], "max_order_qty":"8"}}),
        "wrong-clock": {**deepcopy(scenario), "decisions": [times[0], *decisions[1:]], "cutoff": times[0]},
    }
    registry = {"scope": SCOPE, "authority_id": scenario["authority_id"], "fixtures": {}}
    for key, body in scenarios.items():
        path = OUT / f"{key}.json"
        registry["fixtures"][key] = {"name": path.name, "input_sha256": freeze(path, body),
            "policy_sha256": (None if key == "no-approval" else sha256(encode(body["policy"])).hexdigest())}
    print(freeze(OUT / "registry.json", registry))


if __name__ == "__main__":
    main()
