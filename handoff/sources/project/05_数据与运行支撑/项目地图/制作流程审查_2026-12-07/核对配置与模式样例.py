"""Verify the review examples for configuration binding and derived state."""

from datetime import datetime
from decimal import Decimal
import json


def effective_version(records, decided_at, intent_mode):
    eligible = [
        record for record in records
        if record["state"] == "effective" and record["mode"] == intent_mode
        and datetime.fromisoformat(record["starts_at"]) <= decided_at
    ]
    effective = max(eligible, key=lambda x: datetime.fromisoformat(x["starts_at"]))
    same_time = [x for x in eligible if x["starts_at"] == effective["starts_at"]]
    if len(same_time) != 1:
        raise ValueError("Effective configuration conflict")
    return effective["id"]


def allows_simulated_order(account_mode, verified_permissions, read_only):
    return account_mode == "paper" and verified_permissions and not read_only


def fill_ready_for_ledger(outcome, accepted_fills):
    return outcome == "confirmed_fill" and bool(accepted_fills)


def main():
    v1 = {"id": "CONFIG-01", "state": "effective", "mode": "paper",
          "starts_at": "2026-12-07T09:00:00+00:00"}
    draft = {"id": "CONFIG-02", "state": "draft", "mode": "paper",
             "starts_at": "2026-12-07T09:15:00+00:00"}
    effective = dict(draft, state="effective", starts_at="2026-12-07T09:30:00+00:00")
    initial_time = datetime.fromisoformat("2026-12-07T09:20:00+00:00")
    new_time = datetime.fromisoformat("2026-12-07T09:31:00+00:00")

    old_run_version_id = effective_version([v1, draft], initial_time, "paper")
    assert old_run_version_id == "CONFIG-01"
    assert effective_version([v1, draft], new_time, "paper") == old_run_version_id
    assert effective_version([v1, effective], initial_time, "paper") == old_run_version_id
    assert effective_version([v1, effective], new_time, "paper") == "CONFIG-02"
    try:
        effective_version([v1, dict(v1, id="CONFIG-03")], initial_time, "paper")
    except ValueError:
        conflict_rejected = True
    else:
        raise AssertionError("Equal effective versions should conflict")

    assert not allows_simulated_order("live", True, False)
    assert not allows_simulated_order("unknown", True, False)
    assert not allows_simulated_order("paper", False, False)
    assert not allows_simulated_order("paper", True, True)
    assert allows_simulated_order("paper", True, False)
    assert not fill_ready_for_ledger("unknown", [])
    assert not fill_ready_for_ledger("unknown", ["SIM-FILL-01"])
    assert fill_ready_for_ledger("confirmed_fill", ["SIM-FILL-01"])

    price = Decimal("10")
    starting_cash = Decimal("1000")
    nominal_internal_value = 2 * price
    value_cash = Decimal("400") - nominal_internal_value
    short_cash = Decimal("600") + nominal_internal_value
    assert value_cash + short_cash == starting_cash
    assert 6 * price + value_cash == 440
    assert 1 * price + short_cash == 630
    short_cash += price - Decimal("1")
    assert value_cash + short_cash == 1009
    assert 6 * price + value_cash + short_cash == 1069

    print(json.dumps({
        "status": "SYNTHETIC_REVIEW_CHECK_ONLY",
        "old_run_version": old_run_version_id,
        "new_run_version": "CONFIG-02",
        "equal_time_configuration_conflict_rejected": conflict_rejected,
        "live_unknown_and_readonly_order_profiles_rejected": True,
        "unknown_fill_does_not_enter_ledger": True,
        "internal_cross_cash_and_nav_balanced": True,
        "external_sell_confirmed_nav": "1069.00",
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
