"""Resolve the retained original diagnostics to exact securities and opening dates."""
from collections import Counter
from decimal import Decimal

from replay_windows import HERE, events_for, read, scan_inputs, source, write


def missing_opens(name, months, targets, security, opens, grid):
    retained = []
    previous = set()
    for month in months:
        current = source.positions(targets[name, month])
        for role, when, relevant in zip(("entry_or_carry", "exit"), opens[month],
                                         (current | previous, current), strict=True):
            if security not in relevant:
                continue
            row = grid.get((security, when[:10]))
            if row is None or row["zero_volume"]:
                retained.append({"score_month": month, "boundary": when, "role": role,
                                 "observation": "MISSING_PINNED_ROW" if row is None else "PINNED_ZERO_VOLUME"})
        previous = current
    if not retained:
        raise ValueError("SOURCE_OPEN_DIAGNOSTIC_NOT_REPRODUCED")
    return retained


def sizing_grid(packet):
    try:
        events_for(packet)
    except ValueError as error:
        if str(error) != "OPEN_QUOTE_GRID_MISMATCH":
            raise
        provenance = {"actual_error": str(error)}
        trace = error.__traceback__
        while trace is not None:
            locals_ = trace.tb_frame.f_locals
            if trace.tb_frame.f_code.co_name == "events_for":
                provenance.update(at=locals_["open_at"], held=sorted(locals_["held"]), cash=str(locals_["cash"]))
            if trace.tb_frame.f_code.co_name == "prices_for":
                provenance["extra_prices"] = {name: locals_["raw"][name] for name in
                                              sorted(set(locals_["raw"]) - set(locals_["names"]))}
                provenance["missing_prices"] = sorted(set(locals_["names"]) - set(locals_["raw"]))
            trace = trace.tb_next
        first = packet["periods"][0]
        for security in provenance["extra_prices"]:
            if security in first["open_prices"]:
                price = Decimal(first["open_prices"][security])
                provenance["first_open_sizing"] = {"security_id": security, "at": first["open_at"],
                    "adjusted_open": str(price), "one_minimum_unit_cost": str(price * Decimal("0.000001")),
                    "upper_bound_on_initial_target_budget": "100.00", "minimum_unit": "0.000001"}
        return provenance
    raise ValueError("ORIGINAL_GRID_REJECTION_WAS_NOT_REPRODUCED")


def main():
    _, coverage, targets, labels, refs, opens, grid, quote_ref, _ = scan_inputs()
    matrix = read(HERE / "run/window_matrix.json")
    details, quote_observations = [], set()
    for row in matrix:
        if row["state"] != "INPUTS_OR_NATIVE_SIZING_BLOCKED":
            continue
        months = row["score_months"]
        for name, msg in row["frozen_refusal_reasons"].items():
            code, *parts = msg.split(":", 1)
            item = {"window_order": row["order"], "score_months": months, "factor": name, "inherited_reason": msg}
            if code == "OPEN_MISSING_OR_ZERO_VOLUME":
                security = parts[0]
                item["endpoints"] = missing_opens(name, months, targets, security, opens, grid)
                quote_observations.update((security, line["boundary"], line["observation"]) for line in item["endpoints"])
            elif code == "LABEL_STATUS":
                state, security = parts[0].split(":", 1)
                item["labels"] = [
                    {"score_month": month, "source": refs[month], "original_row": labels[month][security]}
                    for month in months if security in source.positions(targets[name, month])
                    and labels[month].get(security, {}).get("label_status") == state
                ]
                if not item["labels"]:
                    raise ValueError("SOURCE_LABEL_DIAGNOSTIC_NOT_REPRODUCED")
            elif code == "OPEN_QUOTE_GRID_MISMATCH":
                item["native_risk_and_grid"] = sizing_grid(
                    source.make_packet(name, months, targets, labels, refs, quote_ref, grid, coverage["scan_scope"], opens))
            else:
                raise ValueError(msg)
            details.append(item)

    unique = [dict(security_id=s, boundary=t, observation=v) for s, t, v in sorted(quote_observations)]
    result = {"status": "ORIGINAL_REFUSALS_REPRODUCED", "blocked_windows": len({x["window_order"] for x in details}),
              "factor_refusals": len(details), "unique_quote_endpoints_by_observation": dict(Counter(
                  item["observation"] for item in unique)), "unique_quote_endpoints": unique, "details": details}
    write(HERE / "blocked_details.json", result)
    print(result["blocked_windows"], result["factor_refusals"], result["unique_quote_endpoints_by_observation"])


if __name__ == "__main__":
    main()
