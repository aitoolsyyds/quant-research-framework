"""Construct the December 2020 input roster without computing any factors."""
from datetime import date
from pathlib import Path
import json
import sys

WORKSPACE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKSPACE))
from quant_pilot import pilot_core as core, pilot_inputs as inputs, pilot_run

OUTPUT = WORKSPACE / "handoff" / "price8-initial-202012-pool.json"


def main():
    config = json.loads((WORKSPACE / "config.json").read_text())
    calendar, sessions, index, end, members = pilot_run.load_panel("2020-12", config)
    cutoff, _, _ = pilot_run.month_cutoff(end, calendar, sessions, index, True)
    warm = sessions[index[end] + 1 - config["liquidity_sessions"]:index[end] + 1]
    projection = inputs.projection()
    frame = inputs.read_projection_rows([projection[pid] for pid in members], warm[0], end)
    panel = inputs.market_panel(frame, inputs.delivery_index(sessions, calendar))
    liquid = {}
    for pid, (security, _, listed) in members.items():
        result = core.liquidity_rank(panel.get(pid, {}), [d for d in warm if d >= listed], cutoff)
        if result.state == core.FINITE:
            liquid[security] = result.raw
    chosen = sorted(liquid, key=lambda sid: (-liquid[sid], sid))[:config["pool_size"]]
    assert len(chosen) == len(set(chosen)) == config["pool_size"]
    receipt = {"pool_reference_month": "202012", "scope": config["market"],
               "cutoff": cutoff.isoformat(), "liquidity_sessions": len(warm),
               "first_session": warm[0].isoformat(), "last_session": end.isoformat(),
               "eligible": len(members), "finite_liquidity": len(liquid), "selected": len(chosen),
               "security_ids": chosen,
               "purpose": "prior-period roster for 2021-01 daily factors; no pre-2021 factor outputs"}
    temp = OUTPUT.with_suffix(".tmp")
    temp.write_text(json.dumps(receipt, indent=2) + "\n")
    temp.replace(OUTPUT)
    print({k: v for k,v in receipt.items() if k != "security_ids"})


if __name__ == "__main__":
    main()
