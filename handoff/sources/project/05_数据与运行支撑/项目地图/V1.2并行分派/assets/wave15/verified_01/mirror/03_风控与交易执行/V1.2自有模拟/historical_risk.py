"""Risk checks for the 03 historical simulation ledger."""
from dataclasses import dataclass, field
from decimal import Decimal


FIELDS = ("max_order_qty", "max_position_pct", "max_gross_exposure_pct", "max_drawdown_pct")
ZERO = Decimal(0)
HUNDRED = Decimal(100)


@dataclass
class Rejected(ValueError):
    code: str
    evidence: dict = field(default_factory=dict)

    def __str__(self):
        return self.code


def require(ok, code, **evidence):
    if not ok:
        raise Rejected(code, evidence)


def audit(events, limits, position_limit):
    maximum = {name: ZERO for name in FIELDS}
    max_positions = 0
    peak = ZERO
    for event in events:
        seq = event["event_upper_seq"]
        market = {name: Decimal(event["positions"][name]) * Decimal(event["marks"][name])
                  for name in event["positions"]}
        for fill in event.get("fills", []):
            count = Decimal(fill["quantity"])
            field = "max_order_qty"
            require(count <= limits[field], "ORDER_QUANTITY_LIMIT_EXCEEDED", seq=seq, side=fill["side"],
                    security_id=fill["security_id"], observed=str(count), limit=str(limits[field]))
            maximum[field] = max(maximum[field], count)
        max_positions = max(max_positions, len(market))
        require(len(market) <= position_limit, "OBSERVED_POSITION_LIMIT_EXCEEDED", seq=seq,
                observed=len(market), limit=position_limit)
        nav = Decimal(event["nav_exact"])
        require(nav > 0, "RISK_NAV_UNAVAILABLE", seq=seq)
        peak = max(peak, nav)
        exposures = {
            "max_position_pct": (max(market.values(), default=ZERO) * HUNDRED, nav, "POSITION_CONCENTRATION_EXCEEDED"),
            "max_gross_exposure_pct": (sum(market.values(), ZERO) * HUNDRED, nav, "GROSS_EXPOSURE_EXCEEDED"),
            "max_drawdown_pct": ((peak - nav) * HUNDRED, peak, "DRAWDOWN_LIMIT_EXCEEDED"),
        }
        for key, (numerator, denominator, code) in exposures.items():
            observed = numerator / denominator
            maximum[key] = max(maximum[key], observed)
            require(numerator <= limits[key] * denominator, code, seq=seq, kind=event["kind"],
                    observed_pct=str(observed), limit_pct=str(limits[key]))
    return {"observations": len(events), "max_positions": max_positions,
            "observed_maximum": {key: str(value) for key, value in maximum.items()}}
