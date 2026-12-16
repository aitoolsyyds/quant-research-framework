"""Bind an explicit cash-flow scenario to an accepted, point-in-time SEC job."""

from datetime import datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP

from .edgar_source import CASH_FLOW_CONCEPTS
from .tracking_source import read_source


def cashflow_issue(source):
    """Return the same source finding to the page, queue and worker."""
    incomplete = "CASHFLOW_SEC_INPUTS_INCOMPLETE_OR_LATE"
    invalid = "CASHFLOW_SEC_SOURCE_BINDING_INVALID"
    try:
        annual = source.get("annual_cash_flow")
        if (not annual or annual["status"] != "complete" or annual["known_at_cutoff"] is not True
                or source["received_after_cutoff"] is not False or source["scope"] != "research_only"
                or source["execution_eligible"] is not False):
            return incomplete
        filing, facts = annual["filing"], annual["facts"]
        cutoff = datetime.fromisoformat(source["as_of"])
        received = datetime.fromisoformat(source["local_received_at"])
        accepted = datetime.fromisoformat(filing["sec_accepted_at"])
        submissions, companyfacts = (datetime.fromisoformat(source["sources"][name]["local_received_at"])
                                     for name in ("submissions", "companyfacts"))
        if any(at.utcoffset() is None for at in (cutoff, received, accepted, submissions, companyfacts)):
            return invalid
        if max(submissions, companyfacts) != received or accepted > min(submissions, companyfacts):
            return invalid
        if received > cutoff:
            return incomplete
        if (filing["form"] not in {"10-K", "10-K/A"} or not filing["accession"]
                or tuple(row["concept"] for row in facts) != CASH_FLOW_CONCEPTS
                or any(row["accession"] != filing["accession"] or row["unit"] != "USD"
                       or row["period_end"] != filing["period_end"] for row in facts)
                or facts[0]["period_start"] != facts[1]["period_start"]):
            return invalid
        operating, spending = (Decimal(str(row["value"])) for row in facts)
        base = Decimal(str(annual["operating_cash_less_ppe_usd"]))
        if (not all(n.is_finite() for n in (operating, spending, base))
                or spending < 0 or operating - spending != base):
            return invalid
    except (KeyError, ValueError, TypeError, AttributeError, ArithmeticError):
        return invalid
    return None


def scenario_inputs(jobs_root, params):
    identifier = params["source_job_id"]
    try:
        _, artifact_sha, artifact = read_source(jobs_root, identifier, operations={"edgartools.filings"})
    except ValueError as error:
        raise ValueError("CASHFLOW_SEC_SOURCE_NOT_ACCEPTED") from error
    source = artifact["result"]
    issue = cashflow_issue(source)
    if issue:
        raise ValueError(issue)
    annual = source["annual_cash_flow"]
    filing = annual["filing"]
    cutoff = datetime.fromisoformat(source["as_of"])
    base = Decimal(annual["operating_cash_less_ppe_usd"])
    growth = Decimal(params["growth_pct"]) / 100
    projection = [{"year": year, "date": (cutoff.date() + timedelta(days=365 * year)).isoformat(),
                   "projected_cash_usd": str((base * (1 + growth) ** year).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))}
                  for year in range(1, 6)]
    return {"source_job_id": identifier, "source_artifact_sha256": artifact_sha,
            "source_receipt_sha256": artifact["receipt_sha256"], "symbol": source["symbol"],
            "filing": filing, "filing_available_at": source["local_received_at"],
            "base_cash_flow_usd": str(base), "valuation_date": cutoff.date().isoformat(),
            "growth_pct": params["growth_pct"], "discount_pct": params["discount_pct"], "projection": projection}
