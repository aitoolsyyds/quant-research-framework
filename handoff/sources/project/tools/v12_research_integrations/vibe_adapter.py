"""Research-only Vibe-Trading adapters. No data clients, accounts or orders."""

from csv import DictReader
from dataclasses import asdict
from datetime import date, datetime
from decimal import Decimal, ROUND_HALF_UP
from hashlib import file_digest, sha256
from io import TextIOWrapper
import json
from math import isclose
from pathlib import Path
from zipfile import ZipFile
from zoneinfo import ZoneInfo


MAP = Path("05_数据与运行支撑/项目地图")
REPLAY = MAP / "V1.2中控联调/historical_mvp_run_005"
OPTION_REGISTRY = Path("05_数据与运行支撑/Investment_OS_2.0/domains/historical_performance/asset_research_spx_oct.json")
OPTION_EVIDENCE = MAP / "V1.2并行分派/assets/wave8/fixture/evidence.json"
MARKET_ZONE = ZoneInfo("America/New_York")


def _fixed(params):
    if params:
        raise ValueError("This Vibe action uses the fixed local research input")


def _read(project, path, expected=None):
    raw = (project / path).read_bytes()
    digest = sha256(raw).hexdigest()
    if expected is not None and expected != digest:
        raise ValueError("Vibe input fingerprint changed")
    return json.loads(raw), {"path": str(path), "sha256": digest}


def _money(amount):
    return Decimal(amount).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _load_book(project):
    book, book_ref = _read(project, REPLAY / "03_book.json")
    report, report_ref = _read(project, REPLAY / "04_report.json")
    receipt, receipt_ref = _read(project, REPLAY / "RESULT.json")
    events = book["events"]
    canonical_book_hash = sha256(json.dumps(book, sort_keys=True, ensure_ascii=False,
                                             separators=(",", ":")).encode()).hexdigest()
    if (events[-1]["ledger_id"] != receipt["ledger_id"] or receipt["ledger_id"] != report["source_ledger_id"]
            or canonical_book_hash != report["source_ledger_sha256"]
            or report["report_id"] != receipt["report_id"] or book["config"]["scope"] != "historical_research_only"
            or book["config"]["currency"] != "USD" or events[0]["kind"] != "initial_cash"
            or events[0]["positions"] or events[-1]["positions"]
            or any(Decimal(amount) for event in events for amount in event.get("cash_distributions", {}).values())):
        raise ValueError("Vibe adapter expected the original USD flat-end MARA account with zero distributions")
    return book, report, [book_ref, report_ref, receipt_ref]


def valuation(project: Path, params: dict) -> dict:
    """Calculate DCF, sensitivities and a three-statement forecast on hand-checkable examples."""
    _fixed(params)
    from src.quantlib.valuation.comps import FlowMetricPeriods, PeerCompany, TargetCompany, run_comps
    from src.quantlib.valuation.contracts import Assumption
    from src.quantlib.valuation.dcf import run_dcf, sensitivity_grid
    from src.quantlib.valuation.threestatement import project_three_statement

    dcf = {"risk_free_rate": 0.04, "beta": 1.2, "equity_risk_premium": 0.05, "size_premium": 0.01,
           "pretax_cost_of_debt": 0.06, "tax_rate": 0.25, "ebit": [100., 105., 110.],
           "depreciation_amortization": [20., 21., 22.], "capex": [30., 28., 26.], "delta_nwc": [5., 4., 3.],
           "total_debt": 200., "cash_and_equivalents": 50., "minority_interest": 10., "preferred_equity": 15.,
           "associate_investments": 5., "diluted_shares": 100., "target_equity_weight": 0.7, "target_debt_weight": 0.3}
    assumptions = {"terminal_growth": 0.03, "exit_multiple": 8.0}
    result = run_dcf({**dcf, **{key: Assumption(name=key, value=value, basis="Fixed instructional scenario")
                                for key, value in assumptions.items()}}, capital_structure_basis="target",
                     discounting_convention="mid_year", terminal_value_method="perpetuity_growth")
    wacc = 0.7 * (0.04 + 1.2 * 0.05 + 0.01) + 0.3 * 0.06 * (1 - 0.25)
    cashflows = [ebit * 0.75 + da - capex - nwc for ebit, da, capex, nwc in
                 zip(dcf["ebit"], dcf["depreciation_amortization"], dcf["capex"], dcf["delta_nwc"], strict=True)]
    equity = (sum(value / (1 + wacc) ** (index + 0.5) for index, value in enumerate(cashflows))
              + cashflows[-1] * 1.03 / (wacc - 0.03) / (1 + wacc) ** 2.5
              - 200 + 50 - 10 - 15 + 5)
    bridge = {key: dcf[key] for key in ("total_debt", "cash_and_equivalents", "minority_interest",
                                        "preferred_equity", "associate_investments", "diluted_shares")}
    grid = sensitivity_grid(result.fcff_bridge, wacc_values=[0.08, wacc, 0.10], growth_values=[0.02, 0.03, 0.04],
                            discounting_convention="mid_year", **bridge)
    if not all(isclose(value, equity / 100, rel_tol=1e-12) for value in (result.value_per_share, grid.iloc[1, 1])):
        raise ValueError("Vibe DCF or sensitivity midpoint disagreed with independent arithmetic")
    opening = {"revenue": 1_000_000, "cash": 200_000, "net_working_capital": 150_000, "ppe": 800_000,
               "revolver_balance": 300_000, "paid_in_capital": 500_000, "retained_earnings": 350_000}
    drivers = {"revenue_growth": [0.10], "gross_margin": [0.40], "opex_pct_revenue": [0.20],
               "capex_pct_revenue": [0.05], "nwc_pct_revenue": [0.15], "tax_rate": [0.25],
               "dividend_payout_ratio": [0.30], "depreciation_amortization": [60_000],
               "interest_rate": [0.06], "minimum_cash": [264_550]}
    period, = project_three_statement(opening, drivers).periods
    balance = period.balance_sheet
    if (not isclose(balance.total_assets, balance.total_liabilities + balance.total_equity, abs_tol=1e-7)
            or not isclose(balance.cash, 264_550, abs_tol=1e-7)):
        raise ValueError("Vibe linked statements failed independent balance and cash checks")

    ebitda = FlowMetricPeriods(12, 140.0, 75.0, 65.0)
    flows = {"ebitda": ebitda, "ebit": FlowMetricPeriods(12, 95.0, 52.0, 45.0),
             "revenue": FlowMetricPeriods(12, 850.0, 460.0, 400.0),
             "diluted_eps": FlowMetricPeriods(12, 4.5, 2.4, 2.0)}
    target = TargetCompany(name="Instructional target", total_debt=150.0, cash_and_equivalents=60.0,
                           diluted_shares_outstanding=100.0, book_value_of_equity=420.0, eps_basis="gaap", **flows)
    peers = [PeerCompany(name=f"Instructional peer {i}", market_cap=cap, total_debt=200.0,
                         cash_and_equivalents=100.0, price_per_share=cap / 100,
                         book_value_of_equity=500.0, eps_basis="gaap", **flows)
             for i, cap in enumerate((800.0, 1000.0, 1200.0), 1)]
    comps = run_comps(target, peers, calendarisation_policy="ltm")
    multiple = comps.distributions["ev_ebitda"].median
    implied = comps.implied_valuations["ev_ebitda"].implied_equity_value_by_quantile["median"]
    if not isclose(multiple, 1100 / 150, rel_tol=1e-12) or not isclose(implied, 1010, abs_tol=1e-8):
        raise ValueError("Vibe comparable-company median disagrees with independent arithmetic")
    return {"scope": "illustrative_model_fixture",
            "upstream_calls": ["run_dcf", "sensitivity_grid", "project_three_statement", "run_comps"],
            "input_refs": [{"source_id": "VIBE_DCF_THREE_STATEMENT_HAND_CHECK_FIXTURE", "kind": "illustrative_assumptions"}],
            "assumptions": {"dcf": {**dcf, **assumptions}, "three_statement_opening": opening, "three_statement_drivers": drivers},
            "value_per_share": result.value_per_share, "enterprise_value": result.enterprise_value,
            "wacc": result.wacc_build.wacc, "sensitivity": {"wacc": grid.index.to_list(),
                                  "growth": grid.columns.to_list(), "values_per_share": grid.to_numpy().tolist()},
            "three_statement": asdict(period), "comparable_company": {"basis": "ltm", "peer_count": len(peers),
                "median_ev_ebitda": multiple, "median_implied_equity": implied, "warnings": list(comps.warnings)},
            "independent_checks": ["DCF", "sensitivity midpoint", "cash and balance sheet", "EV/EBITDA median"],
            "limitations": ["Illustrative inputs, not an issuer valuation. A real valuation needs complete evidence and assumptions."]}


def cashflow(_project: Path, params: dict, work: Path) -> dict:
    from domains.research_integrations.cashflow_source import scenario_inputs
    from src.entities.cashflow import CashFlow, CashFlowSeries
    from src.quantlib.fundmath import npv

    inputs = scenario_inputs(work.parents[1], params)
    origin = CashFlow(date.fromisoformat(inputs["valuation_date"]), 0, "scenario_baseline", "USD")
    flows = tuple(CashFlow(date.fromisoformat(row["date"]), float(row["projected_cash_usd"]), "scenario_cash_flow", "USD")
                  for row in inputs["projection"])
    rate = float(Decimal(inputs["discount_pct"]) / 100)
    present_value = npv(CashFlowSeries((origin, *flows)), rate, days_per_year=365)
    return {**inputs, "scope": "research_cash_flow_scenario", "upstream_call": "fundmath.npv",
            "present_value_usd": str(_money(str(present_value))), "execution_eligible": False}


def reconcile(project: Path, params: dict) -> dict:
    """Send a read-only copy of MARA event checkpoints to Vibe’s arithmetic reconciler."""
    _fixed(params)
    from src.tools.paper_trade.reconcile import reconcile_document

    book, report, refs = _load_book(project)
    initial, *later = book["events"]
    fills, nav_by_date = [], {}
    rate = Decimal(book["config"]["fee_bps"]) / Decimal(10_000)
    for event in later:
        day = datetime.fromisoformat(event["as_of"].replace("Z", "+00:00")).astimezone(MARKET_ZONE).date().isoformat()
        for row in event.get("fills", []):
            price = Decimal(event["price_grid"][row["security_id"]])
            qty = Decimal(row["quantity"])
            if _money(qty * price) != _money(row["notional"]) or _money(qty * price * rate) != _money(row["fee"]):
                raise ValueError("Vibe adapter disagreed with project notional or fee")
            fills.append({"trade_date": day, "symbol": row["security_id"], "side": row["side"],
                          "qty": float(qty), "price": float(price), "fee": float(row["fee"])})
        cash = _money(event["cash"])
        nav = _money(event["nav_exact"])
        nav_by_date[day] = {"date": day, "nav": float(nav), "cash": float(cash), "position_value": float(nav - cash)}
    if not fills or [row["trade_date"] for row in fills] != sorted(row["trade_date"] for row in fills):
        raise ValueError("Vibe adapter expects chronologically ordered fills")
    # US rules give this slot proportional-notional arithmetic on both sides. It represents the project's fee, not SEC fees.
    fee = {"commission_per_share": 0, "commission_min": 0, "sec_fee_rate": float(rate)}
    end = {"cash": float(later[-1]["cash"]), "positions": []}
    result = reconcile_document({"cash": float(initial["cash"]), "positions": []}, {
        "tool": "paper_trade_step", "market": "us", "effective_fee_model": fee,
        "end_state": end, "fills": fills, "nav_series": list(nav_by_date.values()),
    })
    if not result["reconciled"] or _money(report["closing_nav"]) != _money(str(result["expected_end_state"]["cash"])):
        raise ValueError("Vibe independent reconciliation disagrees with the native 03/04 result")
    return {"scope": "historical_research_only", "upstream_calls": ["reconcile_document"], "input_refs": refs,
            "source_run_id": book["run_id"], "source_ledger_id": report["source_ledger_id"], "report_id": report["report_id"],
            "native_closing_nav": report["closing_nav"], "native_fees": report["fees"], "fee_bps": book["config"]["fee_bps"],
            "independent_reconciliation": result,
            "limitations": ["Existing split-adjusted fractional quantities are used for arithmetic only.",
                            "Last checkpoint per day; no intraday sequence or executable liquidity claim.",
                            "Uses the project fee rate in the proportional-notional slot of Vibe’s US wire model."]}


def experiment(project: Path, params: dict) -> dict:
    """Test a fixed historical fill path under several explicit fee assumptions."""
    _fixed(params)
    import pandas as pd
    from backtest.metrics import period_returns
    from src.quantlib.risk import max_drawdown_analysis

    book, report, refs = _load_book(project)
    official_bps = int(book["config"]["fee_bps"])
    starting = float(book["config"]["starting_cash"])
    runs = []
    for bps in sorted({0, official_bps, 25}):
        hypothetical_fees, native_fees = Decimal(0), Decimal(0)
        nav_values = []
        for event in book["events"]:
            for fill in event.get("fills", []):
                hypothetical_fees += _money(Decimal(fill["notional"]) * bps / Decimal(10_000))
                native_fees += Decimal(fill["fee"])
            nav_values.append(float(Decimal(event["nav_exact"]) + native_fees - hypothetical_fees))
        if bps == official_bps and (_money(str(nav_values[-1])) != _money(report["closing_nav"])
                                   or hypothetical_fees != _money(report["fees"])):
            raise ValueError("Vibe cost baseline does not match the original account")
        period = period_returns(pd.Series(nav_values), starting)
        cumulative = float((1 + period).prod() - 1)
        if not isclose(cumulative, nav_values[-1] / starting - 1, abs_tol=1e-12):
            raise ValueError("Vibe period returns do not chain to realized NAV")
        risk = max_drawdown_analysis(nav_values)
        runs.append({"fee_bps": bps, "fees_usd": str(hypothetical_fees), "closing_nav": str(_money(str(nav_values[-1]))),
                     "net_return_pct": cumulative * 100, "max_drawdown_pct": risk["max_drawdown"] * 100,
                     "peak_checkpoint_index": risk["peak_date"], "trough_checkpoint_index": risk["trough_date"]})
    return {"scope": "historical_research_only", "upstream_calls": ["period_returns", "max_drawdown_analysis"],
            "input_refs": refs, "source_run_id": book["run_id"], "source_ledger_id": report["source_ledger_id"],
            "report_id": report["report_id"], "fixed_path_scenarios": runs,
            "limitations": ["Same fills and quantities under every fee assumption; does not re-optimize or re-match orders.",
                            "A bounded fixed-path cost shadow and drawdown comparison, not a strategy adoption or out-of-sample result."]}


def options(project: Path, params: dict) -> dict:
    """Calculate an expiry payoff curve from the existing licensed SPX research example."""
    _fixed(params)
    import numpy as np
    from backtest.options_payoff import OptionLeg, expiry_payoff, scenario_grid
    from src.quantlib.options import bs_greeks

    registry, registry_ref = _read(project, OPTION_REGISTRY)
    source = registry["sources"]["spx-20231020-put"]
    book, book_ref = _read(project, Path(source["book"]["path"]), source["book"]["sha256"])
    evidence, evidence_ref = _read(project, OPTION_EVIDENCE, book["config"]["evidence_sha256"])
    contract = evidence["cases"]["spx_oct_put"]
    entry, = (item for item in book["events"] if item["kind"] == "open")
    expiry, = (item for item in book["events"] if item["kind"] == "expiry")
    if (entry["instrument_id"] != contract["instrument_id"] or expiry["instrument_id"] != contract["instrument_id"]
            or book["formal_admission"] or book["events"][-1]["ledger_id"] != source["source_ledger_id"]
            or contract["right"] != "put" or contract["style"] != "European"):
        raise ValueError("SPX research contract and closed ledger do not match")
    strike = float(contract["strike"])
    settlement = float(contract["cash_settlement_reference"]["value"])
    premium = float(contract["quote"]["ask"])
    multiplier = float(contract["premium_multiplier_usd"])
    quantity = int(entry["contracts_open"])
    quote_ref = evidence["source_bindings"]["quotes"]
    quote_path = project / quote_ref["path"]
    with quote_path.open("rb") as file:
        if file_digest(file, "sha256").hexdigest() != quote_ref["sha256"]:
            raise ValueError("Vibe SPX archived quote fingerprint changed")
    with ZipFile(quote_path) as quotes, quotes.open(evidence["sample_members"][1]) as member:
        quote, = [row for row in DictReader(TextIOWrapper(member, encoding="utf-8-sig"))
                  if row["root"] == "SPX" and row["expiration"] == contract["expiration"]
                  and row["option_type"] == "P" and Decimal(row["strike"]) == Decimal(contract["strike"])]
    if float(quote["ask_1545"]) != premium or quote["quote_date"] != entry["business_date"]:
        raise ValueError("Vibe SPX archived snapshot did not match the native research entry")
    spot = float(quote["active_underlying_price_1545"])
    iv = float(quote["implied_volatility_1545"])
    horizon = (date.fromisoformat(contract["expiration"]) - date.fromisoformat(quote["quote_date"])).days / 365
    rate = 0.05
    if not (spot > 0 and iv > 0 and horizon > 0):
        raise ValueError("Vibe SPX snapshot is missing model inputs")
    grid = sorted({settlement, strike * 0.90, strike * 0.95, strike, strike * 1.05})
    legs = [OptionLeg("put", strike, quantity, premium)]
    payoff = expiry_payoff(legs, np.array(grid), entry_spot=spot, time_to_expiry=horizon, rate=rate, iv=iv,
                           multiplier=multiplier, commission_rate=0.0)
    pnl = float(payoff.payoff[grid.index(settlement)])
    native = Decimal(expiry["settlement_receivable_cents"] + entry["available_cash_delta_cents"]) / 100
    if _money(str(pnl)) != native or _money(str(payoff.entry_cost)) != Decimal(-entry["available_cash_delta_cents"]) / 100:
        raise ValueError("Vibe option payoff disagrees with the original premium and terminal cash entitlement")
    iv_grid = [iv * 0.75, iv, iv * 1.25]
    matrix = scenario_grid(legs, np.array(grid), np.array(iv_grid), entry_spot=spot, time_to_expiry=horizon,
                           rate=rate, entry_iv=iv, multiplier=multiplier, commission_rate=0.0)
    greeks = bs_greeks(spot, strike, horizon, rate, iv, option_type="put")
    if not -1 <= greeks["delta"] <= 0 or greeks["gamma"] < 0 or greeks["vega"] < 0:
        raise ValueError("Vibe SPX Black-Scholes Greeks violated put sanity checks")
    return {"scope": "historical_research_only", "upstream_calls": ["expiry_payoff", "scenario_grid", "bs_greeks"],
            "input_refs": [registry_ref, book_ref, evidence_ref, quote_ref], "source_run_id": book["run_id"],
            "source_ledger_id": source["source_ledger_id"], "instrument_id": contract["instrument_id"],
            "strike": strike, "entry_premium": premium, "multiplier": multiplier, "contracts": quantity,
            "official_settlement": settlement, "settlement_payoff_usd": str(native), "breakevens": payoff.breakevens,
            "expiry_scenarios": [{"spot": spot, "payoff_usd": str(_money(str(value)))}
                                 for spot, value in zip(grid, payoff.payoff.tolist(), strict=True)],
            "model_assumptions": {"archived_entry_spot": spot, "archived_entry_iv": iv, "annual_rate_assumed": rate,
                                  "dividend_yield_assumed": 0, "year_fraction_act_365": horizon},
            "model_greeks_per_underlying_unit": greeks,
            "model_scenarios": {"spots": grid, "annualized_iv": iv_grid, "payoff_usd": matrix.tolist()},
            "limitations": ["Archived entry ask and official SET are local research evidence.",
                            "Pre-expiry scenarios and Greeks are model estimates under explicit assumptions; no live quote, assignment, or actual cash delivery assertion."]}
