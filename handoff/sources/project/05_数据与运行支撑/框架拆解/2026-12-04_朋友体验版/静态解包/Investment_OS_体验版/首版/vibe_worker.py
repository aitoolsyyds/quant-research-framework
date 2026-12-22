"""Call Vibe-Trading's independent US market engine and paper account service."""
import argparse
import json
import logging
import math
from datetime import timedelta
from pathlib import Path

import pandas as pd
from backtest.engines.global_equity import GlobalEquityEngine
from backtest.frozen import FrozenBenchmarkInput
from src.tools.paper_trade.accounts import PaperAccounts
from src.tools.paper_trade.tool import run_paper_trade_step

from common import canonical, digest, instant, read, save
from quant import BENCHMARK, HORIZON, SYMBOLS, asof_times, eligible_cards, frames, read_scores, xcals

ARMS = ("research", "quant", "combined")
RATES = (0, 5, 15)
CODES = {s: f"{s}.US" for s in (*SYMBOLS, BENCHMARK)}


class OfflineBars:
    name = "sealed_local_ohlcv"

    def __init__(self, data):
        self.data = {CODES[s]: frame for s, frame in data.items()}
        self.benchmark_input = FrozenBenchmarkInput(CODES[BENCHMARK], self.data[CODES[BENCHMARK]][["open", "close"]])

    def fetch(self, codes, start_date, end_date, **_):
        return {code: self.data[code].loc[start_date:end_date].copy() for code in codes if code in self.data}


class ScoreStrategy:
    def __init__(self, path, models, cards, arm, decisions, handoff=None, positive_only=False):
        self.path = path
        self.models = models
        self.cards = cards
        self.arm = arm
        self.decisions = decisions
        self.handoff = handoff
        self.positive_only = positive_only
        self.audit = []

    def generate(self, data_map):
        state = {code: pd.Series(0.0, index=frame.index) for code, frame in data_map.items()}
        cal = xcals.get_calendar("XNYS")
        models = {item["model_version"]: item for item in self.models["models"]}
        for date in self.decisions:
            cutoff, decision = asof_times(cal, date)
            scores = read_scores(self.path, decision.isoformat(), snapshot_id=self.models["snapshot_id"], models=models)
            considered = eligible_cards(self.cards, cutoff, decision)
            if self.handoff is not None and self.handoff.get(decision.isoformat()) != {
                symbol: card["id"] for symbol, card in considered.items()
            }:
                raise ValueError("research handoff does not match as-of evidence")
            candidates = SYMBOLS if self.arm == "quant" else sorted(considered)
            ranks = ({k: float(considered[k]["adjusted_change_pp"]) for k in considered}
                     if self.arm == "research" else {k: float(v["score"]) for k, v in scores.items()})
            reason = "no eligible, reviewed disclosure"
            if self.positive_only and self.arm != "research" and candidates:
                candidates = [symbol for symbol in candidates if ranks[symbol] > 0]
                reason = "no positive expected excess return among eligible candidates"
            selected = min(candidates, key=lambda symbol: (-ranks[symbol], symbol)) if candidates else None
            # Vibe applies its own one-bar shift. Map executions to the previous signal bar once.
            signal_day = cal.previous_session(date)
            if selected:
                state[CODES[selected]].loc[signal_day] = .50
            self.audit.append({
                "execution_at": decision.isoformat(), "signal_at": cutoff.isoformat(),
                "arm": self.arm, "selected": selected, "target_weight": .50 if selected else 0,
                "eligible": sorted(considered), "candidates": list(candidates),
                "hypotheses": {symbol: card["id"] for symbol, card in considered.items()},
                "scores": {symbol: {k: v for k, v in score.items() if k != "generated_at"} for symbol, score in scores.items()},
                "reason": None if selected else reason,
            })
        return state


def backtest(args):
    models = read(args.models)
    score_path = Path(args.models).with_name("scores.csv")
    bars = Path(args.bars)
    if digest(bars.read_bytes()) != models["snapshot_id"] or digest(score_path.read_bytes()) != models["score_sha256"]:
        raise ValueError("score or price snapshot failed SHA-256 check")
    cards = read(args.cards) if args.cards else []
    handoff = read(args.handoff) if args.handoff else None
    if handoff is not None and any(handoff[field] != models[field] for field in ("snapshot_id", "score_sha256")):
        raise ValueError("research handoff is tied to a different scoring snapshot")
    loader = OfflineBars(frames(bars))
    cal = xcals.get_calendar("XNYS")
    dates = cal.sessions_in_range(models["evaluation_start"], models["evaluation_end"])
    rebalance = dates[::HORIZON]
    event = models.get("evaluation_mode") == "disclosure_20_session"
    if event and len(dates) != HORIZON + 1:
        raise ValueError("evaluation window does not match the forecast horizon")
    root = Path(args.output)
    root.mkdir(parents=True, exist_ok=True)
    configs = {}
    for arm in ARMS:
        for rate in RATES:
            run_id = f"{args.run_id}-{arm}-{rate:02}bps"
            dest = root / run_id
            dest.mkdir(exist_ok=False)
            configuration = {
                "source": loader.name, "codes": [CODES[s] for s in SYMBOLS],
                "initial_cash": 100000, "leverage": 1.0, "interval": "1D",
                "start_date": cal.previous_session(dates[0]).date().isoformat(),
                "evaluation_start_date": models["evaluation_start"], "end_date": models["evaluation_end"],
                "benchmark": CODES[BENCHMARK], "frozen_data_manifest": models["snapshot_id"],
                "position_adjustment": "rebalance", "rebalance_mask": [d.date().isoformat() for d in rebalance],
                "slippage_us": rate / 10000,
            }
            save(dest / "config.json", configuration)
            signal = ScoreStrategy(score_path, models, cards, arm, rebalance[:-1], handoff and handoff["eligible"],
                                   positive_only=event)
            engine = GlobalEquityEngine(configuration, market="us")
            metrics = engine.run_backtest(configuration, loader, signal, dest, bars_per_year=252)
            keys = ("total_return", "benchmark_return", "excess_return", "max_drawdown",
                    "avg_turnover", "total_turnover", "rebalance_realized_turnover", "trade_count")
            metrics = {k: metrics[k] for k in keys if k in metrics and math.isfinite(metrics[k])}
            if "benchmark_return" not in metrics:
                raise RuntimeError("Vibe did not use the pinned benchmark")
            equity = pd.read_csv(dest / "artifacts" / "equity.csv", parse_dates=["timestamp"])
            if not pd.DatetimeIndex(equity["timestamp"]).equals(dates):
                raise RuntimeError("Vibe 的绩效区间与计划不符")
            if event:
                if engine.positions:
                    raise RuntimeError("事件窗口结束时还有未平仓仓位")
                benchmark = loader.data[CODES[BENCHMARK]]["open"]
                match = float(benchmark.loc[dates[-1]] / benchmark.loc[dates[0]] - 1)
                metrics["benchmark_open_to_open"] = round(match, 8)
                metrics["excess_open_to_open"] = round(float(equity["equity"].iloc[-1]) / configuration["initial_cash"] - 1 - match, 8)
            event_coverage = sum(bool(a["eligible"]) for a in signal.audit)
            save(dest / "decisions.json", signal.audit)
            configs[run_id] = {
                "arm": arm, "slippage_bps_per_side": rate, "stats": metrics,
                "decision_count": len(signal.audit), "event_coverage": event_coverage,
                "decision_sha256": digest(canonical(signal.audit).encode()),
                "artifacts": f"{run_id}/artifacts",
            }
    save(root / "validation.json", {
        "run_id": args.run_id, "data_class": models["data_class"], "conclusion": "证据不足",
        "reason": "single-disclosure study, no strategy promotion" if event else "two-security pilot, at most one reviewed event and three evaluation windows",
        "evaluation_window": {"first_session": models["evaluation_start"], "last_session": models["evaluation_end"],
                              "equity_sessions": len(dates), "allocation_windows": len(rebalance) - 1,
                              "benchmark_return_convention": "native open to final close",
                              "event_benchmark_convention": "open to open" if event else None},
        "engine": "Vibe-Trading GlobalEquityEngine", "runs": configs,
    })


def paper(args):
    request = read(args.input)
    state = request.get("clock")
    bars = frames(request["bars"])
    if digest(Path(request["bars"]).read_bytes()) != request["bars_hash"]:
        raise ValueError("paper bars changed")
    loader = OfflineBars(bars)
    def clock():
        return instant(state)
    def step(payload):
        # Saved Vibe accounts use the v1.1 API. Attach the single caller id to
        # the result before Vibe atomically writes its receipt and account.
        raw = run_paper_trade_step(payload, loader=loader, ch_client=None,
                                   calendar_client=None, limits_client=None, _orders_at_end=True)
        result = json.loads(raw)
        if request.get("order_id"):
            order, = payload["orders"]
            for fill in result.get("fills", []):
                if fill["symbol"] != order["symbol"] or fill["side"] != order["side"]:
                    raise ValueError("Vibe returned a fill outside the approved instruction")
                fill["order_id"] = request["order_id"]
            result["investment_os_order_id"] = request["order_id"]
        return json.dumps(result)
    ledger = PaperAccounts(Path(args.ledger), clock=clock, step=step)
    action = args.action
    if action == "create":
        value = ledger.create(label=request["label"], market="us", account_state={"cash": 100000, "positions": []},
                              fee_model={"commission_per_share": .01, "commission_min": 1})
    elif action == "settle":
        cal = xcals.get_calendar("XNYS")
        day = pd.Timestamp(request["date"])
        if not cal.is_session(day) or clock() < cal.session_close(day) + timedelta(minutes=30):
            raise ValueError("regular session close and data buffer required")
        if any(day not in bars[code].index for code in request["required_symbols"]):
            raise ValueError("waiting for official session bars")
        value = ledger.advance(request["account_id"], expected_revision=request["account_version"],
                               to_date=request["date"], orders=request["orders"])
    else:
        account = ledger.get(request["account_id"])
        value = {"account": account, "history": ledger.history(request["account_id"])}
    save(args.output, value)


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    test = sub.add_parser("backtest")
    for field in ("bars", "models", "output", "run-id"):
        test.add_argument("--" + field, required=True)
    test.add_argument("--cards")
    test.add_argument("--handoff")
    execution = sub.add_parser("paper")
    execution.add_argument("action", choices=("create", "settle", "status"))
    for field in ("input", "ledger", "output"):
        execution.add_argument("--" + field, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    (backtest if args.command == "backtest" else paper)(args)


if __name__ == "__main__":
    main()
