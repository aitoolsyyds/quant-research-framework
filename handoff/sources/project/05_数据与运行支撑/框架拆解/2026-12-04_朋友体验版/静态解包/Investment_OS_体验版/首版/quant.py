"""Historical score producer. Uses the Qlib version pinned by QuantMind."""
import csv
import logging
import math
from datetime import timedelta
from pathlib import Path

import exchange_calendars as xcals
import numpy as np
import pandas as pd

from common import canonical, digest, instant, now, read, repo, save

HORIZON = 20
BENCHMARK = "XLC"
SYMBOLS = ("GOOGL", "META")
FIELDS = ("security", "decision_at", "available_at", "training_cutoff", "horizon_sessions",
          "model_version", "snapshot_id", "expires_at", "score", "generated_at")
FEATURES = ("momentum_5", "momentum_20", "intraday", "volatility_10")
LOG = logging.getLogger(__name__)


def sessions(start, end):
    return xcals.get_calendar("XNYS").sessions_in_range(start, end)


def fixture(root):
    dates = sessions("2025-01-02", "2026-01-30")
    rng = np.random.default_rng(2901)
    rows = []
    for i, symbol in enumerate((*SYMBOLS, BENCHMARK)):
        n = len(dates)
        op = (95 + i * 30) * np.exp(np.cumsum(rng.normal(0.00065, .013 + i * .002, n)))
        cl = op * np.exp(rng.normal(0, .007, n))
        for day, o, c in zip(dates, op, cl):
            rows.append([symbol, day.date().isoformat(), o, max(o, c) * 1.005, min(o, c) * .995, c, 100000])
    path = Path(root) / "fixture-bars.csv"
    pd.DataFrame(rows, columns=["symbol", "date", "open", "high", "low", "close", "volume"]).to_csv(path, index=False)
    return path


def frames(bars):
    data = pd.read_csv(bars, parse_dates=["date"])
    if set(data.symbol) != {*SYMBOLS, BENCHMARK} or data.duplicated(["symbol", "date"]).any():
        raise ValueError("bar panel requires one row per symbol/session and all configured symbols")
    out = {s: group.drop(columns="symbol").set_index("date").sort_index() for s, group in data.groupby("symbol")}
    cal = sessions(data.date.min(), data.date.max())
    for s, frame in out.items():
        if not frame.index.equals(cal) or not np.isfinite(frame.to_numpy()).all():
            raise ValueError(f"{s}: incomplete or non-finite session input")
        if (frame[["open", "high", "low", "close"]] <= 0).any().any() or (
            frame.high < frame[["open", "close", "low"]].max(axis=1)
        ).any() or (frame.low > frame[["open", "close"]].min(axis=1)).any() or (frame.volume <= 0).any():
            raise ValueError(f"{s}: invalid OHLCV")
    return out


def asof_times(calendar, day):
    # Compute from the previous completed close so an overnight outage cannot
    # move the decision to the past. The historical snapshot time is separate.
    previous = calendar.previous_session(day)
    cutoff = calendar.session_close(previous) + pd.Timedelta(minutes=45)
    opened = calendar.session_open(day)
    return cutoff.to_pydatetime(), opened.to_pydatetime()


def eligible_cards(cards, cutoff, decision):
    latest = {}
    for card in cards:
        meta = card["snapshot"]
        key, available = meta["event_key"], instant(meta["available_at"])
        if available <= cutoff and (key not in latest or available > latest[key][0]):
            latest[key] = (available, card)
    return {c["snapshot"]["symbol"]: c for _, c in latest.values()
            if c["adjusted_eligible"] and c.get("approval") and instant(c["eligible_from"]) <= decision < instant(c["valid_until"])}


def research_handoff(path, scores, manifest, cards):
    cal = xcals.get_calendar("XNYS")
    by_decision = {}
    with scores.open(encoding="utf-8", newline="") as source:
        for row in csv.DictReader(source):
            point = row["decision_at"]
            if point not in by_decision:
                day = pd.Timestamp(instant(point).date())
                cutoff, decision = asof_times(cal, day)
                by_decision[point] = eligible_cards(cards, cutoff, decision)
    save(path, {"score_sha256": manifest["score_sha256"], "snapshot_id": manifest["snapshot_id"],
                "eligible": {point: {symbol: card["id"] for symbol, card in found.items()}
                             for point, found in by_decision.items()}})


def export_scores(bars, dest, *, label, replay_id, window=None):
    from qlib.contrib.model.linear import LinearModel
    from qlib.data.dataset import DatasetH
    from qlib.data.dataset.handler import DataHandlerLP
    from importlib.metadata import version

    dest = Path(dest)
    dest.mkdir(parents=True, exist_ok=True)
    quant = repo("quant")
    ai = (quant / "requirements" / "ai.txt").read_text(encoding="utf-8")
    if f"pyqlib=={version('pyqlib')}" not in ai:
        raise ValueError("Qlib distribution differs from QuantMind requirements/ai.txt")
    data = frames(bars)
    cal = xcals.get_calendar("XNYS")
    dates = data[BENCHMARK].index
    if len(dates) < 180:
        raise ValueError("need at least 180 common sessions")
    bench = data[BENCHMARK].open
    # Train on previous-close features and entry-open to exit-open excess return.
    panels = {}
    for symbol in SYMBOLS:
        f = data[symbol]
        rets = f.close.pct_change()
        panels[symbol] = pd.DataFrame({
            ("feature", "momentum_5"): f.close.pct_change(5).shift(),
            ("feature", "momentum_20"): f.close.pct_change(20).shift(),
            ("feature", "intraday"): (f.close / f.open - 1).shift(),
            ("feature", "volatility_10"): rets.rolling(10).std().shift(),
            ("label", "excess_20"): f.open.shift(-HORIZON) / f.open - bench.shift(-HORIZON) / bench,
        })
    panel = pd.concat(panels, names=["instrument", "datetime"]).swaplevel().sort_index()
    # Final 61 sessions are the untouched reported window. No model selection.
    if window is None:
        test_start, test_stop = len(dates) - 61, len(dates)
    else:
        start_day, exit_day = map(pd.Timestamp, window)
        if start_day not in dates or exit_day not in dates:
            raise ValueError("封存行情未覆盖事件入场日和退出日")
        test_start, test_stop = dates.get_loc(start_day), dates.get_loc(exit_day) + 1
        if test_stop - test_start != HORIZON + 1 or test_start - HORIZON - 21 < 126:
            raise ValueError("事件窗口需要 20 个交易日及入场前 126 个已成熟标签日期")
    start = dates[test_start]
    snapshot_id = digest(Path(bars).read_bytes())
    export_time = now().isoformat()
    scores = []
    models = []
    # At the fixed event exit the engine liquidates; it needs no new score or fit.
    score_stop = test_stop - 1 if window is not None else test_stop
    for begin in range(test_start, score_stop, HORIZON):
        oot = dates[begin:min(begin + HORIZON, score_stop)]
        train_last = begin - HORIZON - 1
        train_first = max(21, train_last - 125)
        mature = dates[train_first:train_last + 1]
        train_cutoff, _ = asof_times(cal, oot[0])
        label_last_available = cal.session_close(dates[train_last + HORIZON]) + pd.Timedelta(minutes=30)
        if label_last_available > train_cutoff:
            raise ValueError("latest training label is immature")
        train = panel.loc[(mature, slice(None)), :]
        test = panel.loc[(oot, slice(None)), :].copy()
        test[("label", "excess_20")] = np.nan
        dataset = DatasetH(handler=DataHandlerLP.from_df(pd.concat([train, test]).sort_index()),
                           segments={"train": (mature[0], mature[-1]), "test": (oot[0], oot[-1])})
        model = LinearModel(estimator="ridge", alpha=.01, fit_intercept=True)
        model.fit(dataset)
        model_record = {"qlib": version("pyqlib"), "features": FEATURES, "alpha": .01,
                        "coef": list(map(float, model.coef_)), "intercept": float(model.intercept_),
                        "train_start": str(mature[0].date()), "train_end": str(mature[-1].date()),
                        "training_cutoff": train_cutoff.isoformat(), "test_start": str(oot[0].date()),
                        "test_end": str(oot[-1].date()), "label_max_available_at": label_last_available.isoformat(),
                        "snapshot_id": snapshot_id}
        model_id = digest(canonical(model_record).encode())[:20]
        model_record["model_version"] = model_id
        models.append(model_record)
        for (day, symbol), score in model.predict(dataset).items():
            cutoff, opened = asof_times(cal, day)
            scores.append(dict(zip(FIELDS, (
                symbol, opened.isoformat(), cutoff.isoformat(), train_cutoff.isoformat(),
                HORIZON, model_id, snapshot_id, (opened + timedelta(minutes=1)).isoformat(),
                float(score), export_time,
            ))))
    path = dest / "scores.csv"
    with path.open("w", encoding="utf-8", newline="") as out:
        writer = csv.DictWriter(out, FIELDS)
        writer.writeheader()
        writer.writerows(scores)
    manifest = {
        "run_id": replay_id, "data_class": label, "snapshot_id": snapshot_id,
        "score_sha256": digest(path.read_bytes()), "file_generated_at": export_time,
        "forecast": "20 regular sessions, opening-price excess return versus XLC",
        "models": models, "evaluation_start": str(start.date()), "evaluation_end": str(dates[test_stop - 1].date()),
        "evaluation_mode": "disclosure_20_session" if window else "rolling_pilot",
        "membership": list(SYMBOLS), "benchmark": BENCHMARK, "engine": "qlib.contrib.model.linear.LinearModel",
    }
    save(dest / "models.json", manifest)
    return manifest


def read_scores(path, decision_at, *, snapshot_id, models):
    expected = instant(decision_at)
    rows = []
    with Path(path).open(encoding="utf-8", newline="") as src:
        reader = csv.DictReader(src)
        if tuple(reader.fieldnames or ()) != FIELDS:
            raise ValueError("评分表字段不匹配")
        for row in reader:
            if instant(row["decision_at"]) == expected:
                rows.append(row)
    seen = set()
    for row in rows:
        available, cutoff, expiration, generated = (
            instant(row[k]) for k in ("available_at", "training_cutoff", "expires_at", "generated_at")
        )
        security = row["security"]
        if security in seen:
            raise ValueError(f"duplicate score {security}")
        seen.add(security)
        if available > expected or cutoff > available:
            raise ValueError(f"future score or training cutoff {security}")
        if expiration <= expected:
            raise ValueError(f"expired score {security}")
        model = models.get(row["model_version"])
        if (security not in SYMBOLS or not math.isfinite(float(row["score"])) or
                row["snapshot_id"] != snapshot_id or int(row["horizon_sessions"]) != HORIZON or
                generated < available or not model or instant(model["training_cutoff"]) != cutoff or
                not model["test_start"] <= expected.date().isoformat() <= model["test_end"]):
            raise ValueError(f"invalid score provenance {security}")
    if seen != set(SYMBOLS):
        raise ValueError("incomplete score coverage on decision session")
    LOG.info("score_read file=%s session=%s rows=%d snapshot=%s", path.name, expected.isoformat(), len(rows), snapshot_id)
    return {row["security"]: row for row in rows}


def negative_cases(path, manifest, dest):
    with path.open(encoding="utf-8", newline="") as src:
        rows = list(csv.DictReader(src))[:len(SYMBOLS)]
    decision = rows[0]["decision_at"]
    models = {m["model_version"]: m for m in manifest["models"]}
    issues = {
        "future": [{**rows[0], "available_at": (instant(decision) + timedelta(minutes=1)).isoformat()}, *rows[1:]],
        "expired": [{**rows[0], "expires_at": decision}, *rows[1:]],
        "duplicate": [*rows, rows[0]],
    }
    results = {}
    for kind, invalid in issues.items():
        test = dest / f"score-{kind}.csv"
        with test.open("w", encoding="utf-8", newline="") as out:
            writer = csv.DictWriter(out, FIELDS)
            writer.writeheader()
            writer.writerows(invalid)
        try:
            read_scores(test, decision, snapshot_id=manifest["snapshot_id"], models=models)
        except ValueError as exc:
            if kind not in str(exc):
                raise
            results[kind] = str(exc)
        else:
            raise AssertionError(f"{kind} accepted")
    save(dest / "score-rejections.json", results)
    return results
