"""Generate a synthetic point-in-time equity screen and validate its handoff."""
from importlib.metadata import version
from pathlib import Path

import exchange_calendars as xc
import numpy as np
import pandas as pd

OUT = Path(__file__).resolve().parent / "results"
NEW_YORK = "America/New_York"
LOOKBACK = 20
REBALANCE = 5
TEST_START = pd.Timestamp("2024-01-02")
SEED = 20261125
SYMBOLS = [f"SYN{i:02d}" for i in range(1, 21)]


def make_prices(schedule):
    """Use persistent synthetic shocks so the example can illustrate ranking."""
    rng = np.random.default_rng(SEED)
    shape = (len(schedule), len(SYMBOLS))
    shocks = rng.normal(0, 0.006, shape)
    state = np.zeros(shape)
    for day in range(1, len(schedule)):
        state[day] = 0.94 * state[day - 1] + shocks[day]

    close_to_close = 0.35 * state + rng.normal(0, 0.012, shape)
    closes = 100 * np.exp(np.cumsum(close_to_close, axis=0))
    opens = np.vstack((np.full((1, len(SYMBOLS)), 100), closes[:-1]))
    opens *= np.exp(rng.normal(0, 0.004, shape))
    prices = pd.DataFrame(
        {"open": opens.ravel(), "close": closes.ravel()},
        index=pd.MultiIndex.from_product([schedule.index, SYMBOLS], names=["session", "symbol"]),
    )
    prices["close_available_at"] = prices.index.get_level_values("session").map(
        schedule["close"] + pd.Timedelta(minutes=5)
    )

    # Deliberate defects: missing close, late close, and missing entry open.
    prices.loc[(schedule.index[40], "SYN02"), "close"] = np.nan
    prices.loc[(schedule.index[45], "SYN03"), "close_available_at"] += pd.Timedelta(minutes=25)
    prices.loc[(schedule.index[51], "SYN04"), "open"] = np.nan
    return prices


def score_session(prices, anchor, session, signal_at):
    columns = ["close", "close_available_at"]
    start = prices.xs(anchor)[columns].reindex(SYMBOLS)
    end = prices.xs(session)[columns].reindex(SYMBOLS)
    rows = pd.DataFrame(index=pd.Index(SYMBOLS, name="symbol"))
    rows["anchor_close"] = start["close"]
    rows["current_close"] = end["close"]
    rows["anchor_available_at"] = start["close_available_at"]
    rows["current_available_at"] = end["close_available_at"]
    valid_prices = np.isfinite(start["close"]) & np.isfinite(end["close"])
    valid_prices &= start["close"].gt(0) & end["close"].gt(0)
    available = start["close_available_at"].le(signal_at) & end["close_available_at"].le(signal_at)
    rows["exclusion"] = np.select(
        [~valid_prices, ~available], ["missing_or_invalid_close", "unavailable_close"], default=""
    )
    rows["momentum_20"] = (end["close"] / start["close"] - 1).where(valid_prices & available)
    raw = rows["momentum_20"].dropna()
    rows["score"] = raw.rank(method="average", pct=True)
    # Break exact ties by ticker for group assignment. The score preserves ties.
    rows["group"] = pd.qcut(raw.rank(method="first"), 5, labels=False) + 1
    return rows


def make_signals(prices, schedule):
    blocks = []
    for position in range(LOOKBACK, len(schedule), REBALANCE):
        session = schedule.index[position]
        anchor = schedule.index[position - LOOKBACK]
        signal_at = schedule.at[session, "close"] + pd.Timedelta(minutes=15)
        block = score_session(prices, anchor, session, signal_at)
        block["anchor_session"] = anchor
        block["session"] = session
        block["signal_available_at"] = signal_at.tz_convert(NEW_YORK)
        blocks.append(block.reset_index())
    return pd.concat(blocks, ignore_index=True)


def attach_labels(rows, prices, schedule):
    opens = prices["open"].unstack()
    rows = rows.copy()
    for offset, column in ((1, "entry_at"), (2, "exit_1_at"), (6, "exit_5_at")):
        rows[column] = rows["session"].map(schedule["open"].shift(-offset))
    for horizon in (1, 5):
        returns = opens.shift(-(1 + horizon)) / opens.shift(-1) - 1
        lookup = pd.MultiIndex.from_frame(rows[["session", "symbol"]])
        rows[f"return_{horizon}"] = returns.stack().reindex(lookup).to_numpy()

    test_boundary = TEST_START.tz_localize(NEW_YORK)
    rows["split"] = np.select(
        [rows["session"].ge(TEST_START), rows["exit_5_at"].ge(test_boundary)],
        ["test", "purged"], default="development",
    )
    return rows


def measure(rows):
    rng = np.random.default_rng(SEED + 1)
    records = []
    previous_top = None
    for session, group in rows.groupby("session", sort=True):
        group = group.dropna(subset=["score"]).copy()
        group["shuffled_score"] = rng.permutation(group["score"].to_numpy())
        top = set(group.loc[group["group"].eq(5), "symbol"])
        turnover = np.nan if previous_top is None else len(top - previous_top) / len(top)
        previous_top = top

        record = {"session": session, "split": group["split"].iat[0], "scored": len(group),
                  "top_membership_turnover": turnover}
        for horizon in (1, 5):
            label = f"return_{horizon}"
            pairs = group.dropna(subset=[label])
            record[f"pairs_{horizon}"] = len(pairs)
            for score, name in (("score", "rank_ic"), ("shuffled_score", "shuffled_rank_ic")):
                record[f"{name}_{horizon}"] = (
                    pairs[score].corr(pairs[label], method="spearman") if len(pairs) >= 2 else np.nan
                )
        labeled = group.dropna(subset=["return_5"])
        group_returns = labeled.groupby("group")["return_5"].mean()
        for quintile in range(1, 6):
            record[f"q{quintile}"] = group_returns.get(quintile, np.nan)
        record["q5_minus_q1"] = record["q5"] - record["q1"]
        record["equal_weight_5"] = labeled["return_5"].mean()
        records.append(record)
    return pd.DataFrame(records)


def check_results(prices, schedule, rows, metrics):
    from alphalens.performance import factor_information_coefficient, quantile_turnover

    scored = rows.dropna(subset=["score"])
    assert not scored.duplicated(["signal_available_at", "symbol"]).any()
    assert scored["score"].between(0, 1, inclusive="right").all()
    assert scored["current_available_at"].le(scored["signal_available_at"]).all()
    assert scored["anchor_available_at"].le(scored["signal_available_at"]).all()
    known_entry = scored.dropna(subset=["entry_at"])
    assert known_entry["signal_available_at"].lt(known_entry["entry_at"]).all()
    for horizon in (1, 5):
        labeled = scored.dropna(subset=[f"return_{horizon}"])
        assert labeled["entry_at"].lt(labeled[f"exit_{horizon}_at"]).all()
    assert rows.loc[rows["split"].eq("development"), "exit_5_at"].lt(
        TEST_START.tz_localize(NEW_YORK)
    ).all()
    assert rows["split"].eq("purged").any()
    assert rows.loc[rows["split"].eq("purged"), "session"].lt(TEST_START).all()

    # Rebuild the signal history using only data available at the late-close example.
    cutoff = scored.loc[scored["session"].eq(schedule.index[45]), "signal_available_at"].min()
    snapshot_schedule = schedule.loc[schedule["close"].le(cutoff)]
    price_snapshot = prices.loc[:snapshot_schedule.index[-1]].copy()
    too_late = price_snapshot["close_available_at"].gt(cutoff)
    price_snapshot.loc[too_late, "close"] = np.nan
    prefix = make_signals(price_snapshot, snapshot_schedule)
    fields = ["signal_available_at", "symbol", "score"]
    pd.testing.assert_frame_equal(
        prefix.dropna(subset=["score"])[fields].reset_index(drop=True),
        scored.loc[scored["signal_available_at"].le(cutoff), fields].reset_index(drop=True),
    )

    expected = {"SYN02": (40, "missing_or_invalid_close"), "SYN03": (45, "unavailable_close")}
    row_lookup = rows.set_index(["session", "symbol"])
    for symbol, (position, reason) in expected.items():
        row = row_lookup.loc[(schedule.index[position], symbol)]
        assert row["exclusion"] == reason and pd.isna(row["score"])
    missing_future = row_lookup.loc[(schedule.index[50], "SYN04")]
    assert pd.notna(missing_future["score"]) and pd.isna(missing_future["return_5"])
    last_signal = scored["signal_available_at"].max()
    assert scored.loc[scored["signal_available_at"].eq(last_signal), "return_5"].isna().all()

    first_test = row_lookup.loc[(TEST_START, "SYN06")]
    entry = schedule.index.get_loc(TEST_START) + 1
    entry_open = prices.at[(schedule.index[entry], "SYN06"), "open"]
    for horizon in (1, 5):
        exit_open = prices.at[(schedule.index[entry + horizon], "SYN06"), "open"]
        np.testing.assert_allclose(first_test[f"return_{horizon}"], exit_open / entry_open - 1)

    base = scored.rename(columns={"session": "date", "symbol": "asset", "score": "factor",
                                  "group": "factor_quantile"}).set_index(["date", "asset"])
    metrics = metrics.set_index("session")
    for horizon in (1, 5):
        label = f"return_{horizon}"
        duration = f"{horizon}D"  # Alphalens column syntax; this case uses exchange sessions.
        alphalens_data = base.dropna(subset=[label])[["factor", label]].rename(columns={label: duration})
        alphalens_ic = factor_information_coefficient(alphalens_data)[duration]
        np.testing.assert_allclose(alphalens_ic, metrics.loc[alphalens_ic.index, f"rank_ic_{horizon}"],
                                   rtol=0, atol=1e-12)

    np.testing.assert_allclose(
        quantile_turnover(base["factor_quantile"].astype(int), 5).reindex(metrics.index),
        metrics["top_membership_turnover"], rtol=0, atol=1e-12,
    )

    friday, monday = pd.Timestamp("2023-03-10"), pd.Timestamp("2023-03-13")
    assert schedule.at[friday, "close"].hour == 21 and schedule.at[monday, "close"].hour == 20
    assert schedule.at[pd.Timestamp("2023-11-24"), "close"].tz_convert(NEW_YORK).hour == 13
    assert pd.Timestamp("2023-11-23") not in schedule.index
    print("PASS: timestamps, holidays, early close, DST, unique keys, score range, split,")
    print("      future-data truncation, missing/late inputs, unlabeled signal retention,")
    print("      and Alphalens agreement on Rank IC (1/5 sessions) and Q5 turnover.")


def main():
    calendar = xc.get_calendar("XNYS")
    schedule = calendar.schedule.loc["2023-01-03":"2024-12-31"]
    assert schedule.index.is_unique and schedule.index.is_monotonic_increasing
    assert schedule["open"].lt(schedule["close"]).all()
    prices = make_prices(schedule)
    assert prices.index.is_unique and prices.index.is_monotonic_increasing
    assert prices[["open", "close"]].stack().gt(0).all()
    rows = attach_labels(make_signals(prices, schedule), prices, schedule)
    metrics = measure(rows)
    check_results(prices, schedule, rows, metrics)

    fields = ["signal_available_at", "symbol", "score"]
    signals = rows.dropna(subset=["score"])[fields].copy()
    signals["signal_available_at"] = signals["signal_available_at"].map(pd.Timestamp.isoformat)
    OUT.mkdir(exist_ok=True)
    prices.to_csv(OUT / "synthetic_prices.csv", float_format="%.12g")
    signals.to_csv(OUT / "signals.csv", index=False, float_format="%.12g")
    rows.to_csv(OUT / "research_rows.csv", index=False, float_format="%.12g")
    metrics.to_csv(OUT / "metrics_by_date.csv", index=False, float_format="%.12g")

    print(f"seed={SEED}  calendar=XNYS  synthetic_bars={len(prices):,}  signals={len(signals):,}")
    print("packages: " + ", ".join(
        f"{name}=={version(name)}" for name in ("numpy", "pandas", "exchange-calendars", "alphalens-reloaded")
    ))
    for name in ("development", "purged", "test"):
        subset = metrics.loc[metrics["split"].eq(name)]
        labeled = subset.loc[subset["pairs_5"].gt(0)]
        print(f"{name}: dates={len(subset)}, labeled_5={len(labeled)}, "
              f"range={subset['session'].min().date()}..{subset['session'].max().date()}")
        if name == "purged":
            continue
        print(f"  1/5-session Rank IC={labeled['rank_ic_1'].mean():.4f}/{labeled['rank_ic_5'].mean():.4f}"
              f"  shuffled_5={labeled['shuffled_rank_ic_5'].mean():.4f}"
              f"  positive_5={labeled['rank_ic_5'].gt(0).mean():.2%}")
        ic = labeled["rank_ic_5"].dropna()
        print(f"  Rank IC std={ic.std():.4f}  unannualized ICIR={ic.mean() / ic.std():.4f}")
        quantiles = ", ".join(f"{labeled[f'q{q}'].mean():.3%}" for q in range(1, 6))
        print(f"  Q1..Q5={quantiles}  Q5-Q1={labeled['q5_minus_q1'].mean():.3%}"
              f"  equal_weight={labeled['equal_weight_5'].mean():.3%}"
              f"  Q5 membership turnover={subset['top_membership_turnover'].mean():.2%}")

    first_test = rows.loc[rows["split"].eq("test")].iloc[0]
    print("First test signal:", first_test["signal_available_at"],
          "entry:", first_test["entry_at"].tz_convert(NEW_YORK),
          "exit_5:", first_test["exit_5_at"].tz_convert(NEW_YORK))
    print(rows.loc[rows["signal_available_at"].eq(first_test["signal_available_at"]), fields]
          .nlargest(3, "score").to_string(index=False))
    print("Results written to results/")


if __name__ == "__main__":
    main()
