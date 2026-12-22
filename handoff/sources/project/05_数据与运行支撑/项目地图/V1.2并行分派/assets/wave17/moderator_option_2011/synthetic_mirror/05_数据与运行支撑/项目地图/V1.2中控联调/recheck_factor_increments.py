"""Recompute the frozen pair's 1-month research metrics and explain withheld spreads."""
from datetime import datetime, timezone
from hashlib import file_digest, sha256
from importlib.util import module_from_spec, spec_from_file_location
from io import BytesIO
import json
import math
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import spearmanr


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
FACTOR_ROOT = ROOT / "因子研究与量化选股"
OWNER = FACTOR_ROOT / "中控/新中控接手_2026-12-01"
REPORT = FACTOR_ROOT / "研究推进_2026-12-01/D_首批指标计算/statistical_report_v2/runs/first_pair_statistics_v2"
MANIFEST_SHA = "cf5435b5f16ca866cc65005fe90b51329fe0a81f1e0fd5b06977871d751edb97"
FACTORS = ("Mom12m", "AssetGrowth")
BLEND = "blend:Mom12m+AssetGrowth"
PERIODS = tuple(period.strftime("%Y%m") for period in pd.period_range("2018-01", "2025-12", freq="M"))


def content(reference):
    path = Path(reference["path"])
    data = path.read_bytes()
    assert len(data) == reference.get("bytes", len(data)) and sha256(data).hexdigest() == reference["sha256"], path
    return BytesIO(data)


def close(actual, expected):
    if actual is None or pd.isna(actual):
        assert pd.isna(expected), (actual, expected)
    else:
        assert math.isclose(actual, expected, rel_tol=0, abs_tol=1e-12), (actual, expected)


def dated_returns(labels, schedule_time, label_as_of):
    assert set(labels["return_unit"]) == {"decimal"} and not labels.security_id.duplicated().any()
    def to_time(column):
        return pd.to_datetime(labels[column], utc=True, format="mixed")
    assert to_time("signal_available_at").eq(schedule_time).all()
    assert schedule_time < to_time("expected_entry_at").min()
    assert (to_time("expected_entry_at") < to_time("expected_exit_at")).all()
    assert to_time("label_as_of").eq(label_as_of).all()
    valid = labels.label_status.eq("valid")
    assert to_time("entry_at")[valid].equals(to_time("expected_entry_at")[valid])
    assert to_time("exit_at")[valid].equals(to_time("expected_exit_at")[valid])
    assert to_time("exit_at")[valid].le(label_as_of).all()
    assert np.isfinite(labels.loc[valid, "forward_return"]).all()
    return labels.set_index("security_id").forward_return.where(valid.to_numpy())


def measure(score, labels, rules, template):
    score = score.dropna().rename("score")
    table = score.rename_axis("security_id").reset_index().sort_values(["score", "security_id"], kind="stable")
    n = len(table)
    table["group"] = np.arange(n) * 5 // n + 1
    table = table.join(labels.rename("outcome"), on="security_id")
    common = table.dropna(subset=["outcome"])
    allowed = n >= rules["min_scores"] and len(common) >= rules["min_pairs"] and len(common) / n >= rules["min_coverage"]
    groups = common.groupby("group").outcome.agg(["count", "mean"]).reindex(range(1, 6))
    ties = []
    for boundary in range(1, 5):
        left = table.loc[table.group.eq(boundary)].iloc[-1]
        right = table.loc[table.group.eq(boundary + 1)].iloc[0]
        if left.score == right.score:
            ties.append({"between_groups": [boundary, boundary + 1], "score": float(left.score),
                         "tied_members": int(table.score.eq(left.score).sum()), "touches_top_or_bottom": boundary in (1, 4)})
    ic, spread, ic_status, spread_status = None, None, "insufficient_coverage", "insufficient_coverage"
    if allowed:
        ic_status = "constant_input" if min(common.score.nunique(), common.outcome.nunique()) < 2 else "computed"
        if ic_status == "computed":
            ic = float(template.information_coefficient(
                pd.DataFrame([common.score.to_numpy()]), pd.DataFrame([common.outcome.to_numpy()])).iloc[0])
            close(ic, spearmanr(common.score, common.outcome).statistic)
        spread_status = "computed" if groups["count"].ge(rules["min_group_labels"]).all() else "undersized_group"
    if n and score.nunique() == 1:
        spread_status = "constant_input"
    elif ties:
        spread_status = "tie_split"
    if spread_status == "computed":
        spread = float(groups["mean"].loc[5] - groups["mean"].loc[1])
    return dict(n=n, n_paired=len(common), rank_ic=ic, ic_status=ic_status, gross_spread=spread,
                spread_status=spread_status, ties=ties)


def compare(actual, archived):
    assert actual["n"] == archived.n_scored and actual["n_paired"] == archived.n_paired
    assert actual["ic_status"] == archived.ic_status and actual["spread_status"] == archived.spread_status
    for field in ("rank_ic", "gross_spread"):
        close(actual[field], getattr(archived, field))


def run():
    manifest_path = REPORT / "source_manifest.json"
    with manifest_path.open("rb") as stream:
        assert file_digest(stream, "sha256").hexdigest() == MANIFEST_SHA
    manifest = json.loads(manifest_path.read_bytes())
    contract_path = OWNER / "首批正式执行合同_v1.json"
    contract = json.load(content(manifest["plan"]["contract"]))
    assert Path(manifest["plan"]["contract"]["path"]) == contract_path
    rules = contract["rules"]
    assert rules["group_count"] == 5 and rules["tie_policy"] == "block_spread"
    assert contract["time_blocks"]["validation"] == [PERIODS[0], "202112"]
    assert contract["time_blocks"]["final_historical_review"] == ["202201", PERIODS[-1]]
    score_table = pd.read_parquet(content(contract["inputs"]["scores"]), filters=[("period_id", "in", list(PERIODS))])
    outputs = manifest["outputs"]
    history = {item["path"]: item for item in manifest["C_consumed_outputs"]}
    archived = pd.read_parquet(content(outputs["per_period.parquet"])).set_index(
        ["period_id", "view", "factor_id", "horizon_id"])
    deltas = pd.read_csv(content(outputs["common_increments.csv"]), dtype={"period_id": str}).set_index(
        ["period_id", "view", "single_factor", "horizon_id"])
    summary = pd.read_csv(content(outputs["summary.csv"]))
    template_path = ROOT / ".agents/skills/claude-quant/templates/factor_research.py"
    spec = spec_from_file_location("factor_screen", template_path)
    template = module_from_spec(spec)
    spec.loader.exec_module(template)
    clock = {(item["period_id"], item["factor_id"]): pd.Timestamp(item["signal_available_at"]) for item in contract["schedule"]}
    rows, blocked, compared, increments = [], [], 0, 0
    for month, scores in score_table.groupby("period_id", sort=True):
        current = {key: clock[month, key] for key in FACTORS}
        assert len(set(current.values())) == 1
        assert all(pd.to_datetime(block.signal_available_at, utc=True, format="mixed").eq(current[key]).all()
                   for key, block in scores.groupby("factor_id"))
        label_file = str(Path(manifest["plan"]["C_expected_run"]) / month / "labels.csv")
        label_table = pd.read_csv(content(history[label_file]))
        labels = dated_returns(label_table.loc[label_table.horizon_id.eq("1m")], current[FACTORS[0]],
                               pd.Timestamp(contract["label_as_of"]))
        wide = scores.pivot(index="security_id", columns="factor_id", values="score")
        common = wide.loc[:, list(FACTORS)].dropna().copy()
        common[BLEND] = common[FACTORS[0]] * 0.5 + common[FACTORS[1]] * 0.5
        got = {}
        for view, values in (("single", wide), ("common", common)):
            for factor in values:
                item = measure(values[factor], labels, rules, template)
                compare(item, archived.loc[(month, view, factor, "1m")])
                got[view, factor] = item
                if month >= "202201" and item["spread_status"] != "computed":
                    blocked.append({"month": month, "view": view, "factor": factor,
                                    "status": item["spread_status"], "ties": item["ties"]})
                compared += 1
        blended = got["common", BLEND]
        daily = {"month": month, "common_scored": blended["n"], "common_labeled": blended["n_paired"]}
        for key in FACTORS:
            term = got["common", key]
            frozen = deltas.loc[(month, "common", key, "1m")]
            assert frozen.common_n == blended["n"] == term["n"]
            for field in ("rank_ic", "gross_spread"):
                delta = blended[field] - term[field] if blended[field] is not None and term[field] is not None else None
                close(delta, frozen[f"delta_{field}"])
                daily[f"blend_minus_{key}_{field}"] = delta
                increments += 1
        rows.append(daily)
    assert [row["month"] for row in rows] == list(PERIODS) and compared == 480 and increments == 384
    final = pd.DataFrame(rows).loc[lambda frame: frame.month.ge("202201")]
    effect = {}
    for key in FACTORS:
        for field in ("rank_ic", "gross_spread"):
            col = final[f"blend_minus_{key}_{field}"]
            row_id = f"common|blend-minus-{key}|1m|final_historical_review|delta_{field}|3"
            row, = summary.loc[summary.id.eq(row_id)].itertuples()
            close(col.mean(), row.observed_mean)
            assert int(col.count()) == row.defined_periods
            effect[f"{key}:{field}"] = {"months_defined": int(col.count()), "mean": float(col.mean()),
                                       "frozen_HAC_status": row.hac_status}
    assert len(blocked) == 3 and all(row["status"] == "tie_split" and row["ties"] for row in blocked)
    with template_path.open("rb") as stream:
        skill_sha = file_digest(stream, "sha256").hexdigest()
    out = {"at": datetime.now(timezone.utc).isoformat(), "status": "PASS_FROZEN_INCREMENT_REPRODUCTION",
           "compared": {"periods": len(PERIODS), "metric_rows": compared, "add_drop_values_or_states": increments},
           "skill_template_sha256": skill_sha, "final_historical_review_effect": effect, "blocked_spreads": blocked,
           "inference_family": "WAIT_undefined_family_member", "approval_or_adoption": False,
           "research_boundary": "1m original unpurged monthly values reproduced in both historical blocks; final 2022-2025 observations under the frozen family remain unchanged. Unseen holdout, additional exposure controls and complete costed adoption are unproven.",
           "monthly_increments": rows}
    target = HERE / "factor_increment_independent_readback.json"
    target.write_text(json.dumps(out, ensure_ascii=False, indent=2, allow_nan=False) + "\n")
    print(json.dumps({"compared": out["compared"], "effect": effect, "blocked": blocked}, ensure_ascii=False))


if __name__ == "__main__":
    run()
