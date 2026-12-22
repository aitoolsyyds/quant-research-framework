"""Independent checks of the produced monthly eligibility and arithmetic evidence."""

from collections import Counter
from hashlib import file_digest
import json
from math import isclose
from pathlib import Path
from statistics import correlation, mean

import pandas as pd
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent


def read(name):
    return json.loads((HERE / name).read_bytes())


def main():
    report = read("summary.json")
    for record in report["inputs"].values():
        with Path(record["path"]).open("rb") as source:
            if file_digest(source, "sha256").hexdigest() != record["sha256"]:
                raise ValueError(f"Source digest changed: {record['path']}")
    evidence = read("sec_unit_class_202105.json")
    qualified = {row["security_id"]: row["cusip_at_cutoff"] for row in evidence["confirmed"]}
    frozen = pq.read_table(report["inputs"]["eligibility"]["path"], columns=["security_id", "eligible", "eligibility_reason"],
                           filters=[("score_month", "=", 202105)], use_threads=False, pre_buffer=False).to_pandas()
    produced = pd.read_csv(HERE / "eligibility_202105.csv",
                           dtype={"security_id": str, "candidate_cusip": str}, keep_default_na=False)
    assert len(frozen) == len(produced) == 21052
    columns = ["security_id", "eligible", "eligibility_reason"]
    joined = frozen.merge(produced[columns], on="security_id", validate="one_to_one", suffixes=("_prior","_out"))
    assert len(joined) == 21052 and (joined.eligible_prior == joined.eligible_out).all()
    assert (joined.eligibility_reason_prior == joined.eligibility_reason_out).all()
    changed = produced.loc[produced.candidate_state.ne(produced.eligibility_reason)]
    assert changed.eligible.all() and set(changed.candidate_state) == {"EXCLUDED_EXPLICIT_UNIT_SECURITY"}
    assert dict(zip(changed.security_id, changed.candidate_cusip, strict=True)) == qualified
    assert qualified["SHARADAR:634058"] == "G0103T121" and "SHARADAR:632451" not in qualified
    assert qualified["SHARADAR:634191"] == "74623V202" and qualified["SHARADAR:634245"] == "22564L204"
    old_pool = set(frozen.loc[frozen.eligible, "security_id"])
    candidate = old_pool - qualified.keys()
    assert len(old_pool) == 2913 and len(candidate) == 2888 and set(
        produced.loc[produced.candidate_eligible, "security_id"]) == candidate
    labels = pd.read_csv(report["inputs"]["frozen_label_202105"]["path"])
    scores = pd.read_csv(report["inputs"]["scores_202105"]["path"])
    metrics = pd.read_csv(HERE / "factor_diffs_202105.csv")
    annual = pd.read_csv(HERE / "historical_membership_diff.csv")
    assert len(annual) == 997 and not annual.duplicated(["score_month","security_id"]).any()
    month_diffs = annual.loc[annual.score_month.eq(202105)]
    assert set(month_diffs.security_id) == set(qualified)
    assert set(month_diffs.candidate_state_after_scoped_sec_check) == {"EXCLUDED_EXPLICIT_UNIT_SECURITY"}
    bullpen = annual.loc[annual.basis.eq("public_contemporaneous_bpac_unit")]
    assert len(bullpen) == 17 and set(bullpen.security_id) == {"SHARADAR:637340"}
    number_verified = 0
    for name,pool in (("frozen",old_pool), ("candidate_sec_verified",candidate)):
        overview = report["factors"]["variants"][name]
        one_month = labels.loc[labels.horizon_id.eq("1m") & labels.security_id.isin(pool)]
        assert Counter(one_month.label_status) == overview["frozen_one_month_status_counts"]
        for row in metrics.loc[metrics.case.eq(name)].itertuples():
            stock_scores = scores.loc[scores.factor_id.eq(row.factor_id) & scores.security_id.isin(pool)].dropna(subset=["score"])
            valid = labels.loc[labels.horizon_id.eq(row.horizon_id) & labels.label_status.eq("valid")
                               & labels.security_id.isin(pool)]
            paired = stock_scores.merge(valid,on="security_id",validate="one_to_one")
            rho = correlation(paired.score.rank(method="average"), paired.forward_return.rank(method="average"))
            assert (len(stock_scores),len(valid),len(paired)) == (row.n_scored,row.eligible_labeled,row.n_paired)
            assert isclose(rho,row.rank_ic,abs_tol=1e-13)
            assert isclose(mean(valid.forward_return),row.eligible_baseline,abs_tol=1e-13)
            number_verified += 1
    collision_rows = read("alias_collisions.json")
    assert len({row["alias"] for row in collision_rows}) == 2580 and len(collision_rows) == 3450
    assert all(row["left"]["security_id"] != row["right"]["security_id"] for row in collision_rows)
    assert report["formal_membership_changes"] == report["formal_new_labels"] == 0
    print(json.dumps({"status":"PASS", "reconciled_full_month_rows":len(frozen), "cutoff_unit_cusips":len(qualified),
                      "independent_factor_arithmetic_rows":number_verified, "collision_pairs":len(collision_rows),
                      "official_label_changes":0}, sort_keys=True))


if __name__ == "__main__":
    main()
