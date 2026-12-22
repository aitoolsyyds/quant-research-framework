"""Check Wave 10 with independent clock arithmetic, key partition and source fingerprints."""
from collections import Counter
from datetime import datetime
from fractions import Fraction
from hashlib import file_digest
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo


TZ = ZoneInfo("America/New_York")
RETIRED = {
    ("202104",113547): (False, "2021-04-30T16:00:00", "common"),
    ("202104",195704): (None, "2021-04-30T16:50:00", "common"),
    ("202105",119301): (True, "2021-05-28T20:00:00", "class_a_common"),
    ("202105",199918): (True, "2021-05-28T20:00:00", "class_b_common"),
    ("202105",192866): (None, "2021-05-28T17:05:05", "common"),
    ("202106",198280): (True, "2021-07-01T08:06:44", "common"),
    ("202106",633448): (False, "2021-07-01T09:30:00", "unit"),
    ("202106",187458): (True, "2021-07-01T08:54:20", "common"),
}
ORDINARY = {
    ("202105",111074),("202106",111074),("202105",191714),("202106",124320),("202106",187458),
}


def check(condition, note):
    if not condition:
        raise SystemExit(f"FAIL {note}")


def sha(p):
    with p.open("rb") as f:
        return file_digest(f,"sha256").hexdigest()


def key(row):
    return row["period"], int(row["security_id"].split(":")[1])


def et(value):
    return datetime.fromisoformat(value).replace(tzinfo=TZ)


def load(path):
    return json.loads(Path(path).read_text())


def main():
    path = Path(sys.argv[1])
    doc = load(path)
    for source_name,ref in doc["inputs"].items():
        refs = ref.values() if source_name == "frozen_label_files" else [ref]
        for record in refs:
            target = Path(record["path"])
            check(target.stat().st_size == record["bytes"] and sha(target) == record["sha256"], source_name)

    before = load(doc["inputs"]["prior_moderator_replay"]["path"])
    trace = load(doc["inputs"]["gap_trace"]["path"])
    original_gaps = {key(x) for x in trace["gaps"]}
    remaining = {key(x) for x in before["remaining"]}
    independent = set(RETIRED) | ORDINARY
    examined = {key(row):row for row in doc["findings"]}
    outside = {key(row):row for row in doc["outside_this_scope"]}
    check(len(original_gaps) == 81 and len(remaining) == 24 and remaining <= original_gaps, "frozen gap arithmetic")
    check(examined.keys() == independent and len(examined) == len(doc["findings"]) == 12
          and set(outside) == remaining - independent and len(outside) == len(doc["outside_this_scope"]) == 12,
          "scope and untouched prior rows")
    report_columns = {"formal_replacement_return","account_fill_at","account_delivered_or_cash_available_at"}
    check(all(row[col] is None for row in examined.values() for col in report_columns), "no new formal labels or fills")
    for k,(candidate,upper,kind) in RETIRED.items():
        row = examined[k]
        no_open = datetime.fromisoformat(row["authority_bound_for_no_valid_original_open_at_planned_entry_utc"])
        scheduled = datetime.fromisoformat(row["entry_open_at_utc"])
        check(et(upper) == no_open <= scheduled and scheduled.astimezone(TZ).strftime("%H:%M:%S") == "09:30:00"
              and row["reconstructed_signal_membership_candidate"] is candidate
              and row["reconstructed_original_entry_eligible"] is False
              and row["market_and_legal_timing"]["instrument"] == kind
              and row["frozen_membership"]["eligible"] and row["candidate_policy"]["unchanged_frozen_population"], k)
    hol = examined[("202106",633448)]
    check(datetime.fromisoformat(hol["market_and_legal_timing"]["proved_legal_conversion_by_utc"])
          == et("2021-06-30T09:08:00") < datetime.fromisoformat(hol["signal_available_at_utc"])
          and "Common Stock" in hol["frozen_membership"]["category_snapshot"], "underlying unit vs quote class")
    prah = examined[("202106",187458)]
    check(prah["frozen_quote"]["entry"]["open"] == 165.21 and prah["frozen_label"]["label_status"] == "action_unresolved",
          "PRAH price presence does not prove legal opening")
    for month, role in (("202105","planned_exit"),("202106","planned_entry")):
        w = examined[(month,111074)]["research_candidates"]
        check(w["boundary_role"] == role and w["unselected_frozen_reference_open_usd"] == "35.01"
              and w["unselected_contractual_receivable_usd"] == "35.00" and w["economic_return"] is None,
              "shared WTRE clock, opposite holding semantics")
    h = examined[("202105",191714)]["research_candidates"]
    f = Fraction
    price = f("23.90") / 10
    check(f(h["nominal_july1_open_usd"]) == price
          and f(h["reported_precision_leg_subtotals_only"]["electing_cash_7.43_plus_0.74_times_open"])
          == f("7.43")+f("0.74")*price
          and f(h["reported_precision_leg_subtotals_only"]["non_electing_3.86_times_open"]) == f("3.86")*price
          and h["economic_return"] is None, "HCAP partial arithmetic, exact opening, unresolved cash and election")
    t = examined[("202106",124320)]["research_candidates"]
    scenario = t["counterfactual_initial_election_gross_only"]
    check(not scenario["count_as_label"] and t["economic_return"] is None
          and abs(f(scenario["conditional_gross_decimal"]) - (f(6600,6545) - 1)) < f(1,10**38),
          "TLND diagnostic initial elective branch")
    check(Counter(x["reconstructed_signal_membership_candidate"] for x in examined.values()
                  if "reconstructed_signal_membership_candidate" in x) == {False:2,True:4,None:2},
          "signal eligibility count")
    c = doc["coverage"]
    check(c["frozen_denominators"] == {"202104":2848,"202105":2913,"202106":2957}
          and c["frozen_valid_total"] == 8637 and c["frozen_total"] == 8718 and c["formal_frozen_gaps"] == 81
          and c["isolated_overlay_unpriced_total"] == 24 and c["formal_full_benchmark_return"] is None
          and c["actual_new_unconditional_returns"] == c["actual_new_conditional_returns_applied"] == 0,
          "denominators and coverage")
    print(f"PASS 12 targeted keys, 8 documented no-entry outcomes, 0 new formal returns. SHA-256 {sha(path)}")


if __name__ == "__main__":
    main()
