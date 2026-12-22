"""Combine already inspected public-only cases once per exact D88 member key."""
import argparse
from fractions import Fraction
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

from audit_receipts import CROSS, HERE, pin, pinned_body, read, write

MODULE = CROSS / "wave12/prioritize.py"
AHEAD = "FINITE_RANKS_BEFORE_TARGET"
FIN_UNKNOWN = "UNRESOLVED_FINANCIAL_PAIR"
ANCHOR = "HISTORY:201701"


def run():
    spec = spec_from_file_location("wave12_arithmetic", MODULE)
    previous = module_from_spec(spec)
    spec.loader.exec_module(previous)
    frozen = previous.frozen
    output_pins = []

    def delivered(wave, name):
        path = CROSS / wave / "RESULT.json"
        receipt = read(path)
        output_pins.append(pin(path, path.read_bytes()))
        entry, = (r for r in receipt["deliverables"] if Path(r["path"]).name == name)
        pinned_body(entry)
        output_pins.append(entry)
        return read(Path(entry["path"]))

    q = delivered("wave11", "impact_worklist.json")
    work = {(row["node"], row["native"]): row for row in q}
    observed = {(row["node"], row["native"]): row for row in delivered("wave11", "unknown_keys.json")}
    seven = delivered("wave7", "historical_replay.json")
    eight = delivered("wave8", "historical_class_clock.json")
    thirteen = delivered("wave13", "class_and_rank_frozen.json")
    public = {}

    def add(key, disposition, wave, evidence):
        if key not in work:
            return
        entry = public.setdefault(key, {"disposition": disposition, "evidence": []})
        assert entry["disposition"] == disposition, key
        entry["evidence"].append({"wave": wave, **evidence})

    for sid, result in seven["cases"].items():
        if result["historical_evidence_state"] not in {"CANDIDATE_ELIGIBLE", "CANDIDATE_EXCLUDED"}:
            continue
        assert result["local_2017_replay"] == "HELD_NO_CONTEMPORARY_INGEST"
        add((ANCHOR, f"SHARADAR:{sid}"), result["historical_evidence_state"] == "CANDIDATE_ELIGIBLE",
            "wave7", {"original_diagnostic": result["retained_or_candidate_reason"], "ticker": result["ticker"]})
    for name, result in eight["cases"].items():
        assert result["actual_2017_project_intake_at"] is None and result["strict_state"] == "UNKNOWN_HELD"
        add((ANCHOR, result["native"]), result["public_only_rule_diagnostic"] == "ELIGIBLE_VENDOR_RECONSTRUCTION",
            "wave8", {"original_diagnostic": result["public_only_rule_diagnostic"], "ticker": name,
                      "cusip":result["historical_us_cusip"]})
    for result in thirteen["eight_case_results"]:
        assert result["historical_project_ingested_at"] is None and result["strict_qualification"] == "HELD"
        add((result["node"], result["native"]), result["public_qualification_candidate"] == "QUALIFYING_ORDINARY_SHARE",
            "wave13", {"original_diagnostic": result["public_qualification_candidate"],
                       "accession": result["issuer_filing"]["accessionNumber"], "cusip":result["cusip"]})
    d88, engine = previous.arithmetic_sources()
    baselines, original, _, strict = previous.ranks_source(d88)
    assert strict["value_status"] == "HELD" and strict["raw_value"] is None
    counts, before, after, additions, cases = {}, {}, {}, {}, []
    for (node, sid), entry in sorted(public.items()):
        row = work[node, sid]
        rank_class = row["threshold_class"]
        assert rank_class in (AHEAD, FIN_UNKNOWN)
        contributor = entry["disposition"] and rank_class == AHEAD
        if contributor:
            assert observed[node, sid]["candidate_ratio_exact"] == row["candidate_ratio_exact"]
            additions.setdefault(node, {})[sid] = observed[node, sid]["pair"]
        cases.append({"node": node, "native": sid, "public_only_case": entry, "before": "HELD", "after": "HELD",
                      "frozen_rank_class": rank_class, "candidate_ratio_exact": row["candidate_ratio_exact"],
                      "conditioned_rank_input_admitted": contributor})
    for node in previous.RANK_NODES:
        baseline = previous.apply_rank(engine, baselines[node], {})
        assert {sid: value["rank"] for sid, value in baseline.items()} == original[node]
        before[node] = baseline[previous.TARGET]["rank"]
        actual = previous.apply_rank(engine, baselines[node], additions.get(node, {}))
        after[node] = actual[previous.TARGET]["rank"]
        assert after[node] - before[node] == len(additions.get(node, {}))
        counts[node] = len(original[node])

    def weighted(ranks):
        result, state, _ = engine.weighted_rank([{previous.TARGET: {"rank": ranks[node]}}
                                                  for node in previous.RANK_NODES], previous.TARGET, "VALID_CARRIER")
        assert state == "FINITE"
        return result

    point_before, point_after = weighted(before), weighted(after)
    upper_before = point_before + Fraction(sum(row["weight"] for row in q), 15)
    excluded = [(node, sid) for (node, sid), row in public.items() if not row["disposition"]]
    upper_after = upper_before - Fraction(sum(work[key]["weight"] for key in excluded), 15)
    assert point_before == Fraction("19442/15") and upper_before == Fraction("7161/5")
    output_pins.append(pin(MODULE, MODULE.read_bytes()))
    output_pins.extend(frozen.INPUTS.values())
    return {"mode": "PUBLIC_CATEGORY_ONLY_COUNTERFACTUAL",
            "inputs": list({row["path"]: row for row in output_pins}.values()),
            "observed_public_evidence_associations": sum(len(row["evidence"]) for row in public.values()),
            "exact_unique_conditioned_keys": len(public), "cases": cases,
            "original_ranked_members": counts, "target_ranks_before": before, "target_ranks_conditioned": after,
            "weighted_before": str(point_before), "weighted_conditioned": str(point_after),
            "rank_envelope_before": [str(point_before), str(upper_before)],
            "rank_envelope_conditioned_public_only": [str(point_after), str(upper_after)],
            "strict": {"status": strict["value_status"], "reason": strict["reason"], "raw_value": strict["raw_value"]},
            "excluded_keys_only_under_condition": len(excluded), "strict_status_changes": 0,
            "conditions": "Fixed target/frozen base. Admission uses public-only observations with finite candidate pairs. "
                          "Publicly eligible but financially unproved cases remain uncertain in the envelope. "
                          "Already eligible financial dependency sensitivities are separate."}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--verify", action="store_true")
    opts = parser.parse_args()
    report = run()
    path = HERE / "conditional_rank.json"
    if opts.verify:
        assert read(path) == report
    else:
        write(path, report)
    print(f"PASS {report['exact_unique_conditioned_keys']} unique public-only case keys, "
          f"{report['observed_public_evidence_associations']} associations, "
          f"weighted rank {report['weighted_before']} -> {report['weighted_conditioned']}")
