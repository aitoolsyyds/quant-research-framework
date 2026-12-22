"""Rebuild November trial inputs using reviewed amendments outside financial statements."""

from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from bs4 import BeautifulSoup

from custom_gross_audit import CUSTOM_LINES, PAIRED_COST_LABELS, SEPARATE_DA_COST_TAG
from fiscal_clock import NY, anchor, facts_by_filing, latest_public_gp
from fsds_coverage import OUT, RAW, RULE_FILE, load_statements, ratio, require_external_output, sec_filings
from history import sha, write_csv
from research import read_rows

# The decision applies only to these accession numbers and their reviewed text.
REVIEWED = {
    "0000002488-26-000021": ("amd", "year-over-year changes in average selling price",
                            "does not amend, update or change any other items"),
    "0001104659-26-053166": ("tsla", "amend part iii", "does not otherwise change or update"),
    "0000773840-26-000127": ("hon", "typographical errors in the presentation of backlog",
                            "does not amend, update or change any other items"),
    "0001381197-26-000072": ("ibkr", "clerical error under the caption", "no other changes have been made"),
    "0001415404-26-000009": ("echo", "part iii, items 10 through 14", "does not amend or otherwise update any other"),
    "0001628280-26-019505": ("corz", "sole purpose", "attach exhibit 97.1", "no changes have been made"),
    "0001628280-26-027205": ("jazz", "cover page, part iii", "no attempt has been made"),
    "0001638826-26-000095": ("ttan", "filing revised certifications", "no financial statements are included"),
    "0001638826-26-000096": ("ttan", "filing revised certifications", "no financial statements are included"),
    "0001104659-26-052971": ("nvts", "amend part iii", "otherwise change or update"),
    "0001647639-26-000066": ("upst", "risk factors solely to correct a typographical error",
                            "does not modify, amend or update any other"),
}


def checked_amendments(folder):
    receipts = json.loads((folder / "RECEIPT.json").read_text())
    statuses = {}
    approved = defaultdict(set)
    for entry in receipts:
        ticker, accession, file = entry["ticker"], entry["accession"], folder / entry["file"]
        if entry["status"] != "ARCHIVED" or sha(file) != entry["sha256"] or file.stat().st_size != entry["bytes"]:
            raise ValueError(f"Unverified amendment: {accession}")
        markers = REVIEWED.get(accession)
        if markers is None:
            statuses[accession] = "FINANCIAL_EXHIBIT_SCOPE_RETAINED"
            continue
        expected_ticker, *required = markers
        text = BeautifulSoup(file.read_bytes(), "html.parser").get_text(" ", strip=True)
        text = " ".join(text.replace("\u200b", "").casefold().split())
        if ticker.casefold() != expected_ticker or not all(marker in text for marker in required):
            raise ValueError(f"Reviewed amendment language differs: {accession}")
        statuses[accession] = "REVIEWED_NONSTATEMENT_AMENDMENT"
        approved[ticker].add(accession)
    if set(REVIEWED) != set().union(*approved.values()) or len(statuses) != 12:
        raise ValueError("Amendment set is incomplete")
    return receipts, statuses, approved


def original_filing_rows(rows, approved):
    contexts, wanted = {}, {}
    with ZipFile(RAW / "submissions.zip") as book:
        for ticker, exceptions in approved.items():
            row, = [row for row in rows if row["ticker"] == ticker]
            cik = row["issuer_cik_candidate"].zfill(10)
            cutoff = datetime.fromisoformat(row["cutoff_utc"])
            filings = sec_filings(book, cik, "2024", "2026")
            effective, _ = anchor(filings, cutoff, row["month_end"])
            base = {accession: f for accession, f in filings.items() if accession not in exceptions}
            originals, same_day = anchor(base, cutoff, row["month_end"])
            if not row["momentum"] or row["gp_at_archive"]:
                raise ValueError(f"{ticker} is no longer a missing trial input")
            pairs = []
            for accession in sorted(exceptions):
                amend = filings[accession]
                day = amend[1]
                original, first = originals[day]
                if (effective[day][0] != accession or amend[0] != first[0] + "/A"
                        or first[3] >= amend[3] or amend[3] > cutoff):
                    raise ValueError(f"Wrong approved amendment or original version: {accession}")
                pairs.append(f"{accession}={original}")
            wanted.update({accession: (cik, f[0], period)
                           for period, (accession, f) in originals.items()})
            contexts[ticker] = (row, cik, cutoff, base, originals, same_day, pairs)
    return contexts, wanted


def main():
    require_external_output(OUT)
    current = OUT / "2026-11-原报补证含确认修订出榜输入.csv"
    manifest = json.loads(current.with_suffix(".json").read_text())
    if (manifest["history_csv_sha256"] != sha(current) or manifest["frozen_rule_sha256"] != sha(RULE_FILE)
            or manifest["outcomes_read"] is not False):
        raise ValueError("The current trial manifest differs")
    rows = read_rows(current)
    if len(rows) != 400 or len({row["security_id"] for row in rows}) != 400:
        raise ValueError("Expected the exact November cohort")
    folder = OUT / "2026-11剩余SEC修订原件"
    receipts, statuses, approved = checked_amendments(folder)
    contexts, wanted = original_filing_rows(rows, approved)
    coverage = json.loads((OUT / "2026-11毛利补证含10至11月附注覆盖.json").read_text())
    notes = OUT / "SEC原报附注补档-2026年10至11月"
    paths = [RAW / "fsds" / name for name in coverage["source_statement_shas"] if "_notes" not in name]
    paths.extend(notes / name for name in coverage["monthly_sec_notes_shas"])
    statements, digests = load_statements(
        paths, wanted, custom_line_kinds=CUSTOM_LINES,
        extra_cost_tags=(SEPARATE_DA_COST_TAG,), paired_cost_labels=PAIRED_COST_LABELS,
    )
    if any(coverage["source_statement_shas"].get(name) != value for name, value in digests.items()):
        raise ValueError("The original financial statement archives changed")
    numeric, counts = {}, Counter()
    with ZipFile(RAW / "companyfacts.zip") as book:
        for ticker, (row, cik, cutoff, filings, latest, same_day, pairs) in sorted(contexts.items()):
            facts = facts_by_filing(book, cik, filings)
            standard, standard_refs, gp, assets = latest_public_gp(latest, same_day, filings, facts)
            companyfacts = gp / assets if standard == "PUBLIC_LATEST_RATIO_RECONSTRUCTED" else None
            face_status, face_refs, face = ratio(latest, same_day, statements, filings)
            values = {value for value in (companyfacts, face) if value is not None}
            state = "NO_ORIGINAL_GROSS_PROFIT" if not values else "ORIGINAL_SOURCE_CONFLICT"
            value = None
            refs = set()
            if len(values) == 1:
                state = "PUBLIC_ORIGINAL_STATEMENT_REBUILT"
                value = next(iter(values))
                refs = set(standard_refs if companyfacts is not None else ()) | set(
                    face_refs if face is not None else ()
                )
                day = max(date.fromisoformat(filings[a][2]) for a in refs)
                clock = datetime.combine(day + timedelta(days=1), time.min, NY)
                if clock > cutoff:
                    raise ValueError(f"Trial clock exceeds cutoff for {ticker}")
                row.update(
                    gp_at_archive=float(value), fiscal_ratio=str(value), gp_actual_available_utc="",
                    gp_archive_assumed_utc=clock.isoformat(), gp_clock_status="SEC_ORIGINAL_AFTER_SCOPE_REVIEW_TRIAL",
                    fiscal_status=state, gp_version="|".join(sorted(refs)),
                    gp_report_periods="|".join(f"{filings[a][0]}:{filings[a][1]}" for a in sorted(refs)),
                    sec_accessions="|".join(sorted(refs)), sec_filing_date_bound=day.isoformat(),
                    sec_actual_acceptance_latest_utc=max(filings[a][3] for a in refs).isoformat(),
                    ready_both_with_sec=True,
                )
            counts[state] += 1
            numeric[ticker] = {
                "ticker": ticker, "amendments_to_originals": "|".join(pairs),
                "companyfacts_status": standard, "companyfacts_ratio": companyfacts,
                "face_status": face_status, "face_ratio": face, "value": value,
                "source_accessions": "|".join(sorted(refs)), "numeric_state": state,
            }
    evidence = [{**numeric.get(entry["ticker"], {
        "ticker": entry["ticker"], "amendments_to_originals": "", "companyfacts_status": "",
        "companyfacts_ratio": None, "face_status": "", "face_ratio": None, "value": None,
        "source_accessions": "", "numeric_state": "SCOPE_NOT_USED",
    }), "amendment_accession": entry["accession"], "scope_review": statuses[entry["accession"]],
        "sec_document": entry["url"], "sec_document_sha256": entry["sha256"]} for entry in receipts]
    scoreable = sum(bool(row["momentum"] and row["gp_at_archive"]) for row in rows)
    if scoreable != manifest["input_sec_ratio_and_momentum"] + counts["PUBLIC_ORIGINAL_STATEMENT_REBUILT"]:
        raise ValueError("The amendment supplementation modified an unexpected roster row")
    with TemporaryDirectory(prefix=".november-amendments-", dir=OUT) as temp:
        folder_stage = Path(temp)
        audit = folder_stage / "2026-11剩余SEC修订逐份复算.csv"
        trial = folder_stage / "2026-11-核对剩余修订出榜输入.csv"
        write_csv(audit, evidence)
        write_csv(trial, rows)
        summary = {
            "amendments_reviewed": len(receipts), "securities_evaluated_numerically": len(contexts),
            "trial_input_count_before": manifest["input_sec_ratio_and_momentum"], "scoreable": scoreable,
            "states": dict(counts), "outcomes_read": False, "historical_delivery_verified": False,
            "amendment_source_receipt_sha256": sha(folder / "RECEIPT.json"),
            "prior_input_sha256": sha(current), "frozen_rule_sha256": sha(RULE_FILE),
            "evidence_sha256": sha(audit),
        }
        summary_path = audit.with_suffix(".json")
        summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
        trial_receipt = trial.with_suffix(".json")
        trial_receipt.write_text(json.dumps({
            **manifest, "history_csv_sha256": sha(trial), "input_sec_ratio_and_momentum": scoreable,
            "input_fiscal_statuses": dict(Counter(row["fiscal_status"] for row in rows)),
            "supplemental_amendment_evidence_sha256": sha(audit),
        }, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        for file in (audit, summary_path, trial, trial_receipt):
            file.replace(OUT / file.name)
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
