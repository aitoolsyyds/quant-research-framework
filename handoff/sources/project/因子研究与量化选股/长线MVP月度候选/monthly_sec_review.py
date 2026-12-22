"""Archive public SEC evidence and independently reconstruct gross profit/assets for a monthly roster."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
from datetime import datetime
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path
import re
from shutil import rmtree
from tempfile import TemporaryDirectory
from threading import Lock
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from zipfile import ZIP_DEFLATED, ZipFile

from fiscal_clock import anchor, facts_by_filing, latest_public_gp
from fsds_coverage import OUT, external_output_lock, require_external_output
from history import HERE, INPUTS, sha, write_csv
from monthly_quote_capture import capture_plan, now, write_checkpoint
from monthly import read_panel
from monthly_sec_amendments import BUNDLE, financial_filings, read_scopes
from pilot_checks import sec_filings
from research import read_rows, write_json

SEC = "https://data.sec.gov"
USER_AGENT = "Quant research contact contact.invalid"
REQUEST_GATE = Lock()
ORIGINAL_STATEMENT_REVIEWS = {
    "PUBLIC_CONSOLIDATED_COSTS_RECONSTRUCTED", "PUBLIC_LATEST_RATIO_RECONSTRUCTED_FROM_FACE",
    "PUBLIC_ORIGINAL_STATEMENT_REBUILT", "REBUILT_PUBLIC_STATEMENTS",
    "PUBLIC_REVENUE_AND_COST_RECONSTRUCTED", "PUBLIC_MONTH_END_FILING_RECONSTRUCTED",
    "PUBLIC_FISCAL_PERIODS_RECONSTRUCTED", "PUBLIC_LATEST_RATIO_WITH_VERIFIED_NONFINANCIAL_AMENDMENT",
}


class SecWindowElapsed(ValueError):
    """A missing public record can no longer be acquired for the decision."""


class SecRequestTemporary(RuntimeError):
    """A failed request that can leave one issuer pending."""


class SecIssuersPending(ValueError):
    def __init__(self, issuers):
        self.issuers = issuers
        super().__init__("SEC issuers still missing: " + ", ".join(issuers))


def get_json(path, deadline=None):
    url = SEC + path
    for attempt in range(3):
        # Limit request starts even when several responses are in flight.
        with REQUEST_GATE:
            remaining = 0.19 - (monotonic() - get_json.last_started)
            if remaining > 0:
                sleep(remaining)
            requested = now()
            if deadline is not None and requested > deadline:
                raise SecWindowElapsed("The SEC decision cutoff passed before the next request")
            get_json.last_started = monotonic()
        try:
            with urlopen(Request(url, headers={"User-Agent": USER_AGENT}), timeout=25) as response:
                raw = response.read()
        except HTTPError as exc:
            if exc.code == 404:
                return None, {"source": url, "http": 404, "requested_at_utc": requested.isoformat(),
                              "received_at_utc": now().isoformat()}
            message = f"SEC HTTP {exc.code}: {path}"
            if exc.code not in (429, 500, 502, 503, 504):
                raise RuntimeError(message) from None
            error = SecRequestTemporary if exc.code in (500, 502, 504) and not exc.headers.get("Retry-After") else RuntimeError
        except (TimeoutError, URLError) as exc:
            message = f"SEC connection failed: {path}"
            timed_out = isinstance(exc, TimeoutError) or isinstance(exc.reason, TimeoutError)
            error = SecRequestTemporary if timed_out else RuntimeError
        else:
            received = now()
            return raw, {"source": url, "http": 200, "requested_at_utc": requested.isoformat(),
                         "received_at_utc": received.isoformat(), "sha256": sha256(raw).hexdigest()}
        if attempt == 2:
            raise error(message) from None
        sleep(2 ** attempt)


get_json.last_started = 0.0


def primary_requests(cik):
    return [("submissions", f"CIK{cik}.json", f"/submissions/CIK{cik}.json"),
            ("facts", f"CIK{cik}.json", f"/api/xbrl/companyfacts/CIK{cik}.json")]


def continuation_requests(data, cik, first_year, last_year):
    results = []
    for block in data["filings"]["files"]:
        if block["filingTo"][:4] >= first_year and block["filingFrom"][:4] <= last_year:
            filename = block["name"]
            if not re.fullmatch(rf"CIK{cik}-submissions-\d+\.json", filename):
                raise ValueError(f"Unexpected SEC submissions continuation for {cik}")
            results.append(("continuation", filename, "/submissions/" + filename))
    return results


def issuer(cik, first_year, last_year, deadline=None):
    archives = primary_requests(cik)
    results = []
    for group, name, url_path in archives:
        raw, proof = get_json(url_path, deadline)
        if deadline is not None and datetime.fromisoformat(proof["received_at_utc"]) > deadline:
            raise SecWindowElapsed(f"SEC {group} response arrived after the decision cutoff for CIK {cik}")
        results.append((group, name, raw, proof))
        if raw is None or group == "continuation":
            continue
        data = json.loads(raw)
        if int(data["cik"]) != int(cik):
            raise ValueError(f"Wrong issuer in SEC response: {cik}")
        if group != "submissions":
            continue
        archives.extend(continuation_requests(data, cik, first_year, last_year))
    return results


def roster_contract(path, plan):
    rows = read_rows(path)
    identifiers = {r["security_id"] for r in rows}
    if len(rows) != len(identifiers) or len(rows) != 400 or "" in identifiers:
        raise ValueError("SEC review requires the 400 distinct securities proposed for the month")
    for row in rows:
        if (row["month_end"] != plan["month_end"] or
                datetime.fromisoformat(row["cutoff_utc"]) != datetime.fromisoformat(plan["decision_cutoff_utc"])):
            raise ValueError("SEC review roster refers to another monthly decision")
    return rows


def master_links():
    links = {}
    with Path(INPUTS["datasets"]["security_master"]).open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            security_id = row["security_id"]
            if not security_id or security_id in links:
                raise ValueError("SEC security master contains an empty or repeated security ID")
            links[security_id] = (row["ticker"], row["current_company_cik_candidate"], row["currency"])
    return links


def archive_inputs(stage, roster, rows, master):
    (stage / "输入股票池.csv").write_bytes(roster.read_bytes())
    mapping = []
    for row in rows:
        security_id = row["security_id"]
        ticker, cik, currency = master.get(security_id, ("", "", ""))
        mapping.append({"security_id": security_id, "ticker": ticker, "cik": cik, "currency": currency})
    write_csv(stage / "身份映射.csv", mapping)


def linked_cik(row, master):
    ticker, cik, _ = master.get(row["security_id"], ("", "", ""))
    if ticker != row["ticker"] or not cik.isdigit() or not 0 < int(cik) < 10**10:
        return ""
    return cik.zfill(10)


def confirmed_nasdaq_listing(entity, ticker):
    tickers, exchanges = entity["tickers"], entity["exchanges"]
    return (len(tickers) == len(exchanges) and tickers.count(ticker) == 1
            and exchanges[tickers.index(ticker)] == "Nasdaq")


def prior_panel(path, plan):
    manifest = json.loads(path.with_suffix(".json").read_text())
    months = list(manifest["months"])
    if (len(months) != 1 or months[0] > plan["month"] or manifest["outcomes_read"] is not False
            or manifest["frozen_rule_sha256"] != plan["rule_sha256"]):
        raise ValueError("Prior public review does not match the scope or rule of this monthly decision")
    rows, _ = read_panel(path, months[0])
    result = {r["security_id"]: r for r in rows}
    if len(result) != len(rows):
        raise ValueError("Duplicate security in the prior public review")
    return result


def reusable_ratio(previous, row, cik, filings, latest, same_day, cutoff):
    if previous is None or not previous.get("fiscal_ratio"):
        return None, "NO_PRIOR_PUBLIC_VALUE"
    if previous["ticker"] != row["ticker"] or previous["issuer_cik_candidate"] != cik:
        return None, "ISSUER_OR_TICKER_CHANGED"
    if (not previous.get("gp_clock_status", "").startswith("SEC_") or not latest
            or previous["fiscal_status"] not in ORIGINAL_STATEMENT_REVIEWS | {"PUBLIC_LATEST_RATIO_RECONSTRUCTED"}):
        return None, "PRIOR_SEC_BASIS_UNCONFIRMED"
    earlier_cutoff = datetime.fromisoformat(previous["cutoff_utc"])
    if earlier_cutoff > cutoff:
        return None, "PRIOR_CUTOFF_AFTER_DECISION"
    refs = tuple(previous["sec_accessions"].split("|"))
    if not refs or len(set(refs)) != len(refs) or any(a not in filings for a in refs):
        return None, "PRIOR_ACCESSION_UNCONFIRMED"
    components = {filings[a][1] for a in refs}
    end = max(latest)
    annual = latest[end][1][0].removesuffix("/A") == "10-K"
    expected = sorted(latest)[-1:] if annual else sorted(latest)[-4:]
    if (len(expected) != (1 if annual else 4) or not set(expected) <= components
            or any(latest.get(filings[a][1], (None,))[0] != a or filings[a][3] > earlier_cutoff for a in refs)
            or any(f[1] >= end or f[1] in components for _, f in same_day)):
        return None, "LATEST_FILING_OR_VERSION_DIFFERS"
    try:
        ratio = Fraction(previous["fiscal_ratio"])
    except (ValueError, ZeroDivisionError):
        return None, "PRIOR_VALUE_UNUSABLE"
    return (ratio, refs), "REVIEWED_ACCESSIONS_MATCH"


def review(rows, master, plan, submissions, facts, receipts, *, previous=None, scopes=None):
    results = []
    cutoff = datetime.fromisoformat(plan["decision_cutoff_utc"])
    first_year, last_year = str(int(plan["month"][:4]) - 2), plan["month"][:4]
    with ZipFile(submissions) as sub, ZipFile(facts) as xbrl:
        for row in rows:
            cik = linked_cik(row, master)
            filings, accounts, accessions, ratio, periods = {}, {}, (), "", ""
            reuse = {}
            amendments = ()
            if not cik:
                status = "SEC_IDENTITY_UNVERIFIED"
            else:
                try:
                    entity = json.loads(sub.read(f"CIK{cik}.json"))
                    if not confirmed_nasdaq_listing(entity, row["ticker"]):
                        status = "SEC_CURRENT_SYMBOL_OR_VENUE_UNCONFIRMED"
                    else:
                        filings = sec_filings(sub, cik, first_year, last_year)
                        effective = financial_filings(filings, cik, row["ticker"], scopes, cutoff)
                        amendments = sorted(filings.keys() - effective.keys())
                        filings = effective
                        accounts = facts_by_filing(xbrl, cik, filings)
                        latest, same_day = anchor(filings, cutoff, plan["month_end"])
                        status, accessions, gross, assets = latest_public_gp(latest, same_day, filings, accounts)
                        if status == "PUBLIC_LATEST_RATIO_RECONSTRUCTED":
                            ratio = str(gross / assets)
                            periods = "|".join(f"{filings[a][0]}:{filings[a][1]}" for a in accessions)
                        if previous is not None:
                            old = previous.get(row["security_id"])
                            prior, decision = reusable_ratio(old, row, cik, filings, latest, same_day, cutoff)
                            if prior is not None:
                                previous_ratio, previous_refs = prior
                                original_review = old["fiscal_status"] in ORIGINAL_STATEMENT_REVIEWS
                                if not ratio or (original_review and Fraction(ratio) != previous_ratio):
                                    accessions, ratio = previous_refs, str(previous_ratio)
                                    periods = "|".join(f"{filings[a][0]}:{filings[a][1]}" for a in accessions)
                                    status = "PUBLIC_PRIOR_REVIEW_MATCHED_CURRENT_FILINGS"
                                    decision = "REUSED_PUBLIC_REVIEW"
                                elif Fraction(ratio) != previous_ratio:
                                    decision = "CURRENT_PUBLIC_VALUE_DIFFERS"
                            reuse = {"prior_review_decision": decision}
                except KeyError:
                    status = "SEC_SOURCE_INCOMPLETE"
            clocks = [p["received_at_utc"] for p in receipts.get(cik, ())]
            if previous is not None and not reuse:
                reuse = {"prior_review_decision": "CURRENT_SEC_IDENTITY_OR_SOURCE_UNVERIFIED"}
            results.append({
                **row, "month": plan["month"], "issuer_cik_candidate": cik,
                "fiscal_status": status, "fiscal_ratio": ratio, "sec_accessions": "|".join(accessions),
                "gp_report_periods": periods, "sec_actual_acceptance_latest_utc":
                max((filings[a][3].isoformat() for a in accessions), default=""),
                "sec_originals_received_utc": max(clocks, default=""),
                **reuse,
                **({"reviewed_amendments": "|".join(amendments)} if scopes else {}),
            })
    return results


def verify(month, folder):
    require_external_output(OUT, folder)
    plan = capture_plan(month)
    path = folder / "SEC核对表.csv"
    roster, sub, facts = (folder / f for f in ("输入股票池.csv", "submissions.zip", "companyfacts.zip"))
    receipt_path = folder / "原件回执.json"
    receipt, summary = (json.loads(p.read_text()) for p in (receipt_path, path.with_suffix(".json")))
    if (receipt["plan"] != plan or receipt["outcomes_read"] is not False
            or receipt["from_roster_sha256"] != sha(roster) or receipt["submissions_sha256"] != sha(sub)
            or receipt["companyfacts_sha256"] != sha(facts) or summary["source_receipt_sha256"] != sha(receipt_path)
            or summary["history_csv_sha256"] != sha(path)):
        raise ValueError("SEC originals, roster or report changed")
    rows = roster_contract(roster, plan)
    mappings = read_rows(folder / "身份映射.csv")
    master = {r["security_id"]: (r["ticker"], r["cik"], r.get("currency", "")) for r in mappings}
    if len(mappings) != len(rows) or master.keys() != {row["security_id"] for row in rows}:
        raise ValueError("SEC identity mapping must contain exactly one row per roster security")
    if sha(folder / "身份映射.csv") != receipt["issuer_mapping_sha256"]:
        raise ValueError("SEC identity mapping changed")
    if "issuer_mapping_sha256" in summary and (
        summary["issuer_mapping_sha256"] != receipt["issuer_mapping_sha256"]
        or any("currency" not in row for row in mappings)
    ):
        raise ValueError("SEC summary does not bind to the complete identity snapshot")
    receipts = receipt["requests_by_issuer"]
    if set(receipts) != {cik for row in rows if (cik := linked_cik(row, master))}:
        raise ValueError("SEC receipts do not cover the mapped issuers")
    close = datetime.fromisoformat(plan["month_end_close_utc"])
    first_year, last_year = str(int(month[:4]) - 2), month[:4]
    with ZipFile(sub) as transmissions, ZipFile(facts) as xbrl:
        expected = {"submissions": set(), "facts": set()}

        def read_raw(group, entry):
            archive = "facts" if group == "facts" else "submissions"
            if entry in expected[archive]:
                raise ValueError(f"Duplicate SEC raw response: {entry}")
            expected[archive].add(entry)
            book = xbrl if archive == "facts" else transmissions
            return book.read(entry)

        for cik, events in receipts.items():
            for _ in checked_issuer_responses(events, cik, first_year, last_year, close, read_raw):
                pass
        if sorted(expected["submissions"]) != sorted(transmissions.namelist()) or sorted(expected["facts"]) != sorted(xbrl.namelist()):
            raise ValueError("SEC archives contain unmatched entries")
    finish = max(datetime.fromisoformat(p["received_at_utc"]) for group in receipts.values() for p in group)
    cutoff = datetime.fromisoformat(plan["decision_cutoff_utc"])
    status = "SEC_CAPTURE_LATE_DIAGNOSTIC" if finish > cutoff else "SEC_CAPTURE_IN_WINDOW"
    if receipt["status"] != status:
        raise ValueError("SEC capture clock status differs")
    previous = None
    if receipt.get("prior_panel_sha256"):
        old = folder / "前次公开核对.csv"
        if sha(old) != receipt["prior_panel_sha256"] or sha(old.with_suffix(".json")) != receipt["prior_manifest_sha256"]:
            raise ValueError("Prior reviewed public evidence changed")
        previous = prior_panel(old, plan)
    scopes = {}
    if receipt.get("reviewed_amendments_sha256"):
        bundle = folder / BUNDLE
        if sha(bundle) != receipt["reviewed_amendments_sha256"] or sha(bundle) != summary["reviewed_amendments_sha256"]:
            raise ValueError("Reviewed amendment originals changed")
        scopes = read_scopes(bundle)
    data = review(rows, master, plan, sub, facts, receipts, previous=previous, scopes=scopes)
    with TemporaryDirectory(dir=folder.parent, prefix=".sec-review-verify-") as temp:
        recalculated = Path(temp) / path.name
        write_csv(recalculated, data)
        if sha(recalculated) != sha(path) or summary["counts"] != dict(Counter(r["fiscal_status"] for r in data)):
            raise ValueError("SEC review differs from recomputation")
    return {**summary, "status": status, "last_received_at_utc": finish.isoformat()}


def sec_checkpoint_path(output):
    return output.parent / f".{output.name}.sec-checkpoint"


def save_issuer_checkpoint(destination, cik, first_year, last_year, deadline):
    sources = issuer(cik, first_year, last_year, deadline)
    require_external_output(OUT, destination)
    with TemporaryDirectory(dir=destination.parent, prefix=".sec-issuer-") as temp:
        stage = Path(temp) / cik
        stage.mkdir()
        receipts = []
        for group, entry, raw, proof in sources:
            receipts.append({**proof, "archive": group, "entry": entry})
            if raw is not None:
                write_checkpoint(stage / f"{group}-{entry}", raw)
        write_checkpoint(stage / "RECEIPT.json", (json.dumps(receipts, ensure_ascii=False) + "\n").encode())
        require_external_output(OUT, destination)
        stage.rename(destination)


def checked_issuer_responses(receipts, cik, first_year, last_year, close, read_raw):
    requests = primary_requests(cik)
    for proof, (group, entry, path) in zip(receipts, requests, strict=True):
        request, received = (datetime.fromisoformat(proof[k]) for k in ("requested_at_utc", "received_at_utc"))
        if ((proof["archive"], proof["entry"], proof["source"]) != (group, entry, SEC + path)
                or not close <= request <= received):
            raise ValueError(f"Invalid SEC request or clocks for {cik}: {entry}")
        raw = None
        if proof["http"] != 404:
            raw = read_raw(group, entry)
            if proof["http"] != 200 or sha256(raw).hexdigest() != proof["sha256"]:
                raise ValueError(f"SEC original changed for {cik}: {entry}")
            if group in {"submissions", "facts"}:
                decoded = json.loads(raw)
                if int(decoded["cik"]) != int(cik):
                    raise ValueError(f"Wrong issuer in SEC original: {cik}")
                if group == "submissions":
                    requests.extend(continuation_requests(decoded, cik, first_year, last_year))
        yield proof, raw


def read_issuer_checkpoint(folder, cik, first_year, last_year, close):
    receipts = json.loads((folder / "RECEIPT.json").read_text())
    files = {"RECEIPT.json"}

    def read_raw(group, entry):
        file = f"{group}-{entry}"
        files.add(file)
        return (folder / file).read_bytes()

    data = list(checked_issuer_responses(receipts, cik, first_year, last_year, close, read_raw))
    if {file.name for file in folder.iterdir()} != files:
        raise ValueError(f"Unexpected SEC checkpoint contents for {cik}")
    return data


def fill_checkpoint(checkpoint, ciks, first_year, last_year, close, cutoff, diagnostic_late):
    missing = []
    for cik in ciks:
        folder = checkpoint / cik
        if folder.exists():
            sources = read_issuer_checkpoint(folder, cik, first_year, last_year, close)
            if not diagnostic_late and any(datetime.fromisoformat(p["received_at_utc"]) > cutoff for p, _ in sources):
                raise SecWindowElapsed("SEC checkpoint contains a late response")
        else:
            missing.append(cik)
    if not missing:
        return
    if now() > cutoff and not diagnostic_late:
        raise SecWindowElapsed("The SEC cutoff passed before all issuers were captured")
    deadline = None if diagnostic_late else cutoff
    failures = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        pending = {pool.submit(save_issuer_checkpoint, checkpoint / cik, cik, first_year, last_year, deadline): cik
                   for cik in missing}
        try:
            for task in as_completed(pending):
                try:
                    task.result()
                except SecRequestTemporary as exc:
                    failures[pending[task]] = str(exc)
        except BaseException:
            for task in pending:
                task.cancel()
            raise
    if failures:
        if deadline is not None and now() > deadline:
            raise SecWindowElapsed("The SEC cutoff passed with missing issuers: " + ", ".join(sorted(failures)))
        raise SecIssuersPending(dict(sorted(failures.items())))


def checkpoint_identity(checkpoint, temporary, contract, rows):
    securities = {row["security_id"] for row in rows}

    def current():
        master = master_links()
        return {sid: list(master.get(sid, ("", "", ""))) for sid in sorted(securities)}

    if not checkpoint.exists():
        mapping = current()
        if not any(linked_cik(row, mapping) for row in rows):
            raise ValueError("None of the roster securities can be matched to the existing identity master")
        raw = (json.dumps({**contract, "security_mapping": mapping}, ensure_ascii=False) + "\n").encode()
        initial = temporary / "checkpoint"
        initial.mkdir()
        write_checkpoint(initial / "INTENT.json", raw)
        write_checkpoint(initial / "INTENT.sha256", (sha256(raw).hexdigest() + "\n").encode())
        require_external_output(OUT, checkpoint)
        initial.rename(checkpoint)
        return mapping

    intent, digest = (checkpoint / name for name in ("INTENT.json", "INTENT.sha256"))
    require_external_output(OUT, intent, digest)
    raw = intent.read_bytes()
    if digest.exists() and digest.read_text().strip() != sha256(raw).hexdigest():
        raise ValueError("SEC checkpoint identity or contract changed")
    saved = json.loads(raw)
    mapping = saved.pop("security_mapping", None)
    if (saved != contract or not isinstance(mapping, dict) or mapping.keys() != securities
            or any(not isinstance(values, list) or len(values) not in (2, 3)
                   or not all(isinstance(value, str) for value in values) for values in mapping.values())):
        raise ValueError("SEC checkpoint belongs to different input files or an issuer mapping")
    if not digest.exists():
        live = current()
        if any(live[sid][:len(values)] != values for sid, values in mapping.items()):
            raise ValueError("Legacy SEC checkpoint differs from the issuer master")
        return live
    if any(len(values) != 3 for values in mapping.values()):
        raise ValueError("SEC checkpoint lacks the complete issuer identity snapshot")
    return mapping


def capture(month, roster, output, *, diagnostic_late=False, prior=None, amendments=None):
    require_external_output(OUT, output)
    plan = capture_plan(month)
    close, cutoff = (datetime.fromisoformat(plan[field]) for field in ("month_end_close_utc", "decision_cutoff_utc"))
    started = now()
    output = output.resolve()
    checkpoint = sec_checkpoint_path(output)
    if started < close:
        raise ValueError("SEC capture is outside the monthly decision window")
    if started > cutoff and not diagnostic_late and not checkpoint.exists():
        raise SecWindowElapsed("The SEC cutoff passed before capture began")
    rows = roster_contract(roster, plan)
    previous = prior_panel(prior, plan) if prior is not None else None
    contract = {"plan": plan, "roster_sha256": sha(roster),
                "prior_sha256": sha(prior) if prior else None,
                "prior_manifest_sha256": sha(prior.with_suffix(".json")) if prior else None,
                "amendment_sha256": sha(amendments) if amendments else None}
    output.parent.mkdir(parents=True, exist_ok=True)
    first_year, last_year = str(int(month[:4]) - 2), month[:4]
    with (external_output_lock(output.parent / f".{output.name}.sec.lock"),
          TemporaryDirectory(dir=output.parent, prefix=".sec-review-") as tmp):
        if output.exists():
            raise FileExistsError(output)
        require_external_output(OUT, checkpoint)
        master = checkpoint_identity(checkpoint, Path(tmp), contract, rows)
        ciks = sorted({cik for r in rows if (cik := linked_cik(r, master))})
        if not ciks:
            raise ValueError("None of the roster securities can be matched to the existing identity master")
        fill_checkpoint(checkpoint, ciks, first_year, last_year, close, cutoff, diagnostic_late)
        stage = Path(tmp) / "review"
        stage.mkdir()
        archive_inputs(stage, roster, rows, master)
        if sha(stage / "输入股票池.csv") != contract["roster_sha256"]:
            raise ValueError("SEC input roster changed during collection")
        prior_receipt = {}
        if prior is not None:
            copy = stage / "前次公开核对.csv"
            copy.write_bytes(prior.read_bytes())
            copy.with_suffix(".json").write_bytes(prior.with_suffix(".json").read_bytes())
            prior_receipt = {"prior_panel_sha256": sha(copy), "prior_manifest_sha256": sha(copy.with_suffix(".json"))}
            if (prior_receipt["prior_panel_sha256"] != contract["prior_sha256"]
                    or prior_receipt["prior_manifest_sha256"] != contract["prior_manifest_sha256"]):
                raise ValueError("The prior public review changed during collection")
        scopes, amendment_receipt = {}, {}
        if amendments is not None:
            bundle = stage / BUNDLE
            bundle.write_bytes(amendments.read_bytes())
            scopes = read_scopes(bundle)
            amendment_receipt = {"reviewed_amendments_sha256": sha(bundle)}
            if amendment_receipt["reviewed_amendments_sha256"] != contract["amendment_sha256"]:
                raise ValueError("Reviewed amendment originals changed during collection")
        sub, facts = stage / "submissions.zip", stage / "companyfacts.zip"
        receipts = {}
        with ZipFile(sub, "w", ZIP_DEFLATED) as transmissions, ZipFile(facts, "w", ZIP_DEFLATED) as xbrl:
            for cik in ciks:
                receipts[cik] = []
                for proof, raw in read_issuer_checkpoint(checkpoint / cik, cik, first_year, last_year, close):
                    receipts[cik].append(proof)
                    if raw is not None:
                        (xbrl if proof["archive"] == "facts" else transmissions).writestr(proof["entry"], raw)
        evidence = review(rows, master, plan, sub, facts, receipts, previous=previous, scopes=scopes)
        path = stage / "SEC核对表.csv"
        write_csv(path, evidence)
        finish = max(datetime.fromisoformat(p["received_at_utc"]) for group in receipts.values() for p in group)
        if finish > cutoff and not diagnostic_late:
            raise SecWindowElapsed("SEC responses arrived after the decision cutoff")
        issuer_mapping_sha256 = sha(stage / "身份映射.csv")
        write_json(stage / "原件回执.json", {
            "plan": plan, "status": "SEC_CAPTURE_LATE_DIAGNOSTIC" if finish > cutoff else "SEC_CAPTURE_IN_WINDOW",
            "from_roster_sha256": sha(stage / "输入股票池.csv"), "submissions_sha256": sha(sub),
            "companyfacts_sha256": sha(facts), "issuer_mapping_sha256": issuer_mapping_sha256,
            "requests_by_issuer": receipts, "outcomes_read": False,
            **prior_receipt,
            **amendment_receipt,
        })
        summary = {
            "months": {month: {"席位": 400}}, "history_csv_sha256": sha(path),
            "sample_plan_sha256": sha(HERE / "样本划分.json"), "frozen_rule_sha256": plan["rule_sha256"],
            "source_receipt_sha256": sha(stage / "原件回执.json"), "reviewed_sec_submissions_sha256": sha(sub),
            "issuer_mapping_sha256": issuer_mapping_sha256,
            "counts": dict(Counter(r["fiscal_status"] for r in evidence)), "requested_issuers": len(ciks),
            "historical_delivery_verified": False, "outcomes_read": False, **amendment_receipt,
        }
        write_json(path.with_suffix(".json"), summary)
        verify(month, stage)
        require_external_output(OUT, output)
        stage.rename(output)
        require_external_output(OUT, checkpoint)
        rmtree(checkpoint)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", required=True)
    parser.add_argument("--roster", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--diagnostic-late", action="store_true")
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--prior-reviewed", type=Path)
    parser.add_argument("--reviewed-amendments", type=Path)
    args = parser.parse_args()
    if not args.verify and not args.roster:
        parser.error("--roster is required when capturing")
    result = (verify(args.month, args.output) if args.verify else
              capture(args.month, args.roster, args.output, diagnostic_late=args.diagnostic_late,
                      prior=args.prior_reviewed, amendments=args.reviewed_amendments))
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
