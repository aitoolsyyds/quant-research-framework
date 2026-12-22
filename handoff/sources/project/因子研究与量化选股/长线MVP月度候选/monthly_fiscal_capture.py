"""Capture the vendor's original ARQ/ARY records and bind them to dated SEC filings."""

import argparse
from collections import Counter, defaultdict
import csv
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
from io import StringIO
import json
import os
from pathlib import Path
from shutil import rmtree
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zipfile import ZipFile

from fiscal_clock import NY, sec_filings
from fsds_coverage import OUT, RAW, external_output_lock, require_external_output
from history import INPUTS, sha, write_csv
from monthly import read_panel
from monthly_quote_capture import capture_plan, classify, now, write_checkpoint
from monthly_sec_amendments import BUNDLE, financial_filings, read_scopes
from november_single_gap_trial import checked_text
from vendor_filing_bridge import issuer_candidate, number

ENDPOINT = "https://api.sharadar.com/v1.0/data/fundamentals"
FIELDS = ("ticker", "dimension", "date", "reportperiod", "fiscalperiod", "lastupdated",
          "fxusd", "assets", "gp", "revenue", "cor")
PAGE_LIMIT = 10_000


class FiscalWindowElapsed(ValueError):
    """A missing financial window can no longer be acquired for the decision."""


class FiscalRefreshPending(ValueError):
    def __init__(self, refresh):
        self.refresh = refresh
        super().__init__(f"Awaiting the vendor's scheduled refresh at {refresh.isoformat()}")


class FiscalRequestTemporary(RuntimeError):
    """A failed request that can leave its date window pending."""


class FiscalWindowsPending(ValueError):
    def __init__(self, windows):
        self.windows = windows
        super().__init__("Fiscal windows still missing: " + ", ".join(windows))


def last_filing_day(plan):
    return datetime.fromisoformat(plan["decision_cutoff_utc"]).astimezone(NY).date() - timedelta(days=1)


def scheduled_refresh(plan):
    return datetime.combine(last_filing_day(plan), time(23, 30), NY).astimezone(timezone.utc)


def classify_fiscal(plan, pages):
    refresh = scheduled_refresh(plan)
    if any(datetime.fromisoformat(page["requested_at_utc"]) < refresh for page in pages):
        raise FiscalRefreshPending(refresh)
    return classify(plan, pages)


def queries(plan):
    last = last_filing_day(plan)
    # Includes the usual four quarters and slower annual/quarterly filings.
    first = last - timedelta(days=548)
    for offset in range(0, (last - first).days + 1, 28):
        start = first + timedelta(days=offset)
        end = min(start + timedelta(days=27), last)
        for dimension in ("ARQ", "ARY"):
            yield {"format": "csv", "fields": ",".join(FIELDS), "dimension": dimension,
                   "from": start.isoformat(), "to": end.isoformat(), "limit": PAGE_LIMIT}


def fetch(params, key):
    url = ENDPOINT + "?" + urlencode({**params, "api_key": key})
    requested = now()
    try:
        request = Request(url, headers={"Accept": "text/csv", "User-Agent": "Quant monthly archive"})
        with urlopen(request, timeout=25) as response:
            raw = response.read()
    except HTTPError as exc:
        error = f"Sharadar fiscal HTTP {exc.code}"
        if exc.code in (408, 500, 502, 504) and not exc.headers.get("Retry-After"):
            raise FiscalRequestTemporary(error) from None
        raise RuntimeError(f"{error} for {window_name(params)}") from None
    except TimeoutError:
        raise FiscalRequestTemporary("Sharadar fiscal request timed out") from None
    except URLError as exc:
        if isinstance(exc.reason, TimeoutError):
            raise FiscalRequestTemporary("Sharadar fiscal request timed out") from None
        raise RuntimeError(f"Sharadar fiscal connection failed for {window_name(params)}") from None
    return raw, requested, now()


def parse(raw, params, seen, received):
    if received.utcoffset() is None:
        raise ValueError("Fiscal receipt lacks a timezone")
    receipt_day = received.astimezone(timezone.utc).date()
    reader = csv.DictReader(StringIO(raw.decode("utf-8-sig")))
    if tuple(reader.fieldnames or ()) != FIELDS:
        raise ValueError("Unexpected provider fiscal columns")
    result = []
    for row in reader:
        if None in row or any(v is None for v in row.values()):
            raise ValueError("Malformed fiscal CSV field")
        key = (row["ticker"], row["dimension"], row["date"], row["reportperiod"])
        if (not key[0] or key[1] != params["dimension"] or not params["from"] <= key[2] <= params["to"]
                or date.fromisoformat(key[3]) > date.fromisoformat(key[2]) or key in seen):
            raise ValueError(f"Unexpected or repeated fiscal key: {key}")
        updated = row["lastupdated"]
        if updated:
            try:
                updated_day = date.fromisoformat(updated)
            except ValueError:
                raise ValueError(f"Invalid fiscal update date for {key}") from None
            if updated_day.isoformat() != updated:
                raise ValueError(f"Invalid fiscal update date for {key}")
            if updated_day > receipt_day:
                raise ValueError(f"Fiscal update date is later than the UTC receipt date for {key}")
        seen.add(key)
        result.append(row)
    if len(result) >= PAGE_LIMIT:
        raise ValueError("A fiscal date window reached the provider limit. Split that window to preserve all versions")
    return result


def fiscal_checkpoint_path(output):
    return output.parent / f".{output.name}.fiscal-checkpoint"


def window_name(params):
    return f"{params['dimension']}-{params['from']}"


def read_page(folder, params, page, seen):
    name = window_name(params) + ".csv"
    raw = (folder / name).read_bytes()
    if (page["query"] != params or page["file"] != name
            or len(raw) != page["bytes"] or sha256(raw).hexdigest() != page["sha256"]):
        raise ValueError(f"Fiscal response was changed: {name}")
    received = datetime.fromisoformat(page["received_at_utc"])
    rows = parse(raw, params, seen, received)
    if page["rows"] != len(rows):
        raise ValueError(f"Fiscal receipt count differs: {name}")
    return rows


def save_window(params, destination, key, plan, *, diagnostic_late=False):
    raw, requested, received = fetch(params, key)
    if received > datetime.fromisoformat(plan["decision_cutoff_utc"]) and not diagnostic_late:
        raise FiscalWindowElapsed(f"The fiscal response for {window_name(params)} arrived after the cutoff")
    rows = parse(raw, params, set(), received)
    require_external_output(OUT, destination)
    with TemporaryDirectory(dir=destination.parent, prefix=".fiscal-window-") as temporary:
        stage = Path(temporary) / "window"
        stage.mkdir()
        file = stage / (window_name(params) + ".csv")
        write_checkpoint(file, raw)
        page = {
            "query": params, "file": file.name, "rows": len(rows), "bytes": len(raw),
            "sha256": sha(file), "requested_at_utc": requested.isoformat(), "received_at_utc": received.isoformat(),
        }
        classify_fiscal(plan, [page])
        write_checkpoint(stage / "PAGE.json", (json.dumps(page, ensure_ascii=False) + "\n").encode())
        require_external_output(OUT, destination)
        stage.rename(destination)


def finalize_capture(month, output, checkpoint, plan, diagnostic_late):
    with TemporaryDirectory(dir=output.parent, prefix=".monthly-fiscal-") as temporary:
        folder = Path(temporary) / "capture"
        folder.mkdir()
        pages, seen = [], set()
        for params in queries(plan):
            source = checkpoint / window_name(params)
            page = json.loads((source / "PAGE.json").read_text())
            read_page(source, params, page, seen)
            os.link(source / page["file"], folder / page["file"])
            pages.append(page)
        if not seen:
            raise ValueError("No fiscal inputs were returned")
        status = classify_fiscal(plan, pages)
        if status == "DIAGNOSTIC_RECEIVED_AFTER_CUTOFF" and not diagnostic_late:
            raise FiscalWindowElapsed("A fiscal response arrived after the cutoff; preserve it for diagnostics only")
        receipt = {
            "plan": plan, "endpoint": ENDPOINT, "fields": FIELDS, "outcomes_read": False,
            "status": status, "fiscal_pages": pages, "rows": len(seen),
        }
        (folder / "RECEIPT.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        _, result = read_capture(month, folder)
        require_external_output(OUT, output)
        folder.rename(output)
        return result


def capture(month, output, *, diagnostic_late=False):
    require_external_output(OUT, output)
    plan = capture_plan(month)
    current = now()
    cutoff = datetime.fromisoformat(plan["decision_cutoff_utc"])
    if current < datetime.fromisoformat(plan["month_end_close_utc"]):
        raise ValueError("The month-end market session has not closed")
    refresh = scheduled_refresh(plan)
    if current < refresh:
        raise FiscalRefreshPending(refresh)
    output = output.resolve()
    checkpoint = fiscal_checkpoint_path(output)
    if current > cutoff and not diagnostic_late and not checkpoint.exists():
        raise FiscalWindowElapsed("The decision cutoff passed before fiscal capture")
    output.parent.mkdir(parents=True, exist_ok=True)
    with external_output_lock(output.parent / f".{output.name}.fiscal.lock"):
        if output.exists():
            raise FileExistsError(f"Fiscal capture already exists at {output}")
        require_external_output(OUT, checkpoint)
        contract = {"plan": plan, "endpoint": ENDPOINT, "fields": list(FIELDS), "queries": list(queries(plan))}
        if not checkpoint.exists():
            with TemporaryDirectory(dir=output.parent, prefix=".fiscal-checkpoint-") as temporary:
                stage = Path(temporary) / "checkpoint"
                stage.mkdir()
                write_checkpoint(stage / "INTENT.json", (json.dumps(contract, ensure_ascii=False) + "\n").encode())
                stage.rename(checkpoint)
        elif json.loads((checkpoint / "INTENT.json").read_text()) != contract:
            raise ValueError("Fiscal checkpoint belongs to a different capture plan")
        key = None
        seen = set()
        pending = {}
        for params in queries(plan):
            destination = checkpoint / window_name(params)
            if destination.exists():
                page = json.loads((destination / "PAGE.json").read_text())
                read_page(destination, params, page, seen)
                if classify_fiscal(plan, [page]) == "DIAGNOSTIC_RECEIVED_AFTER_CUTOFF" and not diagnostic_late:
                    raise FiscalWindowElapsed("Fiscal checkpoint contains a late response")
                continue
            if now() > cutoff and not diagnostic_late:
                raise FiscalWindowElapsed(f"The cutoff passed before fiscal window {window_name(params)} was captured")
            if key is None:
                key = (Path.home() / ".config/quant-research/sharadar.key").read_text().strip()
                if not key:
                    raise ValueError("Sharadar credential is empty")
            try:
                save_window(params, destination, key, plan, diagnostic_late=diagnostic_late)
            except FiscalRequestTemporary as exc:
                pending[window_name(params)] = str(exc)
        if pending:
            if now() > cutoff and not diagnostic_late:
                raise FiscalWindowElapsed("The cutoff passed with missing fiscal windows: " + ", ".join(pending))
            raise FiscalWindowsPending(pending)
        result = finalize_capture(month, output, checkpoint, plan, diagnostic_late)
        require_external_output(OUT, checkpoint)
        rmtree(checkpoint)
        return result


def read_capture(month, folder):
    require_external_output(OUT, folder)
    plan = capture_plan(month)
    receipt_bytes = (folder / "RECEIPT.json").read_bytes()
    receipt = json.loads(receipt_bytes)
    pages = receipt["fiscal_pages"]
    if (receipt["plan"] != plan or receipt["endpoint"] != ENDPOINT or tuple(receipt["fields"]) != FIELDS
            or receipt["status"] != classify_fiscal(plan, pages) or receipt["outcomes_read"] is not False
            or [p["query"] for p in pages] != list(queries(plan))):
        raise ValueError("Fiscal receipt differs from the frozen capture plan")
    indexed, seen = defaultdict(lambda: defaultdict(list)), set()
    for page in pages:
        params = page["query"]
        for row in read_page(folder, params, page, seen):
            indexed[row["ticker"]][(row["dimension"], row["reportperiod"], row["date"])].append(row)
    if len(seen) != receipt["rows"] or not seen:
        raise ValueError("Fiscal receipt row count differs")
    return indexed, {
        "month": month, "status": receipt["status"], "decision_cutoff_utc": plan["decision_cutoff_utc"],
        "receipt_sha256": sha256(receipt_bytes).hexdigest(), "rows": len(seen), "pages": len(pages),
        "last_received_at_utc": max(p["received_at_utc"] for p in pages), "outcomes_read": False,
    }


def sec_supplement(directory, manifest, cutoff):
    if directory is None:
        return {}, None
    path = directory / "RECEIPT.json"
    digest = sha(path)
    if manifest.get("month_end_originals_sha256") != digest:
        raise ValueError("The reviewed monthly panel does not bind to the SEC supplement")
    updates = defaultdict(dict)
    for entry in json.loads(path.read_text()).values():
        accepted = datetime.fromisoformat(entry["accepted_utc"])
        if accepted > cutoff:
            continue
        cik = str(entry["cik"]).zfill(10)
        checked_text(directory, entry, cutoff, cik)
        updates[cik][entry["accession"]] = (entry["form"], entry["report_period"], entry["filed_date"], accepted)
    return updates, digest


def fiscal_identity_master(panel, manifest, securities, *, on_time):
    expected = manifest.get("issuer_mapping_sha256")
    if expected is None:
        if on_time and manifest.get("source_receipt_sha256"):
            raise ValueError("Timely fiscal inputs require the archived SEC identity snapshot")
        with Path(INPUTS["datasets"]["security_master"]).open(newline="") as stream:
            return {row["security_id"]: row for row in csv.DictReader(stream)}

    identity, receipt = (panel.with_name(name) for name in ("身份映射.csv", "原件回执.json"))
    require_external_output(OUT, identity, receipt)
    identity_bytes, receipt_bytes = identity.read_bytes(), receipt.read_bytes()
    if (sha256(identity_bytes).hexdigest() != expected
            or sha256(receipt_bytes).hexdigest() != manifest.get("source_receipt_sha256")
            or json.loads(receipt_bytes)["issuer_mapping_sha256"] != expected):
        raise ValueError("Archived fiscal identity does not match the SEC receipts")
    rows = list(csv.DictReader(StringIO(identity_bytes.decode("utf-8-sig"), newline="")))
    if len(rows) != len(securities) or {row["security_id"] for row in rows} != securities:
        raise ValueError("Archived fiscal identity does not cover the reviewed securities")
    return {
        row["security_id"]: {"ticker": row["ticker"], "current_company_cik_candidate": row["cik"],
                             "currency": row["currency"]}
        for row in rows
    }


def bind(month, folder, panel, submissions, supplement=None, *, destination=None):
    """Compare captured ARQ/ARY ratios to the reviewed public ratios on the dated pool."""
    indexed, capture_evidence = read_capture(month, folder)
    source, manifest = read_panel(panel, month)
    reviewed_submissions = manifest.get("reviewed_sec_submissions_sha256")
    if reviewed_submissions and reviewed_submissions != sha(submissions):
        raise ValueError("SEC submissions do not match the reviewed panel")
    scopes, scope_digest = {}, manifest.get("reviewed_amendments_sha256")
    if scope_digest:
        bundle = panel.parent / BUNDLE
        if sha(bundle) != scope_digest:
            raise ValueError("SEC reviewed amendment archive does not match the panel")
        scopes = read_scopes(bundle)
    plan = capture_plan(month)
    if (len(source) != 400 or len({r["security_id"] for r in source}) != 400
            or manifest["frozen_rule_sha256"] != plan["rule_sha256"] or manifest["outcomes_read"] is not False
            or any(r["month_end"] != plan["month_end"] or datetime.fromisoformat(r["cutoff_utc"]) !=
                   datetime.fromisoformat(plan["decision_cutoff_utc"]) for r in source)):
        raise ValueError("The dated public input panel does not match the frozen fiscal capture")
    cutoff = datetime.fromisoformat(plan["decision_cutoff_utc"])
    supplemental_filings, supplemental_sha = sec_supplement(supplement, manifest, cutoff)
    clock = capture_evidence["last_received_at_utc"]
    vendor_received = datetime.fromisoformat(clock)
    on_time = capture_evidence["status"] == "RECEIVED_BY_DECISION_CUTOFF"
    master = fiscal_identity_master(panel, manifest, {row["security_id"] for row in source}, on_time=on_time)
    counts, records = Counter(), []
    with ZipFile(submissions) as index:
        for row in source:
            cik = row["issuer_cik_candidate"]
            meta = master.get(row["security_id"])
            try:
                filings = sec_filings(index, cik.zfill(10), str(int(month[:4]) - 2), month[:4]) if cik.isdigit() and int(cik) else {}
            except KeyError:
                filings = {}
            for accession, entry in supplemental_filings.get(cik.zfill(10), {}).items():
                if accession in filings and filings[accession] != entry:
                    raise ValueError(f"The SEC catalog differs from the verified supplement: {accession}")
                filings[accession] = entry
            filings = financial_filings(filings, cik.zfill(10), row["ticker"], scopes, cutoff)
            status, candidate, refs = issuer_candidate(row, meta, indexed.get(meta["ticker"], {}) if meta else {}, filings)
            public = number(row.get("fiscal_ratio"))
            proof = set(row.get("sec_accessions", "").split("|"))
            bound_keys = {r[0] for r in refs}
            agrees = candidate is not None and public is not None and candidate == public and bound_keys <= proof
            if agrees:
                comparison = "SAME_REVIEWED_VALUE_AND_VERSION"
            elif candidate is None:
                comparison = "NO_USABLE_VENDOR_VALUE"
            elif public is None:
                comparison = "NO_REVIEWED_PUBLIC_VALUE"
            elif candidate != public:
                comparison = "REVIEWED_PUBLIC_VALUE_DIFFERS"
            else:
                comparison = "REVIEWED_SEC_VERSION_DIFFERS"
            available_at = None
            clock_status = "UNVERIFIED"
            if agrees:
                public_clock = row.get("sec_originals_received_utc")
                if public_clock:
                    public_received = datetime.fromisoformat(public_clock)
                    if public_received.utcoffset() is None:
                        raise ValueError("Public fiscal receipt time requires a timezone")
                    available_at = max(vendor_received, public_received)
                if not on_time or (available_at is not None and available_at > cutoff):
                    clock_status = "MATCH_RECEIVED_LATE"
                elif available_at is None:
                    clock_status = "MATCH_PUBLIC_RECEIPT_UNVERIFIED"
                else:
                    clock_status = "VERIFIED_ARCHIVE"
            counts["public_values_matched"] += agrees
            counts["matches_received_before_cutoff"] += clock_status == "VERIFIED_ARCHIVE"
            counts[comparison] += 1
            counts[status] += 1
            records.append({
                "month": month, "security_id": row["security_id"], "ticker": row["ticker"],
                "vendor_filing_match": status, "vendor_ratio": candidate, "reviewed_public_ratio": public,
                "public_match": agrees, "public_comparison": comparison, "sec_accessions": "|".join(sorted(bound_keys)),
                "capture_received_utc": clock,
                "gp_actual_available_utc": available_at.astimezone(timezone.utc).isoformat()
                if clock_status == "VERIFIED_ARCHIVE" else "",
                "gp_clock_status": clock_status,
            })
    destination = folder if destination is None else destination
    require_external_output(OUT, destination)
    with TemporaryDirectory(dir=destination, prefix=".fiscal-bind-") as temp:
        table = Path(temp) / "财报接入核验.csv"
        summary = table.with_suffix(".json")
        write_csv(table, records)
        report = {
            **capture_evidence, "panel_sha256": sha(panel), "submissions_sha256": sha(submissions),
            "sec_supplement_sha256": supplemental_sha,
            "dated_roster": len(records), "counts": dict(sorted(counts.items())), "evidence_sha256": sha(table),
        }
        if scope_digest:
            report["reviewed_amendments_sha256"] = scope_digest
        summary.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT, destination)
        table.replace(destination / table.name)
        summary.replace(destination / summary.name)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("capture", "verify", "bind"))
    parser.add_argument("--month", required=True)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--panel", type=Path, help="Reviewed monthly feature panel for bind")
    parser.add_argument("--submissions", type=Path, default=RAW / "submissions.zip")
    parser.add_argument("--sec-supplement", type=Path, help="Original SEC filing supplement already bound to the panel")
    parser.add_argument("--diagnostic-late", action="store_true")
    args = parser.parse_args()
    if args.action == "capture":
        result = capture(args.month, args.directory, diagnostic_late=args.diagnostic_late)
    elif args.action == "verify":
        _, result = read_capture(args.month, args.directory)
    else:
        if args.panel is None:
            parser.error("bind requires --panel")
        result = bind(args.month, args.directory, args.panel, args.submissions, args.sec_supplement)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
