"""Collect two public SEC responses and compare their selected facts with EdgarTools."""

import fcntl
from time import sleep
from urllib import error, request

from edgar.entity.parser import EntityFactsParser

from domains.research_integrations.edgar_source import ISSUERS, source_result, source_urls


MAX_BYTES = 12 * 1024 * 1024


class NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def filings(_root, params, work):
    opener = request.build_opener(NoRedirect())
    urls = source_urls(ISSUERS[params.get("symbol", "MARA")])
    with (work.parent / ".sec-request.lock").open("ab") as lease:
        fcntl.flock(lease, fcntl.LOCK_EX)
        for name, url in urls.items():
            req = request.Request(url, headers={
                "User-Agent": "Investment OS company filing research (SEC reading client)",
                "Accept": "application/json",
            })
            try:
                with opener.open(req, timeout=15) as response:
                    raw = response.read(MAX_BYTES + 1)
                if len(raw) > MAX_BYTES:
                    raise ValueError("SEC_RESPONSE_TOO_LARGE")
                (work / f"{name}.json").write_bytes(raw)
            except error.HTTPError as exc:
                raise RuntimeError(f"SEC_HTTP_{exc.code}") from exc
            except (error.URLError, TimeoutError) as exc:
                raise RuntimeError("SEC_SOURCE_UNREACHABLE") from exc
            finally:
                sleep(.15)

    result, companyfacts = source_result(work, params)
    parsed = EntityFactsParser.parse_company_facts(companyfacts)
    if parsed is None:
        raise ValueError("EDGARTOOLS_COMPANY_FACTS_UNAVAILABLE")
    parsed_values = {(fact.accession, fact.concept, fact.period_start.isoformat() if fact.period_start else None,
                      fact.period_end.isoformat(), fact.unit, fact.value)
                     for fact in parsed if fact.period_end and fact.unit == "USD"}
    annual_facts = (result["annual_cash_flow"] or {}).get("facts", [])
    for fact in [*result["balance_sheet"], *annual_facts]:
        key = (fact["accession"], "us-gaap:" + fact["concept"], fact.get("period_start"), fact["period_end"],
               fact["unit"], fact["value"])
        if key not in parsed_values:
            reason = "EDGARTOOLS_ANNUAL_CASH_FLOW_MISMATCH" if fact.get("period_start") else "EDGARTOOLS_BALANCE_VALUE_MISMATCH"
            raise ValueError(reason)
    return result
