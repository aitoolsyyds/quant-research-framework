"""Read HTML and JSON over the original local HTTP routes, twice after independent starts."""
from contextlib import contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import re
import select
import subprocess
import sys
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener

sys.path.insert(0, str(Path(__file__).resolve().parent))
from prepare import DOMAIN, ENGINE, HERE, need, pin


PAGE = "/apps/web/research-history"
API = "/api/research-history/combined"
OLD = "factor-cost-comparison"
LATER = "later-factor-cost-comparison"
OPENER = build_opener(ProxyHandler({}))


def section(body, identifier):
    matched = re.search(r'<section class="card history-card" aria-labelledby="' + identifier + r'">.*?</section>', body, re.S)
    return None if matched is None else matched.group()


def get(base, route, **filters):
    url = base + route + ("?" + urlencode(filters) if filters else "")
    with OPENER.open(url, timeout=12) as response:
        text = response.read().decode("utf-8")
        need(response.status == 200 and response.headers.get("Cache-Control") == "no-store", "ORIGINAL_HTTP_ROUTE_CHANGED")
        return {"url": url, "http_status": response.status, "bytes": len(text.encode()), "sha": sha256(text.encode()).hexdigest()}, text


@contextmanager
def server(out, mode, slot):
    argv = [sys.executable, "-I", "-B", "-u", str(HERE / "serve_private.py"), mode, str(out / "state")]
    with (out / (slot + ".stderr")).open("x+") as err:
        proc = subprocess.Popen(argv, cwd=ENGINE, stdout=subprocess.PIPE, stderr=err, text=True)
        try:
            ready, _, _ = select.select([proc.stdout], [], [], 15)
            started = proc.stdout.readline() if ready else ""
            root = re.fullmatch(r"Investment OS: (http://127\.0\.0\.1:[0-9]+)/apps/web/\n", started)
            if not root:
                err.seek(0)
                raise ValueError("NATIVE_PORTAL_NOT_READY:" + err.read())
            yield root[1], {"pid": proc.pid, "argv": argv, "startup": started.strip()}
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=8)
            proc.stdout.close()


def prove(out):
    recorded = json.loads((HERE / "PUBLICATION.json").read_bytes())
    at = datetime.fromisoformat(recorded["recorded_at"])
    cutoffs = {"one_microsecond_before": (at - timedelta(microseconds=1)).isoformat(),
               "first_visible": at.isoformat(), "one_microsecond_after": (at + timedelta(microseconds=1)).isoformat()}
    relative = {"strategy": "combined"}
    prior, added, process = {}, {}, {}
    material = [DOMAIN / "data.py", DOMAIN / "page.py", ENGINE / "serve.py", HERE / "PUBLICATION.json",
                HERE / "data.py", HERE / "page.py", HERE / "PORTAL_WAVE20_LATER.patch",
                Path(recorded["result"]["path"]), Path(recorded["choice"]["path"])]
    hashes = {str(path): pin(path) for path in material}
    with server(out, "baseline", "baseline") as (base, owner):
        process["baseline"] = owner
        for label, clock in cutoffs.items():
            evidence, body = get(base, PAGE, **relative, decision_at=clock)
            need(section(body, OLD) is not None and section(body, LATER) is None, "CANONICAL_PREVIOUS_TWO_WINDOW_BASELINE_CHANGED")
            prior[label] = {"http": evidence, "body": body, "card": section(body, OLD)}
        old_api, old_json = get(base, API, decision_at=at.isoformat())
        old_archive, old_archive_html = get(base, PAGE, **relative, window="2018-03-to-06", decision_at=at.isoformat())

    with server(out, "candidate", "candidate") as (base, owner):
        process["candidate"] = owner
        for label, clock in cutoffs.items():
            evidence, body = get(base, PAGE, **relative, decision_at=clock)
            old, new = section(body, OLD), section(body, LATER)
            need(old == prior[label]["card"] and body.replace(new or "", "", 1) == prior[label]["body"],
                 "LEGACY_TWO_WINDOWS_OR_OTHER_DOM_CHANGED")
            need((new is None) == (label == "one_microsecond_before"), "NEW_CARD_FIRST_VISIBLE_CLOCK_MISMATCH")
            added[label] = {"http": evidence, "card_visible": new is not None,
                            "card_sha256": sha256(new.encode()).hexdigest() if new else None,
                            "older_card_sha256": sha256(old.encode()).hexdigest()}
            if label == "first_visible":
                required = ("后续窗口扣费对照", "2021-09-01 至 2021-12-01", "原冻结策略", "共同评分",
                            "-21.37%", "-30.32%", "-21.82%", "-26.58%", "未能重放", "TLGT",
                            "4.757 个百分点", "61 / 3041", "67 / 3084", "67 / 3125", "同池等权收益暂不可用", "SPY +2.12%")
                need(all(term in new for term in required) and new.count("<tr>") == 6, "NEW_CARD_SCOPE_OR_VALUES_NOT_RENDERED")
                (out / "first_visible_card.html").write_text(new)
        new_api, new_json = get(base, API, decision_at=at.isoformat())
        new_archive, new_archive_html = get(base, PAGE, **relative, window="2018-03-to-06", decision_at=at.isoformat())
        need(json.loads(old_json) == json.loads(new_json) and old_archive_html == new_archive_html,
             "EXISTING_NATIVE_JSON_OR_ALTERNATE_ARCHIVE_CHANGED")
        candidate_first = get(base, PAGE, **relative, decision_at=at.isoformat())[1]

    with server(out, "candidate", "reopened") as (base, owner):
        process["reopened"] = owner
        queried, body = get(base, PAGE, **relative, decision_at=at.isoformat())
        need(body == candidate_first and section(body, LATER) == (out / "first_visible_card.html").read_text(),
             "LATER_CARD_DID_NOT_REOPEN_SAME_BYTES")
    need(process["candidate"]["pid"] != process["reopened"]["pid"] and
         all(pin(Path(path)) == ref for path, ref in hashes.items()), "ACTUAL_REOPEN_OR_CANONICAL_UNCHANGED_EVIDENCE_FAILED")
    return {"status": "NATIVE_PORTAL_WAVE20_LATER_CARD_FIRST_VISIBILITY_AND_REOPEN_PASSED",
            "cutoffs": cutoffs, "old_cards_exact_after_projection_removed": True,
            "old_two_windows_preserved": True, "older_alternate_archive_equal": True,
            "old_native_json_equal": True, "target_route": PAGE, "processes": process,
            "canonical_unchanged": hashes, "boundary_http": added, "reopened_http": queried,
            "baseline_04_json": old_api, "candidate_04_json": new_api, "baseline_other_window": old_archive,
            "candidate_other_window": new_archive, "private_display": pin(out / "first_visible_card.html"),
            "outbound_requests": 0, "canonical_writes": 0}


if __name__ == "__main__":
    name, = sys.argv[1:]
    need(re.fullmatch(r"run-[A-Za-z0-9_-]+", name), "NEW_PRIVATE_REPLAY_LABEL_REQUIRED")
    out = HERE / name
    out.mkdir()
    result = out / "RESULT.json"
    result.write_text(json.dumps(prove(out), ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(pin(result), ensure_ascii=False))
