"""Exercise the original app with already adopted 03 and 04 states in a new mirror."""
from contextlib import closing
from difflib import unified_diff
from html.parser import HTMLParser
import json
from pathlib import Path
import shutil
import sqlite3
import sys
from urllib.parse import urlencode, urlsplit

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "wave18"), str(HERE.parent / "wave19")]
from verify_risk_flow import CLIENT, HISTORY_API, Run, SETTINGS, body_hash, dump, read, source_files, file_hash, previous_tick
from verify_combined import EXTRA_INPUTS, EXEC, PROJECT, CONTROL

DOMAIN = Path("05_数据与运行支撑/Investment_OS_2.0/domains/historical_performance")
W19 = PROJECT / EXEC / "wave19/moderator_canonical"
FIXED_PAGE = "/apps/web/research-history"
MANAGED_PAGE = "/apps/web/admitted-research-history"


class Links(HTMLParser):
    def __init__(self, markup):
        super().__init__()
        self.urls = []
        self.inputs = {}
        self.actions = []
        self.feed(markup)

    def handle_starttag(self, tag, pairs):
        fields = dict(pairs)
        if tag == "a" and "href" in fields:
            self.urls.append(fields["href"])
        if tag == "input" and "name" in fields:
            self.inputs[fields["name"]] = fields.get("value")
        if tag == "form":
            self.actions.append(fields["action"])


def html(run, label, path, query=None):
    resource = path + ("?" + urlencode(query) if query else "")
    with CLIENT.open(run.api + resource, timeout=8) as response:
        run.http.append({"label": label, "port": urlsplit(run.api).port, "path": resource,
                         "method": "GET", "status": response.status})
        run.check(label + " original HTML opens", response.status == 200 and response.headers.get_content_type() == "text/html")
        return response.read().decode()


def manifest_paths():
    inputs = read(PROJECT / DOMAIN / "sources.json")
    for window in read(PROJECT / DOMAIN / "windows.json").values():
        inputs += window["sources"]
    return [CONTROL / row["directory"] / filename for row in inputs for filename in ("history.sqlite3", "portal_receipt.json")]


def reseal(path, kind, key, change):
    with closing(sqlite3.connect(path)) as db, db:
        raw, = db.execute("SELECT body FROM portal_records WHERE kind=? AND id=?", (kind, key)).fetchone()
        value = change(json.loads(raw))
        db.execute("UPDATE portal_records SET body=?,digest=? WHERE kind=? AND id=?",
                   (json.dumps(value, sort_keys=True, separators=(",", ":")), body_hash(value), kind, key))


def create_patch():
    chunks = [
        ((HERE / "baseline/admitted_routes.py").read_text().splitlines(keepends=True),
         (HERE / "candidate/admitted_routes.py").read_text().splitlines(keepends=True),
         f"a/{DOMAIN / 'admitted_routes.py'}", f"b/{DOMAIN / 'admitted_routes.py'}"),
        ([], (HERE / "candidate/combined_admitted.py").read_text().splitlines(keepends=True),
         "/dev/null", f"b/{DOMAIN / 'combined_admitted.py'}"),
    ]
    (HERE / "04_combined_history_read.patch").write_text("".join("".join(unified_diff(*chunk)) for chunk in chunks))


def tests(out, *, canonical=False, with_cash=False):
    out.mkdir()
    run = Run(out)
    check = run.check
    frozen = {path: file_hash(PROJECT / path) for path in dict.fromkeys([*source_files(), *EXTRA_INPUTS, *manifest_paths()])}
    for path in frozen:
        dest = run.mirror / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(PROJECT / path, dest)
    baseline = HERE / "baseline/admitted_routes.py"
    if canonical:
        check("canonical Portal includes the reviewed read-only combined adapter",
              file_hash(HERE / "candidate/combined_admitted.py") == frozen[DOMAIN / "combined_admitted.py"])
    else:
        check("baseline matches original canonical route before patch", file_hash(baseline) == frozen[DOMAIN / "admitted_routes.py"])
    state = out / "state"
    state.mkdir()
    db_names = ("policies.sqlite3", "combined_2018_history.sqlite3")
    sources = [W19 / "state" / name for name in db_names] + [
        W19 / "canonical_publish.log", W19 / "canonical_second_publish.log", W19 / "verification.json"]
    seals = {path: file_hash(path) for path in sources}
    for name in db_names:
        shutil.copyfile(W19 / "state" / name, state / name)
    originals = [read(W19 / name) for name in ("canonical_publish.log", "canonical_second_publish.log")]
    by_nav = sorted(originals, key=lambda row: row["history"]["performance"]["closing_nav"], reverse=True)
    default, changed = by_nav
    default_id = default["publication"]["run_id"].removeprefix("history-combined-")
    changed_id = changed["publication"]["run_id"].removeprefix("history-combined-")
    default_time = default["publication"]["feedback_available_at"]
    changed_time = changed["publication"]["feedback_available_at"]
    check("tests use actual controller-adopted 2018 publications",
          default["history"]["performance"]["closing_nav"] == "2021.52"
          and changed["history"]["performance"]["closing_nav"] == "1797.83" and default_time < changed_time)

    with run.serve("original_portal_control", state):
        run.activate("real_single_value", {**SETTINGS, "risk_preference": "wave20 isolated verification"})
        choice = run.native("single_native_start", "start", "--capital", "1000.00")["admission"]
        single_id = choice["run_id"]
        single_published = run.publish("single_original_04_publish", single_id, 7)
        single_time = single_published["publication"]["feedback_available_at"]
        single_fixture = run.request("baseline_single_original_api", HISTORY_API + single_id, query={"decision_at": single_time})
        fixed = run.request("baseline_fixed_2018", "/api/research-history/combined",
                            query={"window": "2018-03-to-06", "decision_at": single_time})
        old_default = run.request("baseline_fixed_2021_default", "/api/research-history/combined", query={"decision_at": single_time})
        check("fixed archives are independently visible", fixed["report"]["closing_nav"] == "2021.52"
              and old_default["report"]["report_id"] != fixed["report"]["report_id"])
        run.request("unpatched_original_api_unaware_of_combined", HISTORY_API + default_id, expected=404)

    if not canonical:
        patch = HERE / "04_combined_history_read.patch"
        run.cmd("patch_check", ["patch", "-p1", "-f", "--dry-run", "-i", patch], cwd=run.mirror, is_json=False)
        run.cmd("patch_into_mirror", ["patch", "-p1", "-f", "-i", patch], cwd=run.mirror, is_json=False)
        for name in ("admitted_routes.py", "combined_admitted.py"):
            check(name + " candidate matches patched mirror bytes",
                  file_hash(run.mirror / DOMAIN / name) == file_hash(HERE / "candidate" / name))
    if with_cash:
        cash_path = Path("05_数据与运行支撑/Investment_OS_2.0/domains/user_config/combined_replay.py")
        if file_hash(run.mirror / cash_path) != file_hash(HERE / "candidate/combined_replay.py"):
            run.cmd("apply_independent_cash_patch",
                    ["patch", "-p1", "-f", "-i", HERE / "03_strategy_cash_refusal.patch"], cwd=run.mirror, is_json=False)
        check("combined readback ran with the separate 03 cash candidate",
              file_hash(run.mirror / cash_path) == file_hash(HERE / "candidate/combined_replay.py"))
    read_only = {name: file_hash(state / name) for name in (*db_names, "admitted_history.sqlite3")}
    with run.serve("patched_original_portal", state):
        default_landing = html(run, "single_remains_default", MANAGED_PAGE)
        landing = Links(default_landing)
        check("normal single history keeps single result and explicit links for both 2018 paths",
              single_id in default_landing and default_id not in default_landing and changed_id not in default_landing
              and MANAGED_PAGE + "?kind=combined" in landing.urls
              and FIXED_PAGE + "?window=2018-03-to-06&strategy=combined" in landing.urls)
        mixed = html(run, "user_follows_policy_combined_tab", MANAGED_PAGE, {"kind": "combined"})
        nav = Links(mixed)
        selected = [href for href in nav.urls if changed_id in href]
        check("combined choice shows both real runs and leaves single results out of this list",
              len(selected) == 1 and default_id in mixed and changed_id in mixed and single_id not in mixed
              and "2021.52 USD" in mixed and "1797.83 USD" in mixed)
        detail = html(run, "user_follows_exact_combined_run_link", selected[0])
        check("run detail displays both strategy allocations, effective policy, report, fee and navigation",
              all(text in detail for text in ("策略拆分", "Mom12m", "AssetGrowth", "6.39", "1797.83",
                  changed["source_binding"]["policy_id"], changed["publication"]["report_id"]))
              and Links(detail).inputs.get("kind") == "combined" and MANAGED_PAGE in Links(detail).actions)
        before = run.request("one_microsecond_before_both_combined_runs", HISTORY_API + default_id,
                             query={"kind": "combined", "decision_at": previous_tick(default_time)})
        check("first combined report was hidden through the last preceding microsecond",
              before["status"] == "not_yet_available" and "report" not in before and "source_binding" not in before)
        before_list = html(run, "before_second_report_choice", MANAGED_PAGE,
                           {"kind": "combined", "decision_at": previous_tick(changed_time)})
        check("list hides second run until its own earliest read time", default_id in before_list and changed_id not in before_list)
        keep = {}
        for key, run_id, stamp, original in (("baseline", default_id, default_time, default),
                                             ("nondefault", changed_id, changed_time, changed)):
            response = run.request(key + "_exact_first_visibility", HISTORY_API + run_id,
                                   query={"kind": "combined", "decision_at": stamp})
            check(key + " original policy, 04 book and report match",
                  response["status"] == "available" and response["run"]["source_run_id"] == run_id
                  and response["source_binding"] == original["source_binding"]
                  and response["report"] == original["history"]["performance"]
                  and response["feedback"]["available_at"] == stamp
                  and response["run"]["source_ledger_id"] == original["history"]["original_ledger"]["events"][-1]["ledger_id"]
                  and len(response["strategy_split"]) == 2)
            keep[key] = response
        no_registration = run.request("fixed_cutoff_2018_is_still_unavailable", HISTORY_API + changed_id,
                                      query={"kind": "combined", "decision_at": "2018-06-01T13:30:00Z"})
        check("historical date has neither registration nor report in policy view",
              set(no_registration) == {"status", "decision_at"} and no_registration["status"] == "not_yet_available")
        run.request("single_run_is_not_combined", HISTORY_API + single_id, query={"kind": "combined"}, expected=404)
        run.request("combined_run_is_not_default_single", HISTORY_API + default_id, expected=404)
        run.request("wrong_history_kind_rejected", HISTORY_API + default_id, query={"kind": "invalid"}, expected=400)
        check("exact earlier positive single response stays the same",
              run.request("original_single_api_compatibility", HISTORY_API + single_id,
                          query={"decision_at": single_time}) == single_fixture)
        check("both fixed official historical APIs stay byte-equivalent semantically",
              run.request("original_2018_api_compatibility", "/api/research-history/combined",
                          query={"window": "2018-03-to-06", "decision_at": single_time}) == fixed
              and run.request("original_2021_api_compatibility", "/api/research-history/combined",
                              query={"decision_at": single_time}) == old_default)
    with run.serve("patched_original_portal_reopen", state):
        check("actual service reopen has identical persistent 04 result",
              run.request("read_nondefault_after_process_restart", HISTORY_API + changed_id,
                          query={"kind": "combined", "decision_at": changed_time}) == keep["nondefault"])
    check("view and reopen left both managed archives and the policy store byte-identical",
          all(file_hash(state / name) == digest for name, digest in read_only.items()))

    for attack in ("cross_policy", "wrong_normalization"):
        edited = out / ("isolated_" + attack)
        edited.mkdir()
        for name in db_names:
            shutil.copyfile(state / name, edited / name)
        history_db = edited / db_names[1]
        display_run = changed["publication"]["run_id"]
        if attack == "cross_policy":
            reseal(history_db, "source_binding", display_run, lambda entry: default["source_binding"])
        else:
            report_id = changed["publication"]["report_id"]
            reseal(history_db, "report", report_id,
                   lambda entry: {**entry, "ledger_snapshot": default["history"]["normalized_ledger"]})
        altered = file_hash(history_db)
        with run.serve(attack + "_resealed_store", edited):
            check(attack + " structurally valid but cross-bound evidence is not visible",
                  run.request(attack + "_read_refuses", HISTORY_API + changed_id, expected=409,
                              query={"kind": "combined", "decision_at": changed_time})["error"] ==
                  "ADMITTED_HISTORY_BINDING_INVALID")
        check(attack + " application did not rewrite mismatched archive", file_hash(history_db) == altered)

    check("original packages and accepted databases all preserved",
          all(file_hash(PROJECT / path) == digest for path, digest in frozen.items()) and
          all(file_hash(path) == digest for path, digest in seals.items()))
    dump(out / "verification.json", {"status": "PASS", "checks": run.checks, "commands": run.evidence, "http": run.http,
                                    "input_seals": {str(PROJECT / path): digest for path,digest in frozen.items()} |
                                                   {str(path): digest for path,digest in seals.items()},
                                    "managed": keep, "single": single_fixture, "fixed_2018": fixed, "fixed_2021": old_default,
                                    "read_only_db_sha256": read_only, "negative_cases": ["cross_policy", "wrong_normalization"]})
    (out / "normal_list.html").write_text(default_landing)
    (out / "combined_list.html").write_text(mixed)
    (out / "combined_detail.html").write_text(detail)
    print(f"PASS {len(run.checks)} checks, {len(run.evidence)} subprocesses, {len(run.http)} local HTTP")


if __name__ == "__main__":
    if sys.argv[1] == "--build-patch":
        create_patch()
    else:
        directory = (HERE / sys.argv[1]).resolve()
        assert directory.parent == HERE
        tests(directory, canonical="--canonical" in sys.argv[2:], with_cash="--with-cash-patch" in sys.argv[2:])
