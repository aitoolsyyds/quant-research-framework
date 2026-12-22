"""Replay the Macy's pre-release disagreement through the existing 05 and 01 programs."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
RESEARCH = HERE.parent
MAP = RESEARCH.parents[1]
PORTAL = PROJECT/"05_数据与运行支撑/Investment_OS_2.0"
BASE = RESEARCH/"moderator_verify_001"
LIVE = RESEARCH.parent/"execution/wave20/moderator_merge/live_state/opportunities.sqlite3"
ORIGINAL = RESEARCH/"real_handoff.py"
P1_01 = PROJECT/"01_投资目标与研究/V1.2判断卡制作/research_handoff.py"
SCOPE = "historical_research"
P2 = PROJECT/"02_因子研究与量化选股/V1.2选股制作/build_p1_target.py"
CONTROL = MAP/"V1.2_P2固定样例联验/one_command_run_001/02_target.json"
LICENSE_REVIEW = PROJECT/"因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2/修正与框架交接.md"
INPUTS = {
    HERE/"public_evidence.json":"e9d1e0743cc7f295128ce49e65b9bf0249b357dc353867775f6f9332a020c3e7",
    HERE/"nyse_taq_public_index.html":"c10f81fe5c233bc2249daf3c55d0576204bafa042e5fb195d16bdcb5feba292e",
    BASE/"input.json":"2f64b47196306e08843afb09101a17d000cfd6307bdf1a26ae48a58b751a6f7f",
    BASE/"05_final.json":"1823acd28484afe2b73466c6fa5ab3da48239883a01b89097b1e4f0b035e6ece",
    BASE/"01_short_final.json":"044d81c4f8a378fcc4192842f4b55f33c9d7db1ca515a49b076b61543ee50cb1",
    RESEARCH/"wave6/replay.json":"3161fa69f8e2248736e98ef26cbf757c344e3a6d507455cb617d6ed0981ffbe0",
    RESEARCH/"wave6/public_sources.json":"eed10af38e3b0d6669cfa04e0c0467f558b8f2a7855aa0f8f8ea57ead16dd5ee",
    RESEARCH/"wave12/source_review.json":"794bc2c8bfd3dc78e450b585f8bbd9589e68412697de7af2269cedb9526f63dc",
    ORIGINAL:"5198e1fa25826ae75c2665416aea4292753d6ecb0faf228addc7e8c4b113524d",
    LIVE:"16ad44169b4bb25a1ce37b4f52ec0cb740feef8219a8e619cd18dfcb644141fe",
    LICENSE_REVIEW:"cf0b810c02966800bb7fcf6389786c5c4f42166bf519e474fc5f818a136efe9c",
}


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2)+"\n")


def stamp(value):
    return value.isoformat().replace("+00:00", "Z")


def predecessor(value):
    return stamp(datetime.fromisoformat(value)-timedelta(microseconds=1))


def protect():
    for path, expected in INPUTS.items():
        if sha256(path.read_bytes()).hexdigest() != expected:
            raise ValueError(f"INPUT_HASH_MISMATCH {path.relative_to(PROJECT)}")


def seal(value, field):
    body = {k:v for k,v in value.items() if k != field}
    digest = sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {**body, field:digest}


def add_evidence(packet, public, final, source_capture):
    issuer = final["issuer_source"]
    captured = public["captured_at"]
    reddit = public["reddit_calendar"]
    reddit_at = stamp(datetime.fromtimestamp(reddit["created_utc_epoch"], timezone.utc))
    preview = final["preview"]
    zacks = public["zacks_syndicated_post_event"]
    pre_direction = public["zacks_pre_event_direction"]
    prices = final["prices"]
    pp = public["public_direct_probes"]["reddit_metadata"]

    def witness(family, available, url, basis, payload, published=None):
        return {"id":family, "data":{
            "document_id":family, "revision":1, "instrument_id":packet["instrument_id"],
            "published_at":published, "available_at":available, "effective_at":available,
            "ingested_at":captured, "source":{"url":url,"clock_basis":basis}, "payload":payload,
        }}

    new = [
        witness("M_BENZINGA_PREVIEW", preview["public_by_conservative_utc"], preview["url"],
                "wave6_conservative_later_display_end_of_minute",
                {"quarterly_eps_usd":preview["eps_usd"], "source_class":"public_publisher_preview"}),
        witness("M_REDDIT_CALENDAR_REPOST", reddit_at, reddit["permalink"], "reddit_comment_created_utc_seconds",
                {**reddit, "raw_direct_http_status":pp["http_status"]}, published=reddit_at),
        witness("M_ZACKS_PREVIEW_DIRECTION", pre_direction["conservative_public_by_utc"], pre_direction["url"],
                "publisher_date_only_next_new_york_midnight", pre_direction),
        witness("M_ZACKS_RECAP", zacks["conservative_public_by_utc"], zacks["url"],
                "syndicated_display_end_of_minute", zacks),
        witness("M_RETROSPECTIVE_DAILY_OPEN", source_capture, "https://finance.yahoo.com/quote/M/history/",
                "known_by_wave6_public_archival_capture_only", {
                    "value_usd":prices["daily_open_usd"], "bar_label_utc":prices["daily_bar_label_utc"],
                    "venue_execution_timestamp":None, "source_class":prices["classification"],
                    "is_executable_quote":False,
                }),
    ]
    if issuer["accepted_at"] != public["sec_item_8_01"]["accepted_at_utc"]:
        raise ValueError("SEC_ACCEPTANCE_CONFLICT")
    return seal({**packet, "wave21_supplement_captured_at":captured,
                 "versions":[*packet["versions"], *new]}, "input_sha256")


class Run:
    def __init__(self, folder):
        self.folder = folder
        self.checks = []
        self.commands = []

    def check(self, ok, label):
        if not ok:
            raise ValueError(label)
        self.checks.append(label)

    def cli(self, label, path, *args, error=None):
        command = [s.relative_to(PROJECT).as_posix() if isinstance(s, Path) else str(s) for s in (path,*args)]
        cmd = [sys.executable, "-B", *command]
        proc = subprocess.run(cmd, cwd=PROJECT, capture_output=True, text=True, timeout=20)
        self.commands.append({"label":label, "command": [str(Path(sys.executable).relative_to(PROJECT)),"-B",*command],
                              "exit_code":proc.returncode, "stderr_last_line":proc.stderr.strip().splitlines()[-1:]})
        if error is not None:
            self.check(proc.returncode == 1 and not proc.stdout
                       and proc.stderr.strip().splitlines()[-1].split(": ")[-1] == error, label)
            return None
        self.check(proc.returncode == 0 and bool(proc.stdout), label)
        data = json.loads(proc.stdout)
        write(self.folder/(label+".json"), data)
        return data

    def publish(self, label, filename, data, cutoff, usage=SCOPE):
        return self.cli(label, ORIGINAL, "publish", filename, "--expected-sha256", data["input_sha256"],
                        "--as-of", cutoff, "--usage", usage)

    def judge(self, label, snapshot, error=None, previous=None):
        filename = self.folder/(label+"_input.json")
        write(filename, snapshot)
        args = ["--previous", previous, "--previous-id", read(previous)["card"]["card_id"]] if previous else []
        return self.cli(label, ORIGINAL, "judge", filename, "--expected-sha256", snapshot["snapshot_sha256"],
                        "--path", "short_term", *args, error=error)

    def inspect_receipts(self, cutoff, captured):
        # Use the unchanged store on a copied real archive. Even SQLite sidecars stay in wave21.
        copied = self.folder/"opportunities.sqlite3"
        shutil.copyfile(LIVE, copied)
        sys.path.insert(0, str(PORTAL))
        from domains.opportunities.store import read_opportunities

        def detail(as_of, known):
            return read_opportunities(copied, scope="historical", as_of=as_of,
                                      known_as_of=known, key="macys-short_term")["items"]

        archive = detail(captured, captured)
        self.check(not detail(cutoff, cutoff), "actual store has no Macy's short-term receipt at 2024 decision time")
        self.check(len(archive) == 1 and len(archive[0]["timeline"]) == 3
                   and archive[0]["card"]["eps_comparison"]["difference_usd"] == "0.01"
                   and not archive[0]["can_create_execution_target"],
                   "existing actual archive holds earlier 01 cards and the prior 0.03 comparison")
        versions = archive[0]["timeline"]
        first_cut = versions[1]["portal_imported_at"]
        self.check(not detail(cutoff, predecessor(first_cut))
                   and detail(cutoff, first_cut)[0]["card"]["card_id"] == versions[1]["card_id"],
                   "original short-term historical card first appears at actual import time in source store")
        self.check(sha256(copied.read_bytes()).hexdigest() == INPUTS[LIVE], "archive read preserved SQLite bytes")
        return versions

    def verify(self):
        protect()
        public = read(HERE/"public_evidence.json")
        wave6 = read(RESEARCH/"wave6/replay.json")
        final = wave6["result"]["final"]
        public_source = read(RESEARCH/"wave6/public_sources.json")
        base = read(BASE/"input.json")
        captured = public["captured_at"]
        cutoff = final["issuer_research_available_at_utc"]
        issuer_minute = final["issuer_publication_minute_utc"]
        self.check(public["instrument_id"] == final["instrument_id"] == base["instrument_id"]
                   and public["quarter_end"] == public_source["period_end"] == final["period_end"],
                   "original Macy's common security and quarter match every frozen input")
        self.check(public["reddit_calendar"]["edited"] is False
                   and public["reddit_calendar"]["vendor_original_version"] is None,
                   "comment platform clock and unknown underlying estimate vintage are separate")
        directory = (HERE/"nyse_taq_public_index.html").read_bytes()
        dates = [d.decode() for d in sorted(set(re.findall(rb"_(20[0-9]{6})\.gz", directory)))]
        nyse = public["public_direct_probes"]["nyse_daily_taq_samples"]
        self.check(nyse["http_status"] == 200 and dates == nyse["sample_file_dates"] and len(dates) >= 2
                   and "20241211" not in dates, "public NYSE index works on other dates and has no target-date file")
        history = self.inspect_receipts(cutoff, captured)
        archive_clock = max(row["portal_imported_at"] for row in history)

        baseline = self.publish("baseline_original_05", BASE/"input.json", base, cutoff)
        original_card = self.judge("baseline_original_01", baseline, previous=BASE/"01_short_preliminary.json")
        self.check(baseline == read(BASE/"05_final.json") and original_card == read(BASE/"01_short_final.json"),
                   "unmodified 05 and bounded real 01 reproduce both archived originals")

        source_clock = datetime.fromisoformat(wave6["public_capture_window"]["captured_through_utc"])
        packet = add_evidence(base, public, final, stamp(source_clock))
        extended = self.folder/"extended_input.json"
        write(extended, packet)
        reddit = next(r["data"]["available_at"] for r in packet["versions"] if r["id"] == "M_REDDIT_CALENDAR_REPOST")
        recap = public["zacks_syndicated_post_event"]["conservative_public_by_utc"]
        checkpoints = {
            "before_repost":(predecessor(reddit),SCOPE), "at_repost":(reddit,SCOPE),
            "before_issuer":(predecessor(cutoff),SCOPE), "at_issuer":(cutoff,SCOPE),
            "before_open":("2024-12-11T14:27:00Z",SCOPE), "before_recap":(predecessor(recap),SCOPE),
            "at_recap":(recap,SCOPE), "actual_2024_known":(cutoff,"replay"),
        }
        snapshots = {label:self.publish(label, extended, packet, at, usage)
                     for label, (at,usage) in checkpoints.items()}
        cards = {label:self.judge(label+"_judgment", snapshots[label])["card"]
                 for label in ("at_issuer","before_open","actual_2024_known")}

        def visible(label, name):
            return name in snapshots[label]["evidence"]

        self.check(not visible("before_repost","M_REDDIT_CALENDAR_REPOST") and visible("at_repost","M_REDDIT_CALENDAR_REPOST"),
                   "native historical availability recognizes the public repost at its actual creation second")
        self.check(snapshots["before_issuer"]["evidence"]["Q3_2024_DISCLOSURE"]["id"] == wave6["result"]["preliminary"]["release_id"]
                   and snapshots["at_issuer"]["evidence"]["Q3_2024_DISCLOSURE"]["id"] == final["release_id"]
                   and visible("at_issuer","M_BENZINGA_PREVIEW") and visible("at_issuer","M_REDDIT_CALENDAR_REPOST"),
                   "two provenance-distinct expectations are visible only as historical evidence; final release waits for conservative minute")
        self.check(not visible("before_open","M_ZACKS_RECAP") and not visible("before_recap","M_ZACKS_RECAP")
                   and visible("at_recap","M_ZACKS_RECAP"), "Zacks 0.07 recap enters after the research and open cutoffs")
        self.check(not snapshots["actual_2024_known"]["evidence"], "actual ingestion keeps all later archives out of 2024")
        self.cli("original_calendar_rejects_archival_date", ORIGINAL, "publish", extended,
                 "--expected-sha256", packet["input_sha256"], "--as-of", captured, "--usage", "replay",
                 error="CALENDAR_SCOPE_UNKNOWN")
        # Exercise the original availability primitive without expanding the frozen market calendar.
        sys.path.insert(0, str(RESEARCH))
        from real_handoff import p1, visible_version
        late_rows = {r["id"]:r for r in packet["versions"][len(base["versions"]):]}
        wrapped = late_rows["M_REDDIT_CALENDAR_REPOST"]
        try:
            visible_version([wrapped], predecessor(captured), "replay")
        except p1.Rejection as exc:
            self.check(str(exc) == "EVIDENCE_UNAVAILABLE", "source primitive refuses before actual supplement capture")
        else:
            raise ValueError("source primitive leaked supplement before capture")
        self.check(visible_version([wrapped], captured, "replay") == wrapped["id"],
                   "source primitive reads supplement at actual archive clock")
        self.check(not visible("before_open","M_RETROSPECTIVE_DAILY_OPEN")
                   and visible_version([late_rows["M_RETROSPECTIVE_DAILY_OPEN"]], captured, "replay") == "M_RETROSPECTIVE_DAILY_OPEN",
                   "historical price bar is visible after archive, with no pre-open executable witness")
        self.check(all(c["decision"] == "insufficient_evidence" and c["execution_eligible"] is False
                       and c["valid_until"] is c["buy_price_cap"] is None for c in cards.values())
                   and "NO_POINT_IN_TIME_EXECUTABLE_QUOTE" in cards["at_issuer"]["reason_codes"],
                   "native 01 returns insufficient evidence even with the source-specific comparison present")

        for key in ("M_ZACKS_RECAP","M_RETROSPECTIVE_DAILY_OPEN"):
            late = late_rows[key]
            snap = snapshots["at_issuer"]
            poisoned = seal({**snap, "evidence":{**snap["evidence"],key:late}}, "snapshot_sha256")
            self.judge("refuse_"+key.lower(), poisoned, error="EVIDENCE_UNAVAILABLE")

        synthetic_contract = seal(snapshots["at_issuer"], "content_sha256")
        scope_test = self.folder/"p1_scope_test.json"
        write(scope_test, synthetic_contract)
        self.cli("p1_01_refuses_real_evidence_scope", P1_01, "judge", "--snapshot", scope_test,
                 "--snapshot-sha256", synthetic_contract["content_sha256"], "--path", "short_term", error="SCOPE_MISMATCH")
        self.cli("refuse_real_01_for_synthetic_02", P2, "--card", self.folder/"at_issuer_judgment.json",
                 "--manifest-sha256", read(CONTROL)["target"]["manifest_sha256"], error="UNSUPPORTED_CARD_SCOPE")
        adjusted = Decimal(final["actual_adjusted_diluted_eps_usd"])
        refs = [final["preview"]["eps_usd"], public["reddit_calendar"]["consensus_eps_as_labeled_usd"],
                public["reddit_calendar"]["whisper_number_usd"]]
        differences = [str(adjusted-Decimal(value)) for value in refs]
        self.check(differences == ["0.01","-0.03","-0.01"], "source-conditional differences recomputed exactly in USD per share")
        self.check(archive_clock < captured and issuer_minute < cutoff < final["issuer_source"]["accepted_at"] < recap,
                   "release, regulatory acceptance, past project archive and new capture stay on their own clocks")
        protect()
        return {
            "case":"macys-short_term", "instrument_id":base["instrument_id"], "decision_at":cutoff,
            "actual_adjusted_eps_usd":str(adjusted), "capture_at":captured, "vendor_vintage_confirmed":False,
            "comparisons_usd_per_share":{
                "benzinga_pre_release":{"reference":refs[0],"difference":differences[0]},
                "reddit_repost_consensus_label":{"reference":refs[1],"difference_if_same_basis":differences[1]},
                "reddit_repost_whisper":{"reference":refs[2],"difference_if_same_basis":differences[2]},
            },
            "original_receipt_timeline":history,
            "issuer_item_8_01_record":public["sec_item_8_01"],
            "native_decision":cards["at_issuer"], "native_2024_ingestion_decision":cards["actual_2024_known"],
            "actual_supplement_clock_accepted_by_availability_primitive":True,
            "original_calendar_scope_includes_archive_day":False,
            "max_observation_at_utc":"2024-12-11T21:00:00Z",
            "strict_historical_project_intake_at":None,
            "eligible_executable_quote_usd":None, "price_cap_usd":None, "order_target":None,
            "checks":self.checks,
        }


def main():
    label, = sys.argv[1:]
    if label in ("", ".", "..") or Path(label).name != label:
        raise SystemExit("Choose a new single-component wave21 directory")
    folder = HERE/label
    folder.mkdir()
    run = Run(folder)
    try:
        result = run.verify()
    except Exception as error:
        write(folder/"run.json", {"status":"ISSUES","error":repr(error),"commands":run.commands,"checks":run.checks})
        raise
    write(folder/"decision_evidence.json", result)
    write(folder/"run.json", {"status":"PASS_RESEARCH_REFUSAL", "checks_passed":len(run.checks),"commands":run.commands})
    print("PASS_RESEARCH_REFUSAL", len(run.checks), "checks,", len(run.commands), "native processes")


if __name__ == "__main__":
    main()
