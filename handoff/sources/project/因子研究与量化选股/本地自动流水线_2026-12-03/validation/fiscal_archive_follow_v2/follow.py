"""Watch only the three remaining adopted fiscal pairs, using the existing exporter."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import fcntl
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
PIPE = HERE.parents[1]
FROZEN = HERE.with_name("fiscal_archive_acceptance_v1")
COLLECTOR = FROZEN / "collector.py"
COLLECTOR_SHA = "1094d330f0103162e83b9833c1d4e0c393e3cbd63abb554768ed903d00740403"
MANIFEST_SHA = "7703f3bf690a4e11df2e972c9c24438262d617a7e9ead9f5928bdbfbad9028c2"
BINDING = FROZEN / "binding.candidate.json"
BINDING_SHA = "99d98a934ce0d2782094f835ccfbb006001b148dbadfc3c138aa53a4cfcf051f"
ADOPTION_SHA = "34d38f30a955f5b64a32c76c7f699b1f454c24c139e6f489bd638b858f30a4bd"
ROOT_EXPORT = PIPE / "controller_checks/fiscal_archive_acceptance_root_export.json"
ROOT_EXPORT_SHA = "ab5f50357d9613d1d20e2422c24541f76f6428ad80374f4da89cd5e2bd826db2"
TARGETS = ("fiscal162.201204.201205", "fiscal162.201206.201207", "fiscal162.201208.201209")
PYTHON = PIPE.parents[1] / ".venv-qlib/bin/python"
AGE = 7 * 3600
ACTIVE = {"running", "checking"}
WAITING = {"pending", "running", "checking", "paused", "interrupted"}
RUN = HERE / "run_once"
LOCK = HERE / "follow.lock"


def need(ok, message):
    if not ok:
        raise ValueError(message)


def bound_bytes(path, digest, limit=4 << 20):
    need(path == path.resolve() and 0 < path.stat().st_size <= limit, "FROZEN_INPUT_PATH_OR_SIZE")
    with path.open("rb") as stream:
        raw = stream.read(limit+1)
    need(len(raw) <= limit and sha256(raw).hexdigest() == digest, f"FROZEN_INPUT_DRIFT:{path.name}")
    return raw


def pin_collector():
    manifest = json.loads(bound_bytes(FROZEN/"delivery_manifest.json", MANIFEST_SHA))
    (entry,) = manifest["code_files"]
    need(entry["path"] == str(COLLECTOR) and entry["sha256"] == COLLECTOR_SHA, "FROZEN_EXPORT_ENTRY")
    bound_bytes(COLLECTOR, COLLECTOR_SHA)
    bound_bytes(BINDING, BINDING_SHA)


def load_base():
    pin_collector()
    spec = importlib.util.spec_from_file_location("_archive_export_frozen_for_follow", COLLECTOR)
    exporter = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(exporter)
    c = exporter.load(BINDING, BINDING_SHA)
    root = json.loads(bound_bytes(ROOT_EXPORT, ROOT_EXPORT_SHA))
    need(root["added"] == [exporter.ORIGINAL] and root["archive_validated"] is True
         and root["exceptions"] == [], "ROOT_ACTUAL_INITIAL_ARCHIVE_PUBLICATION")
    baseline = {x["task_id"]: x for x in root["verified"]}
    need(len(baseline) + len(TARGETS) == len(c["base"]["nodes"])-1
         and set(baseline) | set(TARGETS) == set(c["base"]["nodes"]) - {exporter.evidence.FIRST}
         and len(baseline.keys() & set(TARGETS)) == 0, "EXACT_PENDING_TARGETS_AND_ACCEPTED_BASELINE")
    return exporter, c, baseline


def db_snapshot(state):
    path = state/"pipeline.sqlite3"
    need(path == path.resolve() and path.is_file(), "CANONICAL_READ_ONLY_STATE")
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True, timeout=4)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        db.row_factory = sqlite3.Row
        need(db.execute("PRAGMA user_version").fetchone()[0] == 2, "SQLITE_SCHEMA_VERSION")
        rows = {r["id"]:dict(r) for r in db.execute("SELECT * FROM tasks")}
        pause = db.execute("SELECT value FROM settings WHERE key='paused'").fetchone()
        need(pause is not None and pause[0] in {"0", "1"}, "MISSING_OR_INVALID_PAUSE")
    return rows, pause[0] == "1"


def stat_signature(path):
    if path.resolve() != path or path.is_symlink():
        return ("UNSAFE_PATH",)
    try:
        s = path.stat()
    except FileNotFoundError:
        return ("MISSING",)
    if not path.is_file():
        return ("NOT_FILE",)
    return (s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns)


def time_ns(iso):
    dt = datetime.fromisoformat(iso)
    need(dt.utcoffset() is not None, "MISSING_ACCEPTANCE_TIMEZONE")
    difference = dt - datetime(1970,1,1,tzinfo=timezone.utc)
    return (difference.days*86400+difference.seconds)*10**9 + difference.microseconds*1000


def pins_inside(value):
    if isinstance(value, dict):
        if {"path","sha256"} <= value.keys():
            yield Path(value["path"])
        for v in value.values():
            yield from pins_inside(v)
    elif isinstance(value, list):
        for v in value:
            yield from pins_inside(v)


class Live:
    def __init__(self):
        self.archive, self.context, self.baseline = load_base()
        self.base = self.context["base"]
        self.ctl = self.archive.evidence.CTL
        self.ledger = self.archive.ledger
        self.initial_identities = {k:v["identity"] for k,v in self.base["nodes"].items()} | {
            self.archive.ARCHIVE:self.context["node"]["identity"]}
        self.roots = {k:Path(n["task"]["outputs"][0]) for k,n in self.base["nodes"].items()
                      if k not in {self.archive.evidence.FIRST, self.archive.ORIGINAL}}
        inventory = self.context["inventory"]
        self.archive_paths = {
            Path(p["path"]) for p in self.archive.payload_pins(inventory, self.context["plan"])
        } | {Path(p["path"]) for p in inventory["control_members"]}
        self.controls = {COLLECTOR, BINDING, FROZEN/"delivery_manifest.json", ROOT_EXPORT,
                         self.ctl/"自动财报162归档恢复验收采用_v1.json"}
        self.ledger_cache = (None, None)
        self.archive_claim = self.baseline[self.archive.ORIGINAL]["recovery"]
        self.controls.update(pins_inside(self.archive_claim))
        for value in (self.context["cfg"],self.context["owner_entry"]):
            self.controls.update(pins_inside(value))

    def authority(self, digest):
        need(digest == ADOPTION_SHA, "EXACT_EXISTING_COLLECTOR_ADOPTION")
        pin_collector()
        bound_bytes(ROOT_EXPORT,ROOT_EXPORT_SHA)
        path = self.ctl/"自动财报162归档恢复验收采用_v1.json"
        auth = json.loads(bound_bytes(path, digest))
        need(auth["status"] == "ROOT_ADOPTED_FISCAL_ARCHIVE_ACCEPTANCE_V1"
             and auth["binding"] == self.context["binding"] and auth["collector"]["sha256"] == MANIFEST_SHA
             and auth["effects"] is False, "ACTUALLY_ADOPTED_FROZEN_EXPORT")
        need(all(self.context["core"].process_identity(p) is None for p in self.archive.OLD_PIDS),
             "OLD_COLLECTOR_STILL_PRESENT")

    def ledger_view(self):
        signature = tuple(stat_signature(self.ctl/n) for n in self.ledger.NAMES)
        if self.ledger_cache[0] != signature:
            value = self.archive.read_ledger(self.ctl,self.base)
            need(tuple(stat_signature(self.ctl/n) for n in self.ledger.NAMES) == signature,
                 "OFFICIAL_LEDGER_CHANGED_DURING_READ")
            self.ledger_cache = signature, value
        return self.ledger_cache[1]

    def observe(self):
        rows, paused = db_snapshot(self.context["state"])
        need(set(rows) == set(self.initial_identities) and
             all(rows[k]["identity"] == i for k,i in self.initial_identities.items()), "SOURCE_OR_SQLITE_SCOPE_DRIFT")
        self.archive.original_state(self.context, rows[self.archive.ORIGINAL])
        c = self.archive
        need(not (self.archive.previous.WORK/"active.json").exists(), "EXISTING_SHARED_EXPORT_JOURNAL_REQUIRES_REVIEW")
        view = self.ledger_view()
        accepted = view["index"]["pairs"]
        need(set(accepted) <= set(self.baseline)|set(TARGETS)
             and all(accepted.get(k) == v for k,v in self.baseline.items()), "ROOT_ACCEPTED_BASELINE_DRIFT")
        current = {k:rows[k]["state"] for k in TARGETS}
        for key in accepted:
            actual = rows[c.ARCHIVE if key == c.ORIGINAL else key]
            need(actual["state"] == "passed"
                 and actual["result_identity"] == accepted[key]["sqlite_result_identity"],
                 f"ACCEPTED_SQLITE_EVIDENCE_DRIFT:{key}")
        for key, status in current.items():
            if status not in WAITING | {"passed"}:
                raise ValueError(f"SCOPED_TASK_FAILED:{key}:{status}:{rows[key]['reason']}")
        commits = self.archive_paths | self.controls
        archive = [(str(p),stat_signature(p)) for p in sorted(commits)]
        startup_drift = any(len(s)!=5 for _,s in archive)
        events = {e["task_id"]:time_ns(e["at"]) for line in view["raw"][self.ledger.EVENTS].splitlines()
                  if (e := json.loads(line)).get("event") == self.ledger.EVENT}
        # The initial root export is the baseline. A file changed after its acceptance requires one readback.
        original_pins = self.archive_paths | set(pins_inside(accepted[c.ORIGINAL]))
        original_stats = [stat_signature(p) for p in original_pins]
        startup_drift |= any(len(s)!=5 or max(s[-2:]) > events[c.ORIGINAL] for s in original_stats)
        facts = {}
        stable = {"archive":sha256(self.context["core"].encoded(archive)).hexdigest()}
        pending = {k for k,status in current.items() if status=="passed" and k not in accepted}
        for key in sorted((accepted.keys() - {c.ORIGINAL}) | pending):
            record = accepted.get(key)
            path = self.roots[key]
            try:
                _, tree = c.evidence.payload_inventory(path,self.base["nodes"][key]["work_resource"]["output_bytes"],
                                                        {},self.context["core"].encoded,metadata_only=True)
            except (OSError,ValueError) as err:
                tree = f"MISSING_OR_UNSAFE:{err}"
            facts[key] = tree
            row = rows[key]
            attempts = self.context["state"]/"attempts"/key
            core_paths = {Path(row["receipt"])}
            for phase in ("compute", "check"):
                folder = attempts / f"{phase}-{row[phase+'_attempts']:03d}"
                core_paths |= {folder/(name+".json") for name in ("exit","worker_launched","adapter_launched","worker_completed")}
            stable[key] = sha256(self.context["core"].encoded(
                [tree, row["result_identity"], [(str(p),stat_signature(p)) for p in sorted(core_paths)]])).hexdigest()
            if record is not None:
                refs = [(str(p),stat_signature(p)) for p in sorted(set(pins_inside(record)))]
                facts[key] = tree, refs
                stable["accepted:"+key] = sha256(self.context["core"].encoded(refs)).hexdigest()
                startup_drift |= tree != record["output_stat_fingerprint"] or any(
                    len(s)!=5 or max(s[-2:])>events[key] for _,s in refs)
        signature = sha256(self.context["core"].encoded(
            {"archive":archive, "ordinary":facts, "records":accepted})).hexdigest()
        outstanding = sorted(k for k,s in current.items() if s=="passed" and k not in accepted)
        active = sorted(k for k,r in rows.items() if r["state"] in ACTIVE)
        return dict(states=current, paused=paused, active=active, pending_export=outstanding,
                    accepted_targets=sorted(set(accepted)&set(TARGETS)), signature=signature,
                    sources=stable, startup_drift=startup_drift)

    def argv(self, digest):
        return [str(PYTHON),"-B","-u",str(COLLECTOR),"export",str(BINDING),BINDING_SHA,
                "--adoption-sha",digest]


def publish(path, value):
    raw = (json.dumps(value | {"effects":False},sort_keys=True,ensure_ascii=False)+"\n").encode()
    temp = path.with_name("." + path.name)
    with temp.open("xb") as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    os.link(temp,path)
    temp.unlink()
    fd = os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def utc():
    return datetime.now(timezone.utc).isoformat()


def exporter(live, root, digest, attempt, remaining):
    live.authority(digest)
    argv=live.argv(digest)
    prefix=root/f"export-{attempt:02}"
    with (prefix.with_suffix(".out")).open("xb") as out, (prefix.with_suffix(".err")).open("xb") as err:
        child=subprocess.Popen(argv,cwd=PIPE,stdin=subprocess.DEVNULL,stdout=out,stderr=err,shell=False)
        publish(prefix.with_suffix(".started.json"),dict(at=utc(),pid=child.pid,argv=argv))
        timed_out=False
        try:
            exit_code=child.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            timed_out=True
            child.kill()  # Own exporter child only. Scheduler and producers are untouched.
            exit_code=child.wait()
    status=dict(at=utc(),pid=child.pid,argv=argv,native_exit=exit_code,timeout=timed_out,
                stdout=str(prefix.with_suffix(".out")),stderr=str(prefix.with_suffix(".err")))
    publish(prefix.with_suffix(".exit.json"),status)
    need(exit_code==0 and not timed_out, f"EXISTING_EXPORTER_EXIT:{exit_code}")
    path=prefix.with_suffix(".out")
    need(path.stat().st_size <= 4 << 20,"UNEXPECTED_EXPORT_STDOUT_SIZE")
    answer=json.loads(path.read_bytes())
    need(answer["exceptions"]==[] and answer["archive_validated"] is True
         and set(answer["added"]) <= {*TARGETS,live.archive.ORIGINAL},
         "EXISTING_EXPORTER_REPORT_REJECTED")
    return answer


def watch(live, run_export, journal, interval, limit, *, clock=time.monotonic, sleep=time.sleep):
    deadline=clock()+limit
    first=True
    prior=None
    attempt=0
    while True:
        s=live.observe()
        if s["paused"] and not s["active"]:
            return 3,"PAUSED_WITH_NO_ACTIVE_WORK",s
        left=deadline-clock()
        if left<=0:
            return 4,"FINITE_WAIT_DEADLINE",s
        reason=[]
        if s["pending_export"]:
            reason.append("NEW_PASSED_PAIR")
        if (first and s["startup_drift"]) or (prior is not None and s["signature"]!=prior):
            reason.append("EVIDENCE_SIGNATURE_CHANGED")
        first=False
        if reason:
            attempt+=1
            journal({"type":"EXPORT_TRIGGER","attempt":attempt,"reasons":reason,"state":s})
            report=run_export(attempt,left)
            new=live.observe()
            need(set(s["pending_export"]) <= set(new["accepted_targets"]),
                 "EXPORT_DID_NOT_PUBLISH_TRIGGERING_TASKS")
            # Previously accepted evidence must stay stable during the one export.
            need(all(k in new["accepted_targets"] for k in s["accepted_targets"])
                 and all(new["sources"].get(k)==v for k,v in s["sources"].items()),
                 "PREVIOUS_PUBLICATION_CHANGED_DURING_EXPORT")
            journal({"type":"EXPORT_RETURNED","attempt":attempt,"added":report["added"],"state":new})
            s=new
        prior=s["signature"]
        if set(s["accepted_targets"])==set(TARGETS):
            return 0,"ALL_THREE_FISCAL_PAIRS_ACCEPTED",s
        sleep(max(0,min(interval,deadline-clock())))


def current_argv():
    # macOS may launch the framework binary behind the venv path.
    # sys.argv omits Python's own -B/-u arguments; sys.orig_argv retains them.
    return [sys.executable, *sys.orig_argv[1:]]


def run_watch(live, digest, interval, limit, lockfd):
    need(os.fstat(lockfd).st_ino==LOCK.stat().st_ino and os.fstat(lockfd).st_dev==LOCK.stat().st_dev,
         "MISSING_INHERITED_SINGLE_WATCH_LEASE")
    fcntl.flock(lockfd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    launch=json.loads((RUN/"intent.json").read_text())
    need(launch["adoption_sha"]==digest and launch["interval"]==interval and launch["limit"]==limit
         and launch["lock_fd"]==lockfd and launch["argv"]==current_argv(),
         "INHERITED_WATCH_INTENT_DRIFT")
    publish(RUN/"watch_started.json",dict(at=utc(),pid=os.getpid(),argv=launch["argv"]))
    i=0
    def journal(event):
        nonlocal i
        i+=1
        publish(RUN/f"observation-{i:02}.json",event | dict(at=utc()))
    try:
        live.authority(digest)
        code,state,data=watch(live,lambda n,left:exporter(live,RUN,digest,n,left),journal,interval,limit)
    except (ValueError,OSError,TypeError,KeyError,sqlite3.Error) as exc:
        publish(RUN/"watch_terminal.json",dict(at=utc(),pid=os.getpid(),status="HALTED",
                                              native_exit=2,reason=str(exc),automatic_retries=0))
        return 2
    publish(RUN/"watch_terminal.json",dict(at=utc(),pid=os.getpid(),status=state,native_exit=code,state=data))
    return code


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("plan","dispatch","_watch"))
    p.add_argument("--adoption-sha")
    p.add_argument("--interval",type=int,default=30)
    p.add_argument("--limit",type=int,default=AGE)
    p.add_argument("--lock-fd",type=int)
    a=p.parse_args()
    try:
        need(1<=a.interval<=60 and 1<=a.limit<=AGE,"FINITE_SCOPE_MAX_SEVEN_HOURS")
        live=Live()
        if a.action=="plan":
            live.authority(ADOPTION_SHA)
            print(json.dumps(dict(state=live.observe(),effects=False,result_body_opens=0,pid=os.getpid(),
                                  export_argv=live.argv(ADOPTION_SHA),starts=0),ensure_ascii=False))
            return 0
        if a.action=="_watch":
            return run_watch(live,a.adoption_sha,a.interval,a.limit,a.lock_fd)
        live.authority(a.adoption_sha)
        need(a.lock_fd is None and not RUN.exists(),"EXCLUSIVE_ONE_SHOT_FOLLOW_DIRECTORY")
        with LOCK.open("a+b") as lock:
            fcntl.flock(lock.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
            RUN.mkdir()
            argv=[str(PYTHON),"-B","-u",str(HERE/"follow.py"),"_watch","--adoption-sha",a.adoption_sha,
                  "--interval",str(a.interval),"--limit",str(a.limit),"--lock-fd",str(lock.fileno())]
            publish(RUN/"intent.json",dict(at=utc(),argv=argv,adoption_sha=a.adoption_sha,interval=a.interval,
                                          limit=a.limit,lock_fd=lock.fileno()))
            with (RUN/"detached.log").open("xb") as log:
                child=subprocess.Popen(argv,cwd=PIPE,start_new_session=True,stdin=subprocess.DEVNULL,stdout=log,
                                       stderr=subprocess.STDOUT,pass_fds=(lock.fileno(),),shell=False)
                publish(RUN/"dispatch.json",dict(at=utc(),pid=child.pid,argv=argv,detached=True))
        print(json.dumps(dict(status="WATCH_DISPATCHED",pid=child.pid,run=str(RUN),effects=False)))
        return 0
    except (ValueError,OSError,TypeError,KeyError,sqlite3.Error) as exc:
        print(json.dumps(dict(status="REJECTED",reason=str(exc),effects=False),ensure_ascii=False))
        return 2


if __name__=="__main__":
    raise SystemExit(main())
