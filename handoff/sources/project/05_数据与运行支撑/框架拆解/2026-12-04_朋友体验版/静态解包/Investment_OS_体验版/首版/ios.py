"""Investment OS first release entry point."""
import argparse
import contextlib
import json
import os
import platform
import shutil
import sqlite3
import subprocess
import sys
import time
import traceback
import uuid
from datetime import timedelta
from pathlib import Path
from time import perf_counter

import paper
import quant
import research
import store
from common import HERE, PROJECT, UPSTREAM, canonical, digest, evidence, instant, now, read, repo, save, worker

SCOPE = {
    "research": ["S02", "S09", "GH-010", "B21"],
    "bridge": ["S03", "S09", "GH-124", "GH-122", "B24"],
    "workflow": ["S00", "S02", "S03", "S04", "S05", "S06", "S07", "S08", "S09",
                 "B21", "B24", "B25", "B32", "B34", "B37", "GH-010", "GH-122", "GH-124", "P08", "P11"],
}
SCOPE["native"] = ["C01", *SCOPE["workflow"]]


def submit(root, meta, model=False):
    key = f"research:{meta['event_key']}:{meta['version']}"
    return store.enqueue(root, "research", key, {"snapshot": meta["id"], "model": model}, snapshot=meta)


def daily_python(root, override=None):
    candidate = root / "native-pages" / "daily" / "venv" / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
    configured = override or os.environ.get("IOS_DAILY_NATIVE_PYTHON")
    if configured:
        executable = Path(configured).expanduser().absolute()
        if not executable.is_file():
            raise ValueError("指定的 DSA Python 可执行文件不存在")
        return executable
    return candidate if candidate.is_file() else None


def roles(dest, payload, names, *, model=False, tag="roles", snapshot_root=None, snapshot_id=None, python=None):
    dest.mkdir(parents=True, exist_ok=True)
    facts = dest / f"{tag}-input.json"
    result = dest / f"{tag}.json"
    save(facts, payload)
    params = [facts, result, names]
    if model:
        params.append("--model")
    if snapshot_root is not None:
        params.extend(["--snapshot-root", snapshot_root, "--snapshot-id", snapshot_id])
    worker("daily", "daily_worker.py", params, dest / f"{tag}.log", python=python)
    return read(result)


def ingest_inbox(root):
    result = []
    for path in sorted((root / "inbox").glob("*.json")):
        try:
            original = path.with_suffix(".html")
            meta = research.snapshot(root / "sources", read(path), original.read_bytes())
            queued = submit(root, meta, bool(read(path).get("run_model")))
            result.append({"path": path.name, "job": queued["id"]})
            done = root / "inbox" / "imported"
            done.mkdir(exist_ok=True)
            path.replace(done / path.name)
        except (OSError, ValueError, KeyError) as exc:
            result.append({"path": path.name, "error": str(exc)})
    return result


def do_tick(root, *, offline=False, job_id=None):
    job = store.claim(root, job_id)
    if job is None:
        return {"job": None, "state": "idle"}
    dest = root / "tasks" / job["id"] / job["token"]
    inputs = json.loads(job["inputs"])
    try:
        if job["kind"] in ("native-flow", "native-score"):
            from bridge import run_job
            return run_job(root, job, inputs, dest, offline)
        if job["kind"] == "discover":
            if offline:
                store.finish(root, job, "awaiting_network", "waiting", error="STANDALONE_MODE 等待联网模式或本地公告")
                return {"job": job["id"], "state": "waiting"}
            meta = research.alphabet(root / "sources")
            request = submit(root, meta, inputs["model"])
            store.finish(root, job, "source_frozen", "complete", {"snapshot": meta, "research_job_id": request["id"]})
            return {"job": job["id"], "state": "complete"}
        if job["kind"] == "replay":
            bars_path = root / inputs["bars"] if inputs.get("bars") else None
            provenance_path = root / inputs["provenance"] if inputs.get("provenance") else None
            if bars_path and (not bars_path.is_file() or not provenance_path.is_file()):
                store.finish(root, job, "awaiting_data", "waiting", error="等待封存的行情与来源记录")
                return {"job": job["id"], "state": "waiting"}
            if bars_path:
                last = quant.frames(bars_path)[quant.BENCHMARK].index[-1]
                market = quant.xcals.get_calendar("XNYS")
                if now() < market.session_close(last).to_pydatetime() + timedelta(minutes=30):
                    store.finish(root, job, "awaiting_market_close", "waiting", error="等待纽约收盘及 30 分钟数据缓冲")
                    return {"job": job["id"], "state": "waiting"}
            run_id = job["id"] + "-" + job["token"][:8]
            summary = replay(root, root / "runs" / run_id, run_id, argparse.Namespace(
                bars=bars_path, provenance=provenance_path, paper=inputs["paper"]))
            store.finish(root, job, "validation_complete", "complete", summary)
            return {"job": job["id"], "state": "complete", "run": run_id}
        if job["kind"] != "research":
            raise ValueError("unknown task")
        meta = read(root / "sources" / inputs["snapshot"] / "snapshot.json")
        facts = research.verified_facts(root / "sources", meta)
        if inputs["model"] and (offline or os.environ.get("IOS_DAILY_AGENT_APPROVED") != "1"):
            store.finish(root, job, "source_verified", "waiting", {"snapshot": meta["id"]}, "等待已批准的模型配置")
            return {"job": job["id"], "state": "waiting"}
        if not inputs["model"] and meta["data_class"] != "fixture":
            review_roles = research.accounting_review(facts)
            save(dest / "roles.json", review_roles)
        else:
            runtime = daily_python(root) if inputs["model"] else None
            review_roles = roles(dest, facts, "financial,counter", model=inputs["model"],
                                 snapshot_root=root / "sources", snapshot_id=meta["id"], python=runtime)
            review_roles.update(roles(dest, facts, "report", model=inputs["model"], tag="report", python=runtime))
        card = research.make_card(meta, facts, review_roles)
        save(dest / "research-card.json", card)
        store.finish(root, job, "review", "review", {"card": card})
        return {"job": job["id"], "state": "review", "card": card["id"]}
    except Exception as exc:
        waiting = isinstance(exc, OSError) and job["kind"] == "discover"
        if inputs.get("model") and "roles" in str(exc):
            waiting = True
        state = "waiting" if waiting else "failed"
        current = store.job_by_id(root, job["id"])
        outputs = json.loads(current["outputs"] or "{}")
        outputs["logs"] = str(dest)
        store.finish(root, job, current["stage"], state, outputs, str(exc))
        return {"job": job["id"], "state": state, "error": str(exc)}


def fixture_research(root, *, revisions=False):
    packet = research.demo_packet(root / "sources")
    first = submit(root, packet)
    duplicate = submit(root, packet)
    if first["id"] != duplicate["id"]:
        raise AssertionError("same version enqueued twice")
    ids = [first["id"]]
    if revisions:
        revised = research.demo_packet(root / "sources", revision=True, previous=packet["id"])
        ids.append(submit(root, revised)["id"])
    for job_id in ids:
        result = do_tick(root, offline=True, job_id=job_id)
        if result["state"] == "failed":
            raise RuntimeError(result["error"])
    cards = []
    view = store.status(root)
    for job_id in ids:
        job = next(row for row in view["jobs"] if row["id"] == job_id)
        if job["state"] == "review":
            store.approve(root, job_id, "automated-fixture-owner")
        row = next(row for row in store.status(root)["jobs"] if row["id"] == job_id)
        cards.append(json.loads(row["outputs"])["card"])
    if revisions:
        assert cards[1]["snapshot"]["previous_snapshot_id"] == cards[0]["snapshot"]["id"]
    return cards, {"unique_job": first["id"], "duplicate_job": duplicate["id"], "revision_jobs": ids}


def reviewed_cards(root, label):
    state = store.status(root)
    cards = {}
    for job in state["jobs"]:
        if job["state"] == "complete" and job["kind"] == "research":
            card = json.loads(job["outputs"])["card"]
            if (card["snapshot"]["data_class"] == "fixture") == (label == "fixture"):
                research.verified_facts(root / "sources", card["snapshot"])
                cards[card["snapshot"]["id"]] = card
    tracked = {card["snapshot"]["event_key"] for card in cards.values()}
    for row in state["snapshots"]:
        if row["event_key"] in tracked and row["id"] not in cards:
            meta = json.loads(row["doc"])
            cards[row["id"]] = {"id": "hyp-" + meta["id"], "snapshot": meta, "adjusted_eligible": False,
                                "eligible_from": meta["available_at"], "valid_until": meta["available_at"],
                                "status": "unreviewed_revision"}
    return list(cards.values())


def backtest(root, dest, run_id, bars, models, cards, suffix="", handoff=None):
    output = dest / ("backtests" + suffix)
    args = ["backtest", "--bars", bars, "--models", dest / "models.json",
            "--output", output, "--run-id", run_id + suffix]
    if cards:
        save(dest / "research-input.json", cards)
        args.extend(["--cards", dest / "research-input.json"])
    if handoff is not None:
        args.extend(["--handoff", handoff])
    worker("vibe", "vibe_worker.py", args, dest / ("vibe-read" + suffix + ".log"))
    return output / "validation.json"


def replay(root, dest, run_id, args):
    dest.mkdir(parents=True, exist_ok=False)
    label = "historical_private" if args.bars else "fixture"
    bars = args.bars.resolve() if args.bars else quant.fixture(dest)
    if args.bars:
        if not args.provenance:
            raise ValueError("historical input requires a provenance document")
        source = read(args.provenance)
        if not all(source.get(field) for field in ("source", "feed", "license_scope", "retrieved_at", "snapshot_id")):
            raise ValueError("incomplete historical price provenance")
        if digest(bars.read_bytes()) != source["snapshot_id"]:
            raise ValueError("historical data SHA-256 mismatch")
        save(dest / "bar-provenance.json", source)
    else:
        cards, dedupe = fixture_research(root, revisions=True)
        save(dest / "research-deduplication.json", dedupe)
    cards = reviewed_cards(root, label)
    event_id = getattr(args, "event_hypothesis", None)
    event_card = None
    window = None
    if event_id:
        if label != "historical_private" or args.paper:
            raise ValueError("事件回放需真实封存行情，并使用 Vibe 历史撮合")
        event_card = next((card for card in cards if card["id"] == event_id and card.get("approval")), None)
        if event_card is None:
            raise ValueError("事件回放需要指定已复核的真实研究假设")
        event_key = event_card["snapshot"]["event_key"]
        cards = [card for card in cards if card["snapshot"]["event_key"] == event_key]
        window = tuple(instant(event_card[field]).date().isoformat() for field in ("eligible_from", "valid_until"))
    plan = {
        "run_id": run_id, "data_class": label, "universe": quant.SYMBOLS, "benchmark": quant.BENCHMARK,
        "hypotheses": [card["id"] for card in cards if card.get("approval")], "forecast_sessions": quant.HORIZON,
        "costs_bps_per_side": [0, 5, 15], "long_only": True, "one_name_weight": .5,
        "training": "rolling 126 mature decision dates; train every 20 sessions; final 61-session window",
        "arms": ["research", "quant", "combined"], "price_basis": "raw opening-price returns, no dividends or corporate actions",
        "revision_policy": "use most recent version available at decision; unreviewed revisions require manual handling",
    }
    if window:
        plan.update({"event_hypothesis": event_id, "event_window": {"entry_session": window[0], "exit_session": window[1]},
                     "training": "126 mature decision dates, one model fit before event entry",
                     "quant_gate": "expected 20-session excess return must be strictly positive",
                     "approval_timing": "review recorded now for historical reconstruction only"})
    save(dest / "experiment-plan.json", plan)
    if event_card:
        roles(dest, {"bars": str(bars), "snapshot_id": source["snapshot_id"], "entry_at": event_card["eligible_from"],
                     "symbol": event_card["snapshot"]["symbol"]}, "disclosure-trend", tag="dsa-trend",
              python=daily_python(root, args.dsa_python))
    else:
        roles(dest, plan, "design", tag="experiment-design")
    with (dest / "training.log").open("w", encoding="utf-8") as logs:
        with contextlib.redirect_stdout(logs), contextlib.redirect_stderr(logs):
            models = quant.export_scores(bars, dest, label=label, replay_id=run_id, window=window)
            print(f"model engine {models['engine']}, snapshots {models['snapshot_id']}, folds {len(models['models'])}")
    cases = quant.negative_cases(dest / "scores.csv", models, dest)
    handoff = dest / "quant-research-handoff.json"
    quant.research_handoff(handoff, dest / "scores.csv", models, cards)
    result = backtest(root, dest, run_id, bars, models, cards, handoff=handoff)
    repeated = backtest(root, dest, run_id, bars, models, cards, suffix="-repeat", handoff=handoff)
    a, b = read(result), read(repeated)
    fields = ("arm", "slippage_bps_per_side", "stats", "decision_sha256")
    if [tuple(row[k] for k in fields) for row in a["runs"].values()] != [
            tuple(row[k] for k in fields) for row in b["runs"].values()]:
        raise AssertionError("validation or decision replay diverges")
    save(dest / "replay-check.json", {"match": True, "original": a["run_id"], "repeat": b["run_id"],
                                    "cases": len(a["runs"])})
    if event_card:
        assessment = {"evaluate": {"provider": "vibe_backtest_and_fixed_sample_rule", "conclusion": a["conclusion"],
                                   "reason": a["reason"], "paired_replay_verified": True}}
        save(dest / "independent-evaluation.json", assessment)
    else:
        assessment = roles(dest, a, "evaluate", tag="independent-evaluation")
    # Append the result to all linked hypotheses, preserving the card's review record.
    for card in cards:
        if not card.get("approval"):
            continue
        save(root / "hypothesis-evaluations" / card["id"] / f"{run_id}.json", {
            "hypothesis_id": card["id"], "backtest_result": str(result.relative_to(root)),
            "conclusion": a["conclusion"], "evaluation": assessment["evaluate"],
        })
    execution = paper.demo(root, dest / "paper-replay", result, bars) if args.paper else None
    return {"run_id": run_id, "data_class": label, "score_file": str(dest / "scores.csv"),
            "validation": str(result), "replay": str(dest / "replay-check.json"),
            "negative_tests": cases, "paper": {x: y["outcome"]["status"] for x, y in execution.items()} if execution else None}


def archive(root, dest):
    root, dest = root.resolve(), dest.resolve()
    if dest.is_relative_to(root) or dest.exists():
        raise ValueError("backup needs a new directory outside state root")
    dest.mkdir(parents=True)
    # Paper executor and scheduler serialize at this lock. Refuse an active job so
    # a restored database cannot refer to an output omitted from its snapshot.
    with store.connect(root, write=True) as state:
        active = state.execute("SELECT count(*) FROM jobs WHERE state='running'").fetchone()[0]
        replaying = state.execute("SELECT count(*) FROM active_runs WHERE until>?", (now().isoformat(),)).fetchone()[0]
        if active or replaying:
            raise RuntimeError("wait for running workers before backup")
        for name in ("jobs.sqlite", "paper.sqlite"):
            if not (root / name).exists():
                continue
            with contextlib.closing(sqlite3.connect(root / name)) as original:
                with contextlib.closing(sqlite3.connect(dest / name)) as target:
                    original.backup(target)
                    if target.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                        raise RuntimeError("database integrity check failed")
        for child in root.iterdir():
            if child.is_dir() and child.name not in {"evidence", "native-pages"}:
                shutil.copytree(child, dest / child.name)
        if (root / "native-sync.json").is_file():
            shutil.copyfile(root / "native-sync.json", dest / "native-sync.json")
        for run in (root / "native-pages" / "vibe" / "runs").glob("n-*"):
            if run.is_dir() and (run / "state.json").is_file() and read(run / "state.json").get("source") == "Investment OS":
                shutil.copytree(run, dest / "native-pages" / "vibe" / "runs" / run.name)
    files = {str(path.relative_to(dest)).replace(os.sep, "/"): digest(path.read_bytes())
             for path in sorted(dest.rglob("*")) if path.is_file()}
    save(dest / "backup-manifest.json", {"sha256": files, "created_at": now().isoformat()})
    return {"backup": str(dest), "files": len(files)}


def restore(src, dest):
    src, dest = src.resolve(), dest.resolve()
    if dest.exists() or dest.is_relative_to(src):
        raise ValueError("restore requires a new directory")
    manifest = read(src / "backup-manifest.json")
    for item, hexdigest in manifest["sha256"].items():
        path = (src / item).resolve()
        if not path.is_relative_to(src) or digest(path.read_bytes()) != hexdigest:
            raise ValueError("backup file failed digest verification")
    for item in manifest["sha256"]:
        target = dest / item
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src / item, target)
    restored = store.status(dest)
    return {"restored": str(dest), "files": len(manifest["sha256"]),
            "tasks": len(restored["jobs"]), "paper_intents": len(restored["paper_intents"])}


def preflight(root):
    from importlib.metadata import PackageNotFoundError, version
    checks = {}
    for action in ("verify", "self-test"):
        proc = subprocess.run([sys.executable, str(PROJECT / "知识图谱" / "check.py"), action], capture_output=True)
        checks[action] = {"exit": proc.returncode, "output": (proc.stdout + proc.stderr).decode("utf-8").strip()}
    upstream = {}
    for key, (name, pin, license_name) in UPSTREAM.items():
        row = {"repo": name, "commit": pin, "license": license_name}
        try:
            path = repo(key)
            row.update(state="verified", path=str(path), license_sha256=digest((path / "LICENSE").read_bytes()))
        except (OSError, ValueError, subprocess.CalledProcessError) as exc:
            row.update(state="missing_or_mismatched", error=str(exc))
        upstream[key] = row
    dependencies = {}
    for line in (HERE / "requirements.in").read_text(encoding="utf-8").splitlines():
        name, pin = line.split("==")
        try:
            installed = version(name)
        except PackageNotFoundError:
            installed = None
        dependencies[name] = {"expected": pin, "installed": installed}
    return {"platform": platform.platform(), "python": platform.python_version(), "pid": os.getpid(),
            "sqlite": sqlite3.sqlite_version, "cpu_logical": os.cpu_count(),
            "disk": shutil.disk_usage(root)._asdict(), "graph_checks": checks, "upstream": upstream,
            "dependencies": dependencies, "git_executable": shutil.which("git")}


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=HERE / "state")
    parser.add_argument("--device", choices=("C", "D"), default="C")
    parser.add_argument("--mode", choices=("PORTABLE_MODE", "STANDALONE_MODE"), default="PORTABLE_MODE")
    command = parser.add_subparsers(dest="command", required=True)
    tick = command.add_parser("tick")
    tick.add_argument("--scheduled", action="store_true")
    command.add_parser("status")
    command.add_parser("preflight")
    research_cmd = command.add_parser("research")
    research_cmd.add_argument("--public-alphabet", action="store_true")
    research_cmd.add_argument("--manifest", type=Path)
    research_cmd.add_argument("--original", type=Path)
    research_cmd.add_argument("--submissions", type=Path)
    research_cmd.add_argument("--model", action="store_true")
    for c in ("retry", "approve-research"):
        sub = command.add_parser(c)
        sub.add_argument("job")
        if c == "approve-research":
            sub.add_argument("--reviewer", required=True)
    forward_cmd = command.add_parser("approve-forward")
    forward_cmd.add_argument("validation_id")
    forward_cmd.add_argument("--reviewer", required=True)
    command.add_parser("moomoo-status")
    for name in ("replay", "queue-replay"):
        replay_cmd = command.add_parser(name)
        replay_cmd.add_argument("--bars", type=Path)
        replay_cmd.add_argument("--provenance", type=Path)
        replay_cmd.add_argument("--paper", action="store_true")
        if name == "queue-replay":
            replay_cmd.add_argument("--after")
        else:
            replay_cmd.add_argument("--event-hypothesis", help="run the reviewed event's exact 20-session window")
            replay_cmd.add_argument("--dsa-python", type=Path, help="use the installed native DSA interpreter for the event")
    command.add_parser("backup").add_argument("dest", type=Path)
    restore_cmd = command.add_parser("restore")
    restore_cmd.add_argument("source", type=Path)
    restore_cmd.add_argument("dest", type=Path)
    serve_cmd = command.add_parser("serve")
    serve_cmd.add_argument("--port", default=8765, type=int)
    bridge_cmd = command.add_parser("sync-native")
    bridge_cmd.add_argument("--watch", action="store_true")
    bridge_cmd.add_argument("--fixture", action=argparse.BooleanOptionalAction, default=None,
                            help="use synthetic data for observed GOOGL analysis requests")
    bridge_cmd.add_argument("--since", help="accept native tasks created on or after this ISO 8601 timestamp")
    return parser.parse_args()


def main():
    args = arguments()
    if args.device == "D" and sys.platform != "win32":
        raise SystemExit("Xandy core evidence requires Windows")
    if args.device == "C" and args.mode == "STANDALONE_MODE":
        raise SystemExit("STANDALONE_MODE requires Xandy")
    root = args.root.resolve()
    store.init(root)
    action = args.command
    run_id = now().strftime("%Y%m%dT%H%M%S") + "-" + action + "-" + uuid.uuid4().hex[:8]
    dest = root / "runs" / run_id
    started = perf_counter()
    scope = SCOPE["research"] if action == "research" else SCOPE["workflow"]
    fixture = args.device == "C" and action not in ("research", "replay")
    if action in ("sync-native", "approve-forward", "moomoo-status") or (
            action in ("tick", "serve") and (root / "native-sync.json").is_file()):
        scope = SCOPE["native"]
    if action == "replay":
        if args.bars and args.paper:
            raise SystemExit("historical price data cannot enter fixture paper execution")
        fixture = args.bars is None
        scope = SCOPE["workflow"] if args.paper else SCOPE["bridge"]
    details = {"argv": [sys.executable, *sys.argv], "artifact_dir": str(dest)}
    status = "failed"
    try:
        if action == "tick":
            from bridge import configured_tick
            data = configured_tick(root, offline=args.mode == "STANDALONE_MODE")
            data["trigger"] = ("windows_task_scheduler" if args.device == "D" else "schedule_emulation") if args.scheduled else "manual"
        elif action == "status":
            data = store.status(root)
        elif action == "preflight":
            data = preflight(root)
        elif action == "retry":
            data = {"queued": store.retry(root, args.job)}
        elif action == "approve-research":
            data = {"approval": store.approve(root, args.job, args.reviewer)}
        elif action == "approve-forward":
            if args.device != "D":
                raise ValueError("模拟策略审批须在 Xandy 登记")
            from forward import approve
            data = {"approval": approve(root, args.validation_id, args.reviewer)}
        elif action == "moomoo-status":
            if args.device != "D" or args.mode == "STANDALONE_MODE":
                raise ValueError("用 Xandy 的联网模式验证模拟账户权限")
            from forward import inspect
            data = inspect(root)
        elif action == "research":
            if args.public_alphabet:
                if args.original is None:
                    data = store.enqueue(root, "discover", "discover:alphabet-2025q3", {"model": args.model})
                else:
                    data = submit(root, research.alphabet(root / "sources", args.original, args.submissions), args.model)
            elif args.manifest and args.original:
                data = submit(root, research.snapshot(root / "sources", read(args.manifest), args.original.read_bytes()), args.model)
            else:
                raise ValueError("specify --public-alphabet or --manifest with --original")
        elif action == "replay":
            with store.operation(root, run_id):
                data = replay(root, dest, run_id, args)
        elif action == "queue-replay":
            if bool(args.bars) != bool(args.provenance) or (args.bars and args.paper):
                raise ValueError("queue needs a price/provenance pair, paper is reserved for fixtures")
            inputs = {"paper": args.paper, "after": args.after}
            if args.bars:
                inputs.update(bars=str(args.bars.resolve().relative_to(root)), provenance=str(args.provenance.resolve().relative_to(root)))
            key = "replay:" + digest(canonical(inputs).encode())[:24]
            data = store.enqueue(root, "replay", key, inputs, args.after)
        elif action == "backup":
            data = archive(root, args.dest)
        elif action == "restore":
            data = restore(args.source, args.dest)
        elif action == "sync-native":
            from bridge import cycle
            profile = root / "native-sync.json"
            previous = read(profile) if profile.is_file() else {}
            since = instant(args.since or previous["since"]) if args.since or "since" in previous else now()
            native_fixture = args.fixture if args.fixture is not None else previous.get("fixture", False)
            fixture = native_fixture
            if previous.get("fixture", native_fixture) != native_fixture and args.since is None:
                since = now()
            save(profile, {"since": since.isoformat(), "fixture": native_fixture})
            data = cycle(root, since, offline=args.mode == "STANDALONE_MODE", fixture=native_fixture)
        elif action == "serve":
            from workbench import serve
            server = serve(root, args.port, args.device, args.mode)
            data = {"address": f"http://127.0.0.1:{server.server_port}", "pid": os.getpid()}
        else:
            raise ValueError(action)
        details["result"] = ({key: len(val) for key, val in data.items()} if action == "status" else data)
        status = data.get("state", "ok") if isinstance(data, dict) else "ok"
        print(canonical(data), flush=True)
        if action == "tick" and status == "failed":
            raise SystemExit(1)
    except Exception as exc:
        details["error"] = str(exc)
        details["traceback"] = traceback.format_exc()
        raise
    finally:
        details["seconds"] = round(perf_counter() - started, 3)
        details["free_bytes"] = shutil.disk_usage(root).free
        details["new_paid_service_calls"] = 0 if action in ("replay", "backup", "restore", "status", "serve") else None
        record = evidence(root, run_id, scope, status, details, device=args.device, mode=args.mode, fixture=fixture)
        print(str(record), file=sys.stderr, flush=True)
    if action == "serve":
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
    elif action == "sync-native" and args.watch:
        try:
            while True:
                time.sleep(5)
                from bridge import configured_tick
                data = configured_tick(root, offline=args.mode == "STANDALONE_MODE")
                if data["imported"] or data["state"] != "idle":
                    cycle_id = now().strftime("%Y%m%dT%H%M%S") + "-native-" + uuid.uuid4().hex[:8]
                    print(canonical(data), flush=True)
                    evidence(root, cycle_id, scope, data["state"], data,
                             device=args.device, mode=args.mode, fixture=fixture)
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
