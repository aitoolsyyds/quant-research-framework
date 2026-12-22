import hashlib
import json
import os
import platform
import socket
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parent
UPSTREAM = {
    "daily": ("ZhuLinsen/daily_stock_analysis", "88b577ea1c8a94599ae5748b5b71c77ceb542bc0", "MIT"),
    "quant": ("qusong0627/QuantMind", "6648a33c959de6df00a720e9c392c36a56799832", "AGPL-3.0"),
    "vibe": ("HKUDS/Vibe-Trading", "2c4f208e0595a54173f68cdeb264f4709a719e21", "MIT"),
}


def now():
    return datetime.now(timezone.utc)


def instant(value):
    ts = datetime.fromisoformat(value)
    if ts.utcoffset() is None:
        raise ValueError("必须提供带时区的时间")
    return ts.astimezone(timezone.utc)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False, default=str)


def save(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False, default=str) + "\n"
    save_bytes(path, raw.encode("utf-8"))


def save_bytes(path, raw):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as file:
        tmp = Path(file.name)
        file.write(raw)
    try:
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)


def read(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def repo(key):
    path = Path(os.environ.get("IOS_UPSTREAM", HERE / "upstream")).resolve() / key
    rev = subprocess.check_output(["git", "-C", str(path), "rev-parse", "HEAD"], text=True).strip()
    if rev != UPSTREAM[key][1]:
        raise ValueError(f"{key} upstream commit mismatch: {rev}")
    return path


def worker(key, module, args, log, *, python=None):
    path = repo(key)
    package_root = path / "agent" if key == "vibe" else path
    env = {k: v for k, v in os.environ.items()
           if not k.upper().startswith(("APCA_", "ALPACA_", "BROKER_", "TRADING_", "IOS_MOOMOO_"))}
    env.update({"PYTHONPATH": str(package_root), "PYTHONUTF8": "1",
           "OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1", "MKL_NUM_THREADS": "1"})
    proc = subprocess.run([str(python or sys.executable), str(HERE / module), *map(str, args)],
                          cwd=HERE, env=env, capture_output=True, timeout=180)
    Path(log).write_bytes(proc.stdout + b"\n" + proc.stderr)
    if proc.returncode:
        raise RuntimeError(f"{key} failed ({proc.returncode}); see {log}")


def evidence(root, run_id, scope, status, details, *, device="C", mode="PORTABLE_MODE",
             activity="run", fixture=False):
    if device == "D" and sys.platform != "win32":
        raise ValueError("D 设备执行证据要求 Windows")
    rules = {
        "R01": {"state": "pass", "evidence": ["AGENTS.md", "知识图谱/graph.json", "Handoff 1.2"]},
        "R02": {"state": "pass", "evidence": [f"{run_id}.json"], "reason": "记录实际命令、宿主及结果"},
        "R03": {"state": "unverified", "reason": "数据授权、历史成分及完整 PIT 验收另需核验"},
        "R04": {"state": "unverified", "reason": "Xandy 独立运行、关闭 Xander 与 Windows 调度需实机证据"},
        "R05": {"state": "unverified", "reason": "Xandy 隔离执行及权限仍待实机验证"},
        "R06": {"state": "unverified", "reason": "仅记录实验及夹具审批，未批准业务策略"},
        "R07": {"state": "unverified", "reason": "本次仅覆盖记录中的命令和产物"},
    }
    root = Path(root).resolve()
    record = root / "evidence" / f"{run_id}.json"
    # Test fixtures for the execution layer on Cloud are implementation evidence.
    if device == "C" and fixture and ("S06" in scope or "S00" in scope):
        activity = "implementation"
    graph = read(PROJECT / "知识图谱" / "graph.json")
    report_path = record.with_suffix(".md")
    report_cmd = [sys.executable, str(PROJECT / "知识图谱" / "check.py"), "report", str(record)]
    save(record, {
        "version": graph["version"], "activity": activity, "scope": scope,
        "mode": mode, "devices": [device], "execution": "core" if device == "D" else "auxiliary",
        "run_id": run_id, "status": status, "fixture": fixture, "recorded_at": now().isoformat(),
        "host": socket.gethostname(), "platform": platform.platform(), "python": platform.python_version(),
        "details": details, "results": rules, "report_command": report_cmd,
    })
    proc = subprocess.run(report_cmd, capture_output=True)
    report_path.write_bytes(proc.stdout + proc.stderr)
    data = read(record)
    data["report_exit_code"] = proc.returncode
    save(record, data)
    return record
