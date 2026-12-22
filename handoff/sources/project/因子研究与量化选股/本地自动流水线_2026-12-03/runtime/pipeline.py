"""Local fiscal calculation runtime. Planning and scope activation are separate."""

import argparse
import os
from pathlib import Path
import subprocess
import sys

from configure import HERE, ADAPTERS, PILOT, checked, control_bytes, document, header, require


def bundle_binding(directory):
    directory = directory.resolve()
    require(directory.parent == HERE and directory.name.startswith("bundle_v"),"RUNTIME_BUNDLE_PATH")
    binding, _ = document(directory/"binding.json")
    header(binding)
    require(Path(binding["state_dir"]) == HERE/"state" and binding["pilot"]["id"] == PILOT,
            "RUNTIME_STATE_OR_PILOT_SCOPE")
    return binding


def argv_for(binding, name, command):
    profile = binding["profiles"][name]
    if command in {"run","resume"}:
        enabled = checked(profile["adoption"])
        require(profile["execution_enabled"] is enabled["execution_enabled"] is True,
                "QUEUE_DISABLED_PENDING_PROGRAM_ACCEPTANCE")
    tasks = checked(profile["config"])
    registry = checked(profile["registry"])
    require(len(tasks["tasks"]) == profile["tasks"] and registry["state_dir"] == binding["state_dir"]
            and all(t["family"] == "FISCAL162" and t["id"] in binding["registered_fiscal_scopes"]
                    for t in tasks["tasks"]), "RUNTIME_QUEUE_SCOPE")
    if name == "pilot":
        require([t["id"] for t in tasks["tasks"]] == [PILOT], "ONLY_PILOT_MAY_RUN")
    ready = checked(binding["upstream"]["scheduler_ready"])
    manifest = checked(ready["manifest"])
    require(all(control_bytes(ref["path"])[1] == ref for ref in manifest["files"] if ref["path"].endswith(".py")),
            "FROZEN_SCHEDULER_CODE_DRIFT")
    return [sys.executable,"-B","-u",ready["entry"]["path"],"--config",profile["config"]["path"],
            "--policy",profile["registry"]["path"],command]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("command",choices=("plan","preflight","run","status","pause","resume","recover","serve"))
    p.add_argument("--profile",choices=("pilot","queue"),default="pilot")
    p.add_argument("--bundle",type=Path,default=HERE/"bundle_v1")
    p.add_argument("--port",type=int,default=8765)
    a = p.parse_args()
    binding = bundle_binding(a.bundle)
    if a.command == "serve":
        from progress import serve
        return serve(binding,a.port)
    if a.command == "preflight":
        require(a.profile == "pilot","PREFLIGHT_ONLY_PILOT")
        return subprocess.run([sys.executable,"-B","-u",str(HERE/"preflight.py"),
            str(a.bundle.resolve()/"binding.json")],cwd=ADAPTERS,shell=False).returncode
    argv = argv_for(binding,a.profile,a.command)
    os.execv(argv[0],argv)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ValueError,KeyError,TypeError,OSError) as exc:
        print(str(exc),file=sys.stderr)
        raise SystemExit(2)
