"""Register only the four frozen artificial experiments with scheduler v2."""
from pathlib import Path
import re
import sys

from common import FAMILY, HERE, MIB, STAGE, doc, publish, read, sha


def register():
    python = Path(sys.executable)
    binary = python.read_bytes()
    executable = {"path": str(python), "bytes": len(binary), "sha256": sha(binary)}
    output_root = HERE / "synthetic_outputs"
    output_root.mkdir(exist_ok=True)
    state_root = HERE / "synthetic_state"
    pin = lambda name: read(HERE / name, 8*MIB)[0]
    limit = {"rss_bytes": 1024*MIB, "threads":2, "output_bytes":8*MIB, "timeout_seconds":25}
    _, frozen = doc(HERE / "frozen_dependencies.json")
    producer_pins = [pin("calculate.py"),pin("supply.py"),pin("common.py"),pin("frozen_dependencies.json"),
                     frozen["c38"],frozen["c47"],frozen["c86"],frozen["d67"],*frozen["support"]]
    entries, tasks = [], []
    header = {"schema_version":1,"stage":STAGE,"efficacy_authorized":False}
    for path in sorted((HERE/"synthetic_inputs").glob("*_expected.json")):
        name = path.name.removesuffix("_expected.json")
        inp = HERE/"synthetic_inputs"/(name+".json")
        out = output_root/(name+".json")
        def entry(role, program, tail, pins):
            argv = [str(python),"-B","-u",str(HERE/program)]
            stanza = dict(role=role,argv_prefix=argv,pins=[executable,*pins],tail_regex=[re.escape(x) for x in tail],
                          checkpoint_safe=False,cwd=str(HERE),limits=limit,
                          output_schema="declared_outputs_v1" if role=="compute" else "validator_receipt_v1")
            if role=="compute":
                stanza["output_args"] = [2]
            entries.append(stanza)
            return argv+tail
        command = entry("compute","calculate.py",["--synthetic",str(inp),str(out)],producer_pins)
        check = entry("check","check.py",[str(path),str(inp),str(out)],[pin("check.py"),pin("common.py")])
        tasks.append(dict(id="mom2_"+name,family=FAMILY,dependencies=[],command=command,check_command=check,
                          cwd=str(HERE),inputs=[pin(inp.relative_to(HERE)),pin(path.relative_to(HERE))],
                          outputs=[str(out)],resume_policy="fresh_only",resource_class="production",
                          timeout_seconds=25,max_attempts=1))
    limits = {k:v for k,v in limit.items() if k!="timeout_seconds"}
    publish(HERE/"synthetic_policy.json",dict(header,state_dir=str(state_root),output_roots=[str(output_root)],
                                             entries=entries))
    publish(HERE/"synthetic_tasks.json",dict(header,resource_limits={
        "production_slots":2,"comparison_slots":1,"memory_budget_bytes":3*1024*MIB,"min_free_disk_bytes":8*1024*MIB,
        "classes":{role:dict(limits,lane=role) for role in ("production","comparison")}},tasks=tasks))


if __name__ == "__main__":
    register()
