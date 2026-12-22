"""Project the frozen activation graph into a separate disabled checkpoint policy."""
from copy import deepcopy
from pathlib import Path
import json
import re
import sys

from adapter import HERE, V1, input_refs, pin
from checkpoint import create
from worker import packed


def save(name, value):
    create(HERE / name, packed(value))
    return pin(HERE / name)


def main():
    source = json.loads((V1 / "activation_preview.json").read_bytes())
    policy = json.loads((V1 / "scheduler_preview_policy.json").read_bytes())
    scope = json.loads(Path(source["scope"]["path"]).read_bytes())
    full = json.loads((V1 / "scheduler_preview_full.json").read_bytes())
    rep_names = {t["id"] for t in json.loads((V1 / "scheduler_preview_representative.json").read_bytes())["tasks"]}
    assert source["real_enabled"] is False and len(source["tasks"]) == len(full["tasks"]) == 126
    assert sum(scope["target_counts"][b][m] for b in scope["target_counts"]
               for m in scope["target_counts"][b]) == 489677
    assert len(scope["comparison"]["sample_keys"]) == 12352
    assert len(rep_names) == 3
    output = HERE / "future_outputs_v2"
    activation_path = HERE / "activation_preview.json"
    adapter = HERE / "adapter.py"
    newcode = [pin(adapter), pin(HERE / "checkpoint.py")]
    prefix = [str(Path(sys.executable)), "-B", "-u", str(adapter)]
    renamed = {task["output"]: str(output / name) for name, task in source["tasks"].items()}
    for task in source["tasks"].values():
        task["output"] = renamed[task["output"]]
        if "references" in task:
            task["references"] = [renamed[p] for p in task["references"]]
    source["project_version"] = scope["project_version"]
    source["state_dir"] = str(HERE / "isolated_scheduler_state_v2")
    source["code"].extend(newcode)
    activation_pin = save(activation_path.name, source)
    for entry in policy["entries"]:
        entry["checkpoint_safe"] = entry["role"] == "compute"
        entry["argv_prefix"] = prefix
        entry["pins"].extend(newcode)
        entry["cwd"] = str(HERE)
        entry["tail_regex"][1] = re.escape(str(activation_path))
        entry["tail_regex"][3] = re.escape(str(output)) + r"/beta\.[0-9a-z\-.]+"
    policy["state_dir"] = str(HERE / "isolated_scheduler_state_v2")
    policy["output_roots"] = [str(output)]
    for task in full["tasks"]:
        data = source["tasks"][task["id"]]
        task["command"] = [*prefix, "compute", str(activation_path), task["id"], data["output"]]
        task["check_command"] = [*prefix, "check", str(activation_path), task["id"], data["output"]]
        task["cwd"] = str(HERE)
        task["inputs"] = [activation_pin if r["path"] == str(V1 / "activation_preview.json") else r for r in task["inputs"]]
        task["outputs"] = [data["output"]]
        task["resume_policy"] = "checkpoint"
        task["max_attempts"] = 2
    rep = deepcopy(full)
    rep["tasks"] = [t for t in full["tasks"] if t["id"] in rep_names]
    summary = {k: save(n, v) for k, n, v in (
        ("full", "scheduler_preview_full.json", full),
        ("representative", "scheduler_preview_representative.json", rep),
        ("policy", "scheduler_preview_policy.json", policy),
    )}
    summary["representative_inputs"] = {
        t["id"]: input_refs(scope, source["tasks"][t["id"]]) for t in rep["tasks"]
    }
    save("PREVIEW_BINDINGS.json", summary)
    print(json.dumps({"tasks": len(full["tasks"]), "representative": len(rep["tasks"]),
                      "real_enabled": source["real_enabled"]}))


if __name__ == "__main__":
    main()
