"""Audit the existing fiscal factory's pilot controls without running its calculator."""

from hashlib import sha256
import json
import os
from pathlib import Path
import sys

from configure import ADAPTERS, BASE, PILOT, checked, require


def inspect(binding):
    # The frozen D111 setup also reads this exact small date/ID/eligibility-mask NPZ.
    ctl = BASE.parent/"中控/新中控接手_2026-12-01"
    axis_path = ctl/"财报162全历史资格轴与首月事前样本中控冻结_v1.json"
    axis = checked({"path":str(axis_path),"bytes":axis_path.stat().st_size,
                    "sha256":"4a520aa853f4cb9ae40b014ad0b62d929b6e173f5001f3b2cc646b849bdbb321"})["axis"]
    allowed_axis = Path(axis["path"])
    audit_counts = {"axis_opens":0,"body_opens":0,"write_opens":0}
    forbidden = {".parquet",".gz",".zip",".zst",".csv",".arrow",".npz",".pkl",".pickle"}

    def guard(event, args):
        if event == "open" and isinstance(args[0],(str,bytes,os.PathLike)):
            path = Path(os.fsdecode(args[0])).absolute()
            require(not any("dependency_windows" in name for name in path.parts),"PROHIBITED_DEPENDENCY")
            flags = args[2]
            if flags & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_APPEND|os.O_TRUNC):
                audit_counts["write_opens"] += 1
                raise ValueError(f"PREFLIGHT_WRITE {path}")
            if path == allowed_axis:
                audit_counts["axis_opens"] += 1
            elif path.suffix in forbidden:
                audit_counts["body_opens"] += 1
                raise ValueError(f"PREFLIGHT_NUMERIC_BODY {path}")
        elif event in {"subprocess.Popen","os.system","os.exec","os.posix_spawn","socket.connect"}:
            raise ValueError(f"PREFLIGHT_SIDE_EFFECT {event}")

    sys.path.insert(0,str(ADAPTERS))
    sys.addaudithook(guard)
    from entry import config, fiscal_context
    profile = binding["profiles"]["pilot"]
    adoption = profile["adoption"]
    _, policy = config(Path(adoption["path"]),adoption["sha256"],execution=True)
    require(policy["fiscal_pairs"] == [["201104","201105"]], "UNEXPECTED_PILOT_POLICY")
    _, _, runtime, _, _, bundle = fiscal_context(policy,["201104","201105"],execution=True)
    plan = bundle["calculation_plan"]
    prepared = runtime.pins
    expected = binding["pilot"]
    require(len(prepared) == len({p["path"] for p in prepared}) == expected["prepared_objects"]
            and sum(p["bytes"] for p in prepared) == plan["read_once_prepared_bytes"] == expected["prepared_bytes"]
            and plan["month_keys"] == expected["expected_keys"]
            and bundle["independent_ready"] == expected["independent_ready"]
            and all(row["sample_keys"] == 2916 for row in plan["months"].values())
            and plan["effects"] is bundle["effects"] is False, "PILOT_PREFLIGHT_DRIFT")
    digest = sha256(json.dumps(prepared,sort_keys=True,ensure_ascii=False,separators=(",",":")).encode()).hexdigest()
    return {"stage":"calculation_correctness_only","scope":PILOT,"pid":os.getpid(),
            "month_keys":{key:val["total_keys"] for key,val in plan["months"].items()},
            "month_key_sha256":{key:val["key_sha256"] for key,val in plan["months"].items()},
            "sample_key_sha256":{key:val["sample_key_sha256"] for key,val in plan["months"].items()},
            "keys":plan["month_keys"],"sample_keys":5832,"prepared_objects":len(prepared),
            "prepared_bytes":plan["read_once_prepared_bytes"],"prepared_pins_sha256":digest,
            "axis":axis,"python_open_audit":audit_counts,
            "producer_called":False,"validator_called":False,"effects":False}


if __name__ == "__main__":
    binding = json.loads(Path(sys.argv[1]).read_bytes())
    print(json.dumps(inspect(binding),ensure_ascii=False,sort_keys=True),flush=True)
