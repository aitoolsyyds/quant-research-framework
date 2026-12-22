"""Exercise exactly the fiscal checker's scheduler/PID join with artificial outputs."""

import json
import os
from pathlib import Path
import sys

from configure import ADAPTERS, HEADER, write


def main():
    action, output, mode = sys.argv[1:]
    out = Path(output)
    task_id = os.environ["PIPELINE_TASK_ID"]
    if action == "compute":
        out.mkdir()
        producer = os.getpid() if mode == "native" else os.getppid()
        write(out/"attempt.json",{"pid":producer,"origin":"ARTIFICIAL"})
        write(out/"commit.json",{"keys":["fictional-factor","fictional-security"],"value":7})
        return
    if action != "check":
        raise ValueError("SYNTHETIC_ADAPTER_MODE")
    sys.path.insert(0,str(ADAPTERS))
    from check_fiscal import native_compute_exit
    native, attempt = native_compute_exit(task_id,out)
    terminal = json.loads(Path(native["path"]).read_bytes())
    if terminal["schema_version"] != 2 or terminal["pid"] != terminal["adapter_pid"]:
        raise ValueError("SYNTHETIC_MISSING_ADAPTER_IDENTITY")
    if terminal["pid"] == terminal["supervisor_pid"] or not terminal["claim_token"]:
        raise ValueError("SYNTHETIC_SUPERVISOR_PID_NOT_ADAPTER_PID")
    from configure import document
    for local_proof in terminal["proofs"].values():
        if document(local_proof["path"])[1] != local_proof:
            raise ValueError("SYNTHETIC_PROOF_PIN_DRIFT")
    payload, artifact = document(out/"commit.json")
    if payload["value"] != 7:
        raise ValueError("SYNTHETIC_ORACLE_MISMATCH")
    def count(kind):
        return {"mode":kind,"checked":1,"expected":1,"differences":0}
    receipt = {"schema_version":1,"task_id":task_id,"task_identity":os.environ["PIPELINE_TASK_IDENTITY"],
        "status":"passed","complete":True,"scope":HEADER | {"family":"FISCAL162-SYNTHETIC","origin":"ARTIFICIAL"},
        "observed":{"counts":{"structure":count("full"),"numeric":count("prespecified_sample")},
                      "versions":{"fixture":"runtime-native-join-v1"},"pins":[native,attempt,artifact]},
        "comparison":{"mode":"exact","passed":True},"limitations":["synthetic fixture only"],
        "artifacts":[artifact]}
    write(Path(os.environ["PIPELINE_RECEIPT"]),receipt)


if __name__ == "__main__":
    main()
