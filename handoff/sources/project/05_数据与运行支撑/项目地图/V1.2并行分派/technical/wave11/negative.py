"""Reject a corrupted private checkpoint through the same native production entry."""
import sys
from common import *
from run import engine


def check():
    out=HERE/"negative_checkpoint"
    frame=out/str(NATIVE)/"source_frame"
    frame.mkdir(parents=True)
    audit(load(HERE/"MANIFEST.json")["calendar"]["path"])
    for name in ("BOUNDARY.json","window_manifest.json","window.parquet"):
        path=SOURCE/name
        data=path.read_bytes()
        if name=="window.parquet":
            corrupt=bytearray(data)
            corrupt[len(corrupt)//2]^=1
            data=bytes(corrupt)
        with (frame/name).open("xb") as f:
            f.write(data)
    lane,_,req,_,targets,days,_=engine("candidate")
    try:
        lane.run(req,out,appointments=targets["appointments"],targets={NATIVE:days},stop_after=1)
    except ValueError as error:
        reason=str(error)
        need("WINDOW" in reason and ("SHA" in reason or "HASH" in reason),"EXPECTED_FROZEN_FRAME_HASH_REJECTION "+reason)
    else:
        raise ValueError("CORRUPTED_CHECKPOINT_WAS_ACCEPTED")
    need(not list((out/str(NATIVE)).glob("block_*")) and not (out/"READY.json").exists(),"NO_COMMIT_ON_CHECKPOINT_DRIFT")
    evidence=save(HERE/"NEGATIVE_RESULT.json",dict(status="PASS_CORRUPTED_PRIVATE_SEAL_REJECTED",
          observed_native_failure=reason,output_keys=0,source_frame_official_modified=False,
          attempt=[str(PY),"-B","-u",str(Path(__file__).resolve())]))
    print(raw(evidence).decode())


if __name__=="__main__":
    check()
