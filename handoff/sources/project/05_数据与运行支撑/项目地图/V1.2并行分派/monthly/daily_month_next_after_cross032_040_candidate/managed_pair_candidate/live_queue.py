"""Refresh only this new stage's queue with the exact original 905/663 reader."""
from hashlib import sha256
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
DONOR=HERE.parents[1]/"after_day905_month663_original_queue_readback/scan_current.py"
RAW=DONOR.read_bytes()
SHA="deb7e313385983d9d8804f4834de6b6938f60cd78a2487f77b5df698409e6b82"
if sha256(RAW).hexdigest()!=SHA or DONOR.resolve()!=DONOR:
    raise ValueError("ORIGINAL_DAILY905_MONTH663_QUEUE_SOURCE_CHANGED")
mod={"__file__":str(DONOR),"__name__":"_actual_905_663_queue_for_new_stage"}
exec(compile(RAW,str(DONOR),"exec"),mod)
mod["HERE"]=HERE
sys.argv[:]=[str(DONOR),"scan"]
mod["main"]()
