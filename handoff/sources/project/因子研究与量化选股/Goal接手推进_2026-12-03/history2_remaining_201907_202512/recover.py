"""Original prepared/expected/compute/check phases for untouched remaining waves."""
from pathlib import Path
import sys,json,hashlib
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
for name,digest in json.loads((HERE/'SOURCE_PINS.json').read_bytes()).items():assert hashlib.sha256(Path(name).read_bytes()).hexdigest()==digest,'SOURCE_DRIFT'
sys.path.insert(0,str(PIPE/'history2_rolling_batches_v1'));import rolling as r
phase,tag=sys.argv[1:];plan=json.loads((HERE/'PLAN.json').read_bytes());matches=[x for x in plan['waves'] if x['tag']==tag];assert len(matches)==1;months=tuple(matches[0]['months']);assert list(months) in r.WAVES and min(months)>='201907'
root=HERE/'runs'/tag;root.mkdir(parents=True,exist_ok=True)
if phase=='prepare':r.prepare_wave(months,root)
else:
 r.configure(months,root);r.w.OUT.mkdir(exist_ok=True);{'expected':r.w.expected,'compute':r.w.compute,'check':r.w.check}[phase]();r.limits(root)
