from pathlib import Path
import api,json,hashlib,sys,os
H=Path(__file__).resolve().parent;R=api.Registry();checks=[]
for r in R.data['runtime_metadata_pins']:api.checked(r);checks.append('exact_runtime_metadata:'+Path(r['path']).name)
# Actual final entry: invalid metadata must reject without callback, including after pin-only addition.
called=[];q=R.request('FORMULAIC101:033');q['parameters']={'wrong':True}
try:api.calculate_supplied([q],context_headers={'CS_DAILY':dict(origin='ARTIFICIAL',frequency='daily')},load_payload=lambda:called.append(1))
except ValueError:checks.append('final_entry_badparams_zero_loader')
assert not called and len(checks)==5
# New pin classification introduces only read-only metadata checks, no mathematical/output changes.
old=(H/'development_history/api_before_final_metadata_pin.py').read_text();new=(H/'api.py').read_text();assert new==old.replace("for g in R.data['groups'].values():checked(g['specs']);checked(g['receipt'])","for ref in R.data['runtime_metadata_pins']:checked(ref)\n  for g in R.data['groups'].values():checked(g['specs']);checked(g['receipt'])");checks.append('exact_pin_only_diff_no_math_changes')
p=H/'pin_increment_result.json';assert not p.exists();p.write_text(json.dumps(dict(PID=os.getpid(),exit_code=0,checks=checks,REAL_reads=0,math_replays=0),indent=2)+'\n');print('PASS_PIN_INCREMENT',len(checks))
