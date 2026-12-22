from pathlib import Path
from contextlib import closing
import json,hashlib,sys,resource
HERE=Path(__file__).resolve().parent
BASE=HERE.parents[1];PIPE=BASE/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(HERE.parent/'fiscal_annual_overlap_full_audit'))
from run import load,SOURCE
m=load(SOURCE,'_baseline_repair');eng,unused=m.boot()
first=eng.JAN_READY;jan=json.loads(eng.read(first,eng.PUBLIC[first]))
root=BASE/'中控/新中控接手_2026-12-01/C117财报首两月真实事前独立预期中控限定验收_v1.json';accepted=json.loads(root.read_bytes());ref=accepted['ready'];raw=Path(ref['path']).read_bytes();assert hashlib.sha256(raw).hexdigest()==ref['sha256'] and len(raw)==ref['bytes'];two=json.loads(raw)
# Metadata overlay of unchanged already-frozen expectations, not new values.
merged=two|{'months':{'201001':jan,**two['months']}}
old=HERE/'first3_old_overlay.json';old.write_text(json.dumps(merged,ensure_ascii=False,indent=2))
o=HERE/'first3';o.mkdir();m.HERE=o;m.FROZEN=old;m.FROZEN_SHA=hashlib.sha256(old.read_bytes()).hexdigest();m.PERIODS=('201001','201002','201003');m.run();print('FIRST3_REPLAYED',flush=True)
#202012: predeclared C110 18-native scope. This is a new independent baseline replay,
#not a claim that all legacy202012 per-group sample keys coincide with C110.
hist=eng.load(eng.HIST,'_baseline202012_hist');carrier=eng.load(eng.CARRIER,'_baseline202012_carrier')
_,_,cards,_,_,_,flows=hist.scope();mods=hist.modules();scopes=eng.month_specs(json.loads(eng.read(eng.SAMPLE,eng.PUBLIC[eng.SAMPLE])),cards,('202012',))
ready_pin=two['inputs']['carrier_ready']
with closing(carrier.Carrier(ready_pin,'REAL')) as source:
    prior=eng.calculate(HERE/'202012_old_c110',source,scopes,hist,cards,mods,flows,'REAL',dict(carrier_ready=ready_pin))
old=HERE/'202012_old_c110/READY.json';o=HERE/'202012';o.mkdir();m.HERE=o;m.FROZEN=old;m.FROZEN_SHA=hashlib.sha256(old.read_bytes()).hexdigest();m.PERIODS=('202012',);m.run()
rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
(HERE/'DONE.json').write_text(json.dumps(dict(status='FIRST3_FROZEN_REPRODUCED_PLUS202012_C110_NEW_SCOPE_IMPACT',peak_rss_bytes=rss,scope_limit='202012C110 sample is independent predeclared scope; legacy group sample coverage not yet reconciled',effects=False),ensure_ascii=False,indent=2))
assert rss<=2*(1<<30)
