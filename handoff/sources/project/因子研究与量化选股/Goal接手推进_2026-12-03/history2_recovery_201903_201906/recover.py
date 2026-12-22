"""Preserve two committed months; original month kernel computes only remaining two."""
from pathlib import Path
import sys,json,hashlib,gzip,ast
HERE=Path(__file__).resolve().parent;BASE=HERE.parents[1];PIPE=BASE/'本地自动流水线_2026-12-03';ORIGINAL=PIPE/'history2_rolling_batches_v1'
sys.path.insert(0,str(ORIGINAL));import rolling as r
MONTHS=('201903','201904','201905','201906');OLD=ORIGINAL/'runs/201903_201906';OUT=HERE/'calculation'
def pin(p):
 b=p.read_bytes();return dict(bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def setup():
 source=HERE/'SOURCE_PINS.json'
 for name,digest in json.loads(source.read_bytes()).items():assert hashlib.sha256(Path(name).read_bytes()).hexdigest()==digest,'SOURCE_DRIFT'
 r.configure(MONTHS,OLD);r.w.OUT=OUT
 retained=json.loads((HERE/'RETAINED.json').read_bytes())
 for period,refs in retained.items():
  for kind,ref in refs.items():assert pin(OUT/'compute'/f'{period}.{kind}.json.gz')==ref,'RETAINED_DRIFT'
 return retained

def preflight():
 retained=setup();e=json.loads((OUT/'EXPECTED_READY.json').read_bytes())
 for month in MONTHS:
  dto,_,_=r.month_dto.load(OLD/'prepared',month)
  expected=r.compressed_member(OUT/'expected'/f'{month}.json',e['members'][month])['rows'];assert len(expected)==48
  if month in retained:
   got=r.compressed_member(OUT/'compute'/f'{month}.rows.json',retained[month]['rows']);rows=got['rows'];task=dto['task']
   assert len(rows)==len({(x['period_id'],x['source_id'],x['security_id']) for x in rows})==r.w.TOTAL[month]
   assert {(x['source_id'],x['security_id']) for x in rows}=={(s,n) for n in task['output_ids'] for s in (r.w.v2.MEAN,r.w.v2.RD)}
 return dict(status='TWO_RETAINED_MONTH_PAYLOADS_AND_ALL_EXPECTATIONS_PREFLIGHT_PASSED',retained_months=list(retained),missing_months=['201905','201906'],retained_keys=sum(r.w.TOTAL[m] for m in retained),effects=False)
def compute():
 retained=setup();raw=Path(r.w.__file__).read_bytes()
 node,=(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='compute')
 source=ast.get_source_segment(raw.decode(),node)
 needle='    for p in MONTHS:\n';assert source.count(needle)==1
 source=source.replace(needle,needle+"        if p in RETAINED:\n            ledger[p]=RETAINED[p]\n            continue\n")
 assert source.count('rows=10328,pid=')==1
 source=source.replace('rows=10328,pid=','rows=sum(TOTAL.values()),pid=')
 r.w.RETAINED=retained;exec(compile(source,str(r.w.__file__)+':retained_month_resume','exec'),vars(r.w));r.w.compute()
if __name__=='__main__':
 if sys.argv[1]=='preflight':print(json.dumps(preflight()))
 elif sys.argv[1]=='compute':compute()
 elif sys.argv[1]=='check':setup();r.w.check()
 else:raise ValueError('phase')
