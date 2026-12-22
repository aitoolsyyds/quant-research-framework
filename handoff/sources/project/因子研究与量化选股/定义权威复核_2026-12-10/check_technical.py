from pathlib import Path
import json,zipfile,yaml
from decimal import Decimal
P=Path(__file__).resolve().parent;ROOT=P.parent.parent
S=ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
cat=json.loads((S/'D_REAL统一计算入口_v46/catalog.json').read_text())['records']
z=zipfile.ZipFile(P/'talib_official_pinned.zip');names={n.split('/',1)[1]:n for n in z.namelist()if '/'in n}
out=[]
for sid,r in cat.items():
 if not sid.startswith('TALIB::'):continue
 name=sid.split('::')[1].lower();path=f'ta_codegen/input/{name}/{name}.yaml';row={'source_id':sid,'parameters':r['parameters'],'issues':[]}
 if path not in names:row['issues'].append('NO_OFFICIAL_YAML');out.append(row);continue
 d=yaml.safe_load(z.read(names[path]));opts=d.get('optional_inputs',[])or[];schema={p['name']:p for p in opts}
 row['author_defaults']={p['name']:p.get('default')for p in opts};row['nondefault']={};row['schema']=schema
 params=dict(r['parameters']);aliases={'timeperiod':'optInTimePeriod','fast':'optInFastPeriod','slow':'optInSlowPeriod','cycle':'optInCyclePeriod'}
 globals_={k:params.pop(k)for k in ['unstable_period','compatibility','auto_stabilization']if k in params}
 params={aliases.get(k,k):v for k,v in params.items()}
 row['global_settings']=globals_;row['normalized_parameters']={}
 for k,v in params.items():
  if isinstance(v,str):
   try:
    number=Decimal(v);v=int(number)if number==int(number)else float(number)
   except Exception:pass
  row['normalized_parameters'][k]=v
  if k not in schema:row['issues'].append('UNKNOWN_PARAMETER:'+k);continue
  spec=schema[k];default=spec.get('default')
  if default!=v:row['nondefault'][k]={'selected':v,'author_default':default}
  bounds=spec.get('range')
  if isinstance(bounds,list)and len(bounds)==2 and all(isinstance(a,(int,float))for a in bounds):
   if not isinstance(v,(int,float)):row['issues'].append('NONNUMERIC_BOUND_VALUE:'+k)
   elif not bounds[0]<=v<=bounds[1]:row['issues'].append('OUT_OF_RANGE:'+k)
  if spec.get('type')=='integer'and type(v)is not int:row['issues'].append('NONINTEGER:'+k)
 for k in schema:
  if k not in params:row['issues'].append('UNBOUND_PARAMETER:'+k)
 out.append(row)
(P/'technical_parameter_check.json').write_text(json.dumps(out,ensure_ascii=False,indent=2))
print('rows',len(out));print('nondefault',[(r['source_id'],r['nondefault'])for r in out if r.get('nondefault')]);print('issues',[(r['source_id'],r['issues'])for r in out if r['issues']])
