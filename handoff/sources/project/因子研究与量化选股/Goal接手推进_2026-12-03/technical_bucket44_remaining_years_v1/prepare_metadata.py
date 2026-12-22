"""Freeze 2012–2025 bucket44 metadata and exact original-method samples; no quotes."""
from pathlib import Path
import ast,json,importlib.util,hashlib
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;SOURCE=GOAL/'technical2011_bucket44_v1'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(p,x):
 with p.open('x') as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def once(s,a,b):assert s.count(a)==1,a;return s.replace(a,b)
def generic_main():
 raw=(SOURCE/'prepare.py').read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='main');code=ast.get_source_segment(raw,node)
 changes=[('states.shape==(252,21052)',"states.shape==(len(idx['appointments']),21052)"),('len(days)==252',"len(days)==len(idx['appointments'])"),("src=src.replace(\"'2010-01-01'\",\"'2011-01-01'\").replace(\"'2009-07-01'\",\"'2010-07-01'\")","src=src.replace(\"'2010-01-01'\",repr(YEAR+'-01-01')).replace(\"'2009-07-01'\",repr(str(int(YEAR)-1)+'-07-01'))")]
 for a,b in changes:code=once(code,a,b)
 # Status/rule descriptions only; numerical/sample algorithms are unchanged.
 code=code.replace('PRESPECIFIED_BEFORE_MARKET_PARTS_2011_BUCKET44','PRESPECIFIED_BEFORE_MARKET_PARTS_BUCKET44')
 return code,changes

def main():
 full=json.loads((GOAL/'technical_full_history_scope_v1/SCOPE_READY.json').read_bytes());assert full['planned_keys']==3243359220
 code,changes=generic_main();jobs=[]
 for year in map(str,range(2012,2026)):
  own=HERE/year;own.mkdir();spec=importlib.util.spec_from_file_location('_metadata_'+year,SOURCE/'prepare.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);m.HERE=own;m.YEAR=year
  exec(compile(code,str(SOURCE/'prepare.py')+':generic_year_metadata','exec'),vars(m))
  try:m.main()
  except Exception as error:
   save(own/'NOT_READY.json',dict(status='METADATA_PREPARATION_FAILED_NOT_READY',error=repr(error),year=year,effects=False));jobs.append(dict(year=year,ready=False,error=repr(error)));continue
  scope=json.loads((own/'SCOPE_READY.json').read_bytes());pre=json.loads((own/'PRESPECIFIED_READY.json').read_bytes());target=json.loads((own/'TARGETS.json').read_bytes());assert not any(x['requires_overlay'] for x in scope['overlay_reassessment'])
  # Current frozen catalog explicitly has no applicable bucket44 namespace2 record.
  overlay=save(own/'OVERLAY_ASSESSMENT.json',dict(year=year,bucket=44,applicable_records=[x for x in scope['overlay_reassessment'] if x['bucket']==44],all_frozen_catalog_records=scope['overlay_reassessment'],namespace2_required=False,basis='Intersect frozen ordinary catalog native/bucket/ordinary_first with exact year targets; full catalog retained, no reliance on 2011 inference',no_ns2_ready_claim_for_other_buckets=True,price_body_reads=0,effects=False))
  for name in ['expected.py','adapter.py']:
   text=(SOURCE/name).read_text();text=text.replace("BASE=HERE.parent.parent",f'BASE=Path({str(BASE)!r})');text=text.replace("'2011'",repr(year)).replace("'2011-12-31'",repr(year+'-12-31')).replace('.2011.',f'.{year}.')
   if name=='expected.py':
    text=once(text,"len(rows)==39 and len(stc_rows)==13 and len(leaves)==52 and len({tuple(x['key']) for x in rows+stc_rows})==52","len(rows)==3*len(coordinates) and len(stc_rows)==len(coordinates) and len(leaves)==4*len(coordinates) and len({tuple(x['key']) for x in rows+stc_rows})==4*len(coordinates)")
    text=once(text,'sample_cases=52','sample_cases=4*len(coordinates)')
   compile(text,str(own/name),'exec');(own/name).write_text(text)
  yearjobs=[dict(native=int(n),dates=len(ds),keys=316*len(ds)) for n,ds in target['targets'].items()];save(own/'QUEUE.json',dict(year=year,bucket=44,jobs=yearjobs,execution_registered=False,effects=False))
  jobs.append(dict(year=year,ready=True,scope=pin(own/'SCOPE_READY.json'),prespecified=pin(own/'PRESPECIFIED_READY.json'),target=pin(own/'TARGETS.json'),overlay=overlay,keys=scope['component_keys'],natives=len(yearjobs),sample_coordinates=pre['sample_coordinates'],sample_cases=pre['sample_cases'],prepared_bytes=scope['prepared_bytes'],unknown=scope['census_counts'].get('UNKNOWN'),runtime_ready=False))
 save(HERE/'JOBS.json',dict(status='METADATA_AND_CODE_ONLY_NO_QUOTES_OR_ORACLE',bucket=44,years=jobs,total_keys=sum(x.get('keys',0) for x in jobs),price_body_reads=0,formula_calls=0,real_execution=False,formal_increment=0,effects=False));save(HERE/'ADAPTATION.json',dict(metadata_source=pin(SOURCE/'prepare.py'),metadata_main_changes=changes,expected_source=pin(SOURCE/'expected.py'),adapter_source=pin(SOURCE/'adapter.py'),fullscope=pin(GOAL/'technical_full_history_scope_v1/SCOPE_READY.json'),sample_algorithm='Original metadata_boundaries/sample_selection; only year/prior-July literals vary',efficacy_authorized=False,effects=False))
if __name__=='__main__':main()
