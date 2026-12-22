"""Metadata only: fixed62 blocks/246 finite dates; original stable canonical; old migration draft retained."""
from pathlib import Path
import hashlib,json,ast
H=Path(__file__).resolve().parent;G=H.parent
# Pins from frozen documents are preserved verbatim. No automatic path/pin migration.
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(p,j):
 with p.open('x')as f:json.dump(j,f,indent=2);f.write('\n')
if __name__=='__main__':
 old=G/'technical_finite188_20240103_candidate_v1';template=json.loads((old/'PLAN.json').read_text());year=json.loads((old/'REMAINING62_BLOCKS.json').read_text());original=G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1';req=json.loads((original/'requests/109467.json').read_text());catalog=json.loads(Path(req['component_catalog']['path']).read_text());gold=json.loads((original/'EXPECTED_READY.json').read_text())
 source_ids=template['sources'];pairs=[[s['source_id'],c]for s in catalog['sources']if s['source_id']in source_ids for c in s['components']];assert len(pairs)==209
 known=set(year['already_accepted_days'])|{'2024-01-03'};blocks=[]
 window=json.loads((G/'technical_finite_remaining_queue_v1/PLAN.json').read_text())['window'];refs={r['path']:r for r in template['source_pins']}
 # Migration-before successes remain immutable historical evidence; no formula replay.
 extra=[G/'ROOT_FINITE188_109467_20240103_ACCEPTANCE_V1.json',old/'RELEASE.json',old/'binding.py',old/'GROUP_RESULT.json',G/'technical_finite_remaining_queue_v1/recover.py',G/'technical_finite_remaining_queue_v1/run.py',G/'technical_daily_compact_assembly_candidate_v4/bounded_reader.py',G/'fiscal_partial_recovery/supervise.py']
 for path in extra:ref=pin(path);refs[ref['path']]=ref
 for b in year['remaining_blocks']:
  days=[d for d in b['original_evaluation_order']if d not in known];assert days
  samples={d:[r['key']for r in gold['expected_rows']if r['key'][0]==d and r['key'][1]=='SHARADAR:109467'and r['key'][2]in source_ids]for d in days}
  assert all(all(k[2]=='TALIB::SMA'for k in v)for v in samples.values())
  item=dict(id='block_'+str(b['offset']).zfill(3),offset=b['offset'],original_dates=b['dates'],pending_days=days,reused_finite_days=[d for d in b['dates']if d in known],recursive_days_not_changed=b['pending_days'],new_finite_keys=209*len(days),sample_keys=samples,task='finite209.109467.block'+str(b['offset']).zfill(3))
  scope=H/'scopes'/item['id'];scope.mkdir(parents=True);sp=dict(template,**item);sp.update(day=days[0],component_pairs=pairs,window=window,source_pins=list(refs.values()),migration_binding_status='STABLE_ORIGINAL_CANONICAL_RESTORED',full265_complete=False)
  save(scope/'PLAN.json',sp)
  (scope/'recover.py').write_text("from pathlib import Path\nimport importlib.util,sys\nH=Path(__file__).resolve().parent;MASTER=H.parents[1]\nsys.path.insert(0,str(MASTER))\ns=importlib.util.spec_from_file_location('_finite209_scope_recover',MASTER/'recover.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.HERE=H\nif __name__=='__main__':m.main()\n")
  blocks.append(item)
 assert len(blocks)==62 and sum(len(b['pending_days'])for b in blocks)==246 and sum(b['new_finite_keys']for b in blocks)==51414
 assert len({d for b in blocks for d in b['pending_days']})==246 and not{d for b in blocks for d in b['pending_days']}.intersection(known)
 plan=dict(status='CODE_METADATA_CANDIDATE_ORIGINAL_CANONICAL_NOT_NUMERICALLY_RUN',migration_binding_status='STABLE_ORIGINAL_CANONICAL_RESTORED',native=109467,year=2024,pending_finite_days=246,pending_finite_keys=51414,blocks=blocks,adopted_finite_days=sorted(known),source_pins=list(refs.values()),window=window,rss_cap=1<<30,threads=2,output_cap=256<<20,whole_block_logical_cap=128<<20,max_original_dates_per_native=4,original_day_container200=True,multiday_shared_not_adopted=True,recursive_compute_calls=0,original_annual_QA_started=False,formula_started=False)
 save(H/'PLAN.json',plan)
 for p in H.rglob('*.py'):compile(p.read_text(),str(p),'exec')
 save(H/'CODE_RELEASE.json',dict(pins=[pin(p)for p in sorted(list(H.rglob('*.py'))+list(H.glob('scopes/*/PLAN.json'))+[H/'PLAN.json'])]))
 for b in blocks:save(H/'scopes'/b['id']/'CODE_RELEASE.json',dict(pins=[pin(H/'CODE_RELEASE.json')]))
 print(json.dumps(dict(status='ONLY_METADATA_GENERATED_ORIGINAL_CANONICAL',blocks=62,finite_days=246,keys=51414,factor_calls=0)))
