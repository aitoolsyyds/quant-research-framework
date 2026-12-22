"""One source read per bucket, <=1000 facts/batch, unchanged MomVol interface."""
from collections import Counter
import argparse
from shared import *
import domains_full as D
from metadata import check_canonical
COLS=['permaticker','month','source_observed_month_row','first_observed_date','vendor_observed_month_count','vendor_history_origin','assumed_available_at','endpoint_source_row_id']
def prepare(b,plan):
 import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
 pa.set_cpu_count(2);pa.set_io_thread_count(2);scope=doc(checked(plan['scope']));d=D.contract(scope);ready=doc(checked(scope['source_inputs']['monthly_input_ready']));book,index,special=D.upper_book();root=H/'runs'/f'bucket_{b:02d}';root.mkdir(parents=True,exist_ok=False)
 raw={n:[]for n in d['native_ids']};readrefs=[]
 for kind in ['prefix','monthly_extension']:
  ref=ready[kind];p=checked(ref);schema=pq.read_schema(p);need(all(n in schema.names for n in COLS),'RAW_ADMISSION_COLUMNS')
  cols=COLS+(['endpoint_source_namespace_id']if'endpoint_source_namespace_id'in schema.names else[]);t=pq.read_table(p,columns=cols,use_threads=False);physical=t.num_rows;lo,hi=('1997-12','2020-12')if kind=='prefix'else('2021-01','2025-12');need(all(lo<=m<=hi for m in t['month'].to_pylist()),'SOURCE_MONTH_DOMAIN')
  projected=t.filter(pc.is_in(t['permaticker'],value_set=pa.array(d['native_ids'],type=pa.int64())));counts=Counter(int(n)for n in projected['permaticker'].to_pylist());D.validate(kind,physical,counts,d)
  if kind=='monthly_extension':need(projected.num_rows==physical,'EXTENSION_EXACT_PROJECTED_SCOPE')
  for row in projected.to_pylist():raw[row['permaticker']].append(row)
  readrefs.append(dict(kind=kind,source=ref,physical_rows=physical,projected_rows=projected.num_rows,columns=cols))
 native_refs={};(root/'native_rows').mkdir()
 for n,rr in raw.items():
  D.verify_origin(n,book['origins'][str(n)],index,special);native_refs[n]=write(root/'native_rows'/f'{n}.jsonl.gz',rr)
 factref=scope['source_inputs']['firmage_fact_partition'];excluded={tuple(x)for x in plan['reused_keys']};allkeys=set();buffer=[];batches=[]
 def emit():
  f=root/f'batch_{len(batches):02d}';f.mkdir();ref=write(f/'INPUTS.jsonl.gz',buffer);batches.append(save(f/'PREPARED.json',dict(keys=len(buffer),inputs=ref,scope=plan['scope'],bucket=b,release=pin(H/'RELEASE.json'))))
 for ordinal,fact in enumerate(rows(factref)):
  k=fact['native'],fact['month'];need(k not in allkeys and str(k[0])in scope['targets']and k[1]in scope['targets'][str(k[0])],'EXACT_TARGET_FACT');allkeys.add(k)
  if k in excluded:continue
  origin=book['origins'][str(k[0])];admit=interface.admit_case(fact,raw[k[0]],scope,artifact_pins_verified=True,complete_native_bundle_verified=True)
  if admit['source_origin']is not None and origin['first_project_source_date']is not None:need(admit['source_origin']==origin['first_project_source_date'],'PREFIX_UNION_ORIGIN_MATCH')
  buffer.append(dict(fact=fact,raw_native_rows=native_refs[k[0]],origin=origin,admitted=admit,source_fact=dict(artifact=factref,line=ordinal),scope=plan['scope']))
  if len(buffer)==1000:emit();buffer=[]
 if buffer:emit()
 need(allkeys=={(int(n),m)for n,mm in scope['targets'].items()for m in mm}and len(allkeys)==plan['keys'],'ALL_SCOPE_KEYS_INCLUDING_REUSE')
 need([doc(r['path'])['keys']for r in batches]==plan['batch_counts'],'EXACT_BATCH_PARTITION')
 save(root/'PREPARED_BUCKET.json',dict(keys=plan['keys'],new_keys=plan['new_keys'],reused_keys=plan['reused_keys'],batches=batches,source_plan=plan,count_domains=d,source_reads=readrefs,native_row_pins=list(native_refs.values()),formal_credit=0))

def main():
 phase,name=sys.argv[1:];plan=verify();matches=[]
 for r in plan['buckets']:
  if name==task(r['bucket'])and phase=='prepare':matches.append((r,None))
  for i in range(len(r['batch_counts'])):
   if name==task(r['bucket'],i)and phase in['expected','produce','check']:matches.append((r,i))
 need(len(matches)==1,'EXACT_PLANNED_NATIVE_TASK');r,i=matches[0];b=r['bucket']
 if phase=='prepare':prepare(b,r);return
 root=H/'runs'/f'bucket_{b:02d}';br=doc(root/'PREPARED_BUCKET.json');need(br['source_plan']==r,'SCOPE_BINDING');folder=checked(br['batches'][i]).parent;pre=doc(folder/'PREPARED.json');need(pre['release']==pin(H/'RELEASE.json'),'SOURCE_RELEASE');scope=doc(checked(r['scope']));cache={}
 def bundles():
  for bundle in rows(pre['inputs']):
   n=bundle['fact']['native']
   if n not in cache:cache[n]=list(rows(bundle['raw_native_rows']))
   yield bundle,cache[n]
 if phase=='expected':
  need(not(folder/'PRODUCED.json').exists(),'EXPECTED_BEFORE_PRODUCER');cases=[]
  for bu,rr in bundles():
   w=interface.oracle_case(bu['fact'],rr,scope,bu['origin'],artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True);need(w['admitted_prefix']==bu['admitted']and not w['production_gate_called'],'INDEPENDENT_ADMITTED_ORACLE');cases.append(w)
  need(len(cases)==pre['keys'],'EXACT_EXPECTED_CASES');ref=save(folder/'EXPECTED.json',dict(cases=cases,inputs=pre['inputs'],production_gate_calls=0,formal_credit=0));save(folder/'EXPECTED_READY.json',dict(expected=ref,prepared=pin(folder/'PREPARED.json')));return
 ready=doc(folder/'EXPECTED_READY.json');need(ready['prepared']==pin(folder/'PREPARED.json'),'EXPECTED_PREPARED_BINDING');checked(ready['expected'])
 if phase=='produce':
  def produced():
   for bu,rr in bundles():
    p=interface.producer_case(bu['fact'],rr,scope,bu['origin'],artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True);need(p['input_admission']==bu['admitted'],'PRODUCER_ADMISSION');yield canonical(bu['fact'],p,bu)
  ref=write(folder/'CANDIDATES.jsonl.gz',produced());save(folder/'PRODUCED.json',dict(output=ref,expected_ready=pin(folder/'EXPECTED_READY.json'),keys=pre['keys'],formal_credit=0));return
 made=doc(folder/'PRODUCED.json');need(made['expected_ready']==pin(folder/'EXPECTED_READY.json'),'PRODUCT_EXPECTED_BINDING');counts=Counter();keys=set()
 for out,w,(bu,rr)in zip(rows(made['output']),doc(checked(ready['expected']))['cases'],bundles(),strict=True):
  k=out['native'],out['month'];need(k==(w['native'],w['month'])==(bu['fact']['native'],bu['fact']['month'])and k not in keys,'EXACT_KEY');keys.add(k)
  need(out['state_candidate']==w['state_candidate']and out['input_admission']==w['admitted_prefix']==bu['admitted'],'ORIGINAL_INTEGER_LAW_AND_ADMISSION');need(out['context_version']==CV and out['project_version']==PV and not out['reference_membership_changed']and out['formal_credit']==out['qcut_calls']==out['momentum_calls']==out['return_zero_fill_calls']==0 and not out['final_factor_certified'],'OWN_BOUND_NOT_FINAL');check_canonical(out,bu,w,scope);counts[out['state_candidate']]+=1
 need(len(keys)==pre['keys']<=1000,'FULL_BATCH_KEYS');save(folder/'CHECK.json',dict(status='FULL_BATCH_OWN_BOUND_EXPECTED_STATES_MATCH',keys=len(keys),counts=dict(counts),inputs=pre['inputs'],output=made['output'],expected=ready['expected'],finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,formal_credit=0,final_factor_certified=False))
if __name__=='__main__':main()
