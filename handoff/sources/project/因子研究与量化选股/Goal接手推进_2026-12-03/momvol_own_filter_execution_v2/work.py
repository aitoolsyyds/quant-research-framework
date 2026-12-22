"""Only bucket0 twelve prespecified MomVol own-bound cases. No qcut/final factor."""
from pathlib import Path
from collections import Counter
import json,gzip,hashlib,csv,io,sys
from datetime import datetime,date
import domains
H=Path(__file__).resolve().parent;G=H.parent;V=G/'momvol_own_filter_v2'
def need(v,m):
 if not v:raise ValueError(m)
def pin(p):
 p=Path(p).resolve();h=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return dict(path=str(p),bytes=p.stat().st_size,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def checked(r):need(pin(r['path'])==r,'PIN_DRIFT:'+r['path']);return Path(r['path'])
def save(p,d):
 with Path(p).open('x')as f:json.dump(d,f,ensure_ascii=False,allow_nan=False,indent=2)
 return pin(p)
def rows(r):
 with gzip.open(checked(r),'rt')as f:
  for s in f:yield json.loads(s)
def write(p,items):
 need(not p.exists(),'IMMUTABLE_OUTPUT_EXISTS')
 with gzip.open(p,'xt')as f:
  for d in items:f.write(json.dumps(d,default=str,allow_nan=False)+'\n')
 return pin(p)
def verify():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 plan=doc(V/'INPUT_PLAN.json');scope=doc(V/'SCOPE_00.json');sample=doc(V/'PRESPECIFIED_00.json');need(sample['bucket']==0 and len(sample['coordinates'])==12,'EXACT_PRESPECIFIED12')
 need(plan['records'][0]['scope']==pin(V/'SCOPE_00.json')and plan['records'][0]['prespecified']==pin(V/'PRESPECIFIED_00.json'),'FROZEN_SAMPLE_AND_SCOPE')
 return scope,sample

def prepare():
 import pyarrow as pa
 import pyarrow.parquet as pq
 import pyarrow.compute as pc
 sys.path.insert(0,str(V));import interface
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 scope,sample=verify();inputs=scope['source_inputs'];ready=doc(checked(inputs['monthly_input_ready']));need({k:ready[k]for k in ['prefix','monthly_extension']}==inputs['monthly_inputs'],'FAM_SOURCE_BUFFERS_BOUND')
 domain=domains.contract(scope)
 selected={(r['native'],r['month'])for r in sample['coordinates']};natives={n for n,m in selected};need(all(n%64==0 for n in natives),'EXACT_BUCKET0_NATIVE')
 factref=inputs['firmage_fact_partition'];facts={}
 for i,f in enumerate(rows(factref)):
  k=f['native'],f['month']
  if k in selected:need(k not in facts,'UNIQUE_FACT');facts[k]=(f,i)
 need(set(facts)==selected,'ALL12_ACCEPTED_FACTS_PRESENT')
 base=['permaticker','month','source_observed_month_row','first_observed_date','vendor_observed_month_count','vendor_history_origin','assumed_available_at','endpoint_source_row_id'];native_rows={n:[]for n in natives};reads=[]
 for kind in ['prefix','monthly_extension']:
  r=ready[kind];p=checked(r);schema=pq.read_schema(p);need(all(n in schema.names for n in base),'A16_REQUIRED8_COLUMNS');cols=base+(['endpoint_source_namespace_id']if'endpoint_source_namespace_id'in schema.names else[])
  table=pq.read_table(p,columns=cols,use_threads=False);physical_rows=table.num_rows
  lo,hi=('1997-12','2020-12')if kind=='prefix'else('2021-01','2025-12');need(all(lo<=m<=hi for m in table['month'].to_pylist()),'COMPLETE_SOURCE_MONTH_DOMAIN')
  projected=table.filter(pc.is_in(table['permaticker'],value_set=pa.array(domain['native_ids'],type=pa.int64())))
  projected_counts=Counter(int(n)for n in projected['permaticker'].to_pylist());domains.validate_projected_counts(kind,physical_rows,projected_counts,domain)
  if kind=='monthly_extension':need(projected.num_rows==physical_rows,'EXTENSION_ALREADY_PROJECTED_COMPLETE_SCOPE')
  table=projected.filter(pc.is_in(projected['permaticker'],value_set=pa.array(sorted(natives),type=pa.int64())))
  for row in table.to_pylist():native_rows[row['permaticker']].append(row)
  reads.append(dict(kind=kind,source=r,columns=cols,physical_buffer_rows=physical_rows,adopted_projected_rows=projected.num_rows,adopted_native_counts=dict(projected_counts),sample_native_rows=table.num_rows))
 upper=doc(checked(scope['upper_origins']));idxref=upper['source_index'];index={int(r['permaticker']):r for r in csv.DictReader(io.StringIO(checked(idxref).read_text()))}
 out=[]
 for c in sample['coordinates']:
  k=c['native'],c['month'];fact,line=facts[k];origin=upper['origins'][str(k[0])];need(origin['native']==k[0]and origin['namespaces']==[1],'BUCKET0_NAMESPACE1_ONLY')
  for ref in origin['source_pins']:checked(ref)
  actual=index[k[0]];need((actual['source_min_date']or None)==origin['first_project_source_date']and int(actual['source_rows'])==origin['base_source_rows'],'REAL_UPPER_INDEX_ORIGIN_BINDING')
  admitted=interface.admit_case(fact,native_rows[k[0]],scope,artifact_pins_verified=True,complete_native_bundle_verified=True)
  if admitted['source_origin']is not None and origin['first_project_source_date']is not None:need(admitted['source_origin']==origin['first_project_source_date'],'RAW_PREFIX_AND_REAL_UPPER_ORIGIN_UNION')
  out.append(dict(fact=fact,raw_rows=native_rows[k[0]],origin=origin,admitted=admitted,source_fact=dict(artifact=factref,line=line),scope=pin(V/'SCOPE_00.json')))
 # Typed datetime/date serialize with str, matching original admission digest str.
 ref=write(H/'INPUTS.jsonl.gz',out);save(H/'PREPARED.json',dict(status='REAL12_PREFIX_NAMESPACE_COUNT_UPPER_ADMITTED_NO_GATE_RUN',inputs=ref,keys=12,scope=pin(V/'SCOPE_00.json'),prespecified=pin(V/'PRESPECIFIED_00.json'),upper_origins=scope['upper_origins'],upper_index=idxref,source_reads=reads,count_domains=domain,release=pin(H/'RELEASE.json'),gate_calls=0,qcut_calls=0,formal_credit=0))

def canonical(fact,result,bundle):
 return dict(native=fact['native'],month=fact['month'],source_id='OSAP:2026.10:MomVol',source_version='9f053398c4995651d822e90d81526d0644c6f3e5',project_version=result['project_version'],context_version='REAL_MOMVOL_OWN_BOUND_PRESPECIFIED12_NATIVE_EXECUTION_V1',origin='REAL',period=fact['month'].replace('-',''),component='value',value=None,state_candidate=result['state_candidate'],reason=result['reason'],signal_available_at=fact['signal_available_at'],latest_input_available_at=result.get('latest_required_at',fact['latest_input_available_at']),actual_available_at=None,actual_published_at=None,own_qualification=fact['own_qualification'],source_fact=bundle['source_fact'],scope=bundle['scope'],input_admission=result['input_admission'],upper_proof=result['upper_proof'],gate_protocol=result['gate_protocol'],reference_membership_changed=False,source_obs24_after_qcut=True,final_factor_certified=False,formal_credit=0,qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0)

def main():
 phase,task=sys.argv[1:];need(task=='momvol.own.bound.bucket00.prespecified12'and phase in['prepare','expected','produce','check'],'EXACT_BOUNDED_PHASE')
 if phase=='prepare':prepare();return
 scope,sample=verify();prep=doc(H/'PREPARED.json');need(prep['release']==pin(H/'RELEASE.json')and prep['scope']==pin(V/'SCOPE_00.json'),'FROZEN_PREPARATION')
 sys.path.insert(0,str(V));import interface
 if phase=='expected':
  need(not(H/'PRODUCED.json').exists(),'EXPECTED_BEFORE_PRODUCTION')
  expected=[]
  for b in rows(prep['inputs']):
   w=interface.oracle_case(b['fact'],b['raw_rows'],scope,b['origin'],artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True)
   need(w['admitted_prefix']==b['admitted']and w['production_gate_called']is False,'INDEPENDENT_INTEGER_ORACLE_ADMISSION')
   expected.append(w)
  need(len(expected)==12,'ALL12_FROZEN_EXPECTATIONS');ref=save(H/'EXPECTED.json',dict(cases=expected,inputs=prep['inputs'],prespecified=prep['prespecified'],production_gate_calls=0,formal_credit=0));save(H/'EXPECTED_READY.json',dict(expected=ref,prepared=pin(H/'PREPARED.json')));return
 ready=doc(H/'EXPECTED_READY.json');checked(ready['expected']);need(ready['prepared']==pin(H/'PREPARED.json'),'EXPECTATION_PREPARED_BINDING')
 if phase=='produce':
  def candidates():
   for b in rows(prep['inputs']):
    r=interface.producer_case(b['fact'],b['raw_rows'],scope,b['origin'],artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True);need(r['input_admission']==b['admitted'],'PRODUCER_ADMISSION_MATCH');yield canonical(b['fact'],r,b)
  ref=write(H/'CANDIDATES.jsonl.gz',candidates());save(H/'PRODUCED.json',dict(output=ref,expected_ready=pin(H/'EXPECTED_READY.json'),keys=12,formal_credit=0));return
 made=doc(H/'PRODUCED.json');need(made['expected_ready']==pin(H/'EXPECTED_READY.json'),'PRODUCT_EXPECTED_CHAIN');wanted=doc(checked(ready['expected']))['cases'];counts=Counter();seen=[]
 for r,w,b in zip(rows(made['output']),wanted,rows(prep['inputs']),strict=True):
  need((r['native'],r['month'],r['state_candidate'])==(w['native'],w['month'],w['state_candidate']),'EXACT_INDEPENDENT12_STATE');need(r['input_admission']==w['admitted_prefix']==b['admitted'],'EXACT12_PREFIX_ADMISSION');need(r['source_id']=='OSAP:2026.10:MomVol'and r['source_version']==interface.gate.old.SOURCE and r['project_version']==interface.gate.old.PROJECT and r['context_version']=='REAL_MOMVOL_OWN_BOUND_PRESPECIFIED12_NATIVE_EXECUTION_V1','CANONICAL_SOURCE_VERSION');need(r['own_qualification']==b['fact']['own_qualification']and r['own_qualification']['state']==1 and datetime.fromisoformat(r['own_qualification']['known_at'])<=datetime.fromisoformat(r['signal_available_at'])and datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(r['signal_available_at']),'OWN_MODEL_CLOCKS');upper=r['upper_proof'];first=w['upper_origin']['first_project_source_date'];expected_upper=None
  if first is not None:
   d=date.fromisoformat(first);yy,mm=map(int,r['month'].split('-'));expected_upper=max(0,12*(yy-d.year)+mm-d.month+1)
  need(upper['native']==r['native']and upper['month']==r['month']and upper['upper']==expected_upper and upper['source_first_date']==first and upper['source_pins']==w['upper_origin']['source_pins']and upper['namespaces']==[1],'INDEPENDENT_UPPER_METADATA');need(r['actual_available_at']is r['actual_published_at']is r['value']is None and r['formal_credit']==r['qcut_calls']==r['return_zero_fill_calls']==0 and not r['reference_membership_changed']and not r['final_factor_certified'],'CANDIDATE_BOUNDARIES');counts[r['state_candidate']]+=1;seen.append(dict(native=r['native'],month=r['month']))
 need(seen==sample['coordinates']and len(seen)==12,'PRESPECIFIED_ORDER_AND_SCOPE');save(H/'CHECK.json',dict(status='ALL12_PRESPECIFIED_OWN_BOUND_STATES_MATCH_FROZEN_INDEPENDENT_INTEGER_LAW',keys=12,counts=dict(counts),expected=ready['expected'],output=made['output'],prepared=pin(H/'PREPARED.json'),finite_arithmetic_cases=0,final_factor_certified=False,formal_credit=0,qcut_calls=0,efficacy_authorized=False))
if __name__=='__main__':main()
