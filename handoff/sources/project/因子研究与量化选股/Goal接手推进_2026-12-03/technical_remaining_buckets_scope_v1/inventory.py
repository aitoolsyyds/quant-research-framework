"""Qualification/cache metadata only: 63 buckets ×16 years, prespecify before quotes."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import json,hashlib,ast,io,csv,gzip
import numpy as np
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;PIPE=BASE/'本地自动流水线_2026-12-03'
def need(x,why):
 if not x:raise ValueError(why)
def wire(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(ref):
 p=Path(ref['path']);need('dependency_windows' not in p.name and p==p.resolve(),'CONTROL_ONLY');b=p.read_bytes();need(len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256'],'CONTROL_PIN');return b
def save(p,x):
 if p.exists():
  p.write_bytes(wire(x)+b'\n');return pin(p)
 with p.open('xb') as f:f.write(wire(x)+b'\n')
 return pin(p)
def selectors(year):
 source=PIPE/'validation/price265_2010_44/plan.py';raw=source.read_text();functions={n.name:ast.get_source_segment(raw,n) for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name in ['metadata_boundaries','sample_selection']};code=functions['sample_selection'];need(code.count("'2010-01-01'")==code.count("'2009-07-01'")==1,'EXACT_SELECTION_BOUNDARIES');code=code.replace("'2010-01-01'",repr(year+'-01-01')).replace("'2009-07-01'",repr(str(int(year)-1)+'-07-01'));ns=dict(need=need,START='1997-12-31',Counter=Counter,SAMPLE=('TALIB::EMA','TALIB::RSI','TALIB::SMA'),STC='TALIB::STC');exec(compile(functions['metadata_boundaries']+'\n'+code,str(source)+':year_metadata_selection','exec'),ns);return ns

def main():
 need(not (HERE/'RELEASE.json').exists(),'FROZEN_RELEASE_NO_REGENERATION')
 fullref=pin(GOAL/'technical_full_history_scope_v1/SCOPE_READY.json');full=json.loads(checked(fullref));need(full['planned_keys']==3243359220,'FULL1024_KEYS')
 adoptref=pin(BASE/'中控/新中控接手_2026-12-01/PRICE265首次真实验收方法与输入采用_v1.json');adopt=json.loads(checked(adoptref));oldmeta=json.loads(checked(adopt['scope_pin']));overlay=adopt['closed_overlay_adoption']['ordinary_catalog_records'];evid=adopt['closed_overlay_adoption']['evidence'];checked(evid)
 source=pin(GOAL/'cross26_first_production_v1/REQUEST.json');carrier=json.loads(checked(source));bucketrefs={x['bucket']:x for x in carrier['input']['quote_buckets']};need(set(bucketrefs)==set(range(64)),'64_EXISTING_BOUND_CARRIERS')
 calendarref=oldmeta['calendar'];cal=list(csv.DictReader(io.TextIOWrapper(gzip.GzipFile(fileobj=io.BytesIO(checked(calendarref))),encoding='utf-8-sig')));clocks={r['session_date']:datetime.fromisoformat(s['close'].replace('Z','+00:00')) for r,s in zip(cal,cal[1:]) if '1997-12-31'<=r['session_date']<='2025-12-31'}
 caches={}
 for bucket in range(64):
  if bucket==44:continue
  ref=bucketrefs[bucket];folder=Path(ref['native_index']['path']).parent;issues=[];index=json.loads(checked(ref['native_index']))
  if bucket==8:
   audit_path=GOAL/'other6_bucket08_input_audit_v1/AUDIT.json';audit=json.loads(audit_path.read_bytes());need(audit['normalized_index']==ref['native_index'] and audit['normalization_only'] and audit['source_modified'] is False,'NORMALIZED8_AUDIT_BINDING');complete_ref=audit['source_complete'];folder=Path(complete_ref['path']).parent;census_ref=audit['census']
  else:complete_ref=pin(folder/'INPUT_COMPLETE.json');census_ref=pin(folder/'native_census.json')
  complete=json.loads(checked(complete_ref));census=json.loads(checked(census_ref));contract_ref=pin(folder/'input_contract.json');contract=json.loads(checked(contract_ref))
  need(complete.get('bucket',bucket)==bucket and complete['formula_calls']==0,'CORRECT_CARRIER_BUCKET')
  controlmap={r['path']:r for r in complete['controls']};need((bucket==8 and controlmap.get(audit['source_index']['path'])==audit['source_index']) or (controlmap.get(ref['native_index']['path'])==ref['native_index'] and controlmap.get(census_ref['path'])==census_ref),'COMPLETE_BINDS_INDEX_CENSUS')
  if index['accepted_range']!=['1997-12-31','2025-12-31'] or index['blocking_input_issues'] or index['native_coverage_unresolved'] or index['duplicate_native_date_rows'] or index.get('base_clock_inconsistency_rows')!=0:issues.append('UNRESOLVED_CACHE_METADATA')
  if 'base_clock_inconsistency_rows' not in index:issues.append('MISSING_BASE_CLOCK_INCONSISTENCY_METADATA_NOT_ASSUMED_ZERO')
  parts={r['path']:r for r in ref['parts']};need(len(parts)==len(ref['parts']),'UNIQUE_PART_PATHS')
  for w in index['observations'].values():
   for f in w['windows']:
    need(f['path'] in parts and f['part_sha256']==parts[f['path']]['sha256'],'ALL_FRAME_SOURCE_MAPPING')
  for p in parts.values():
   f=Path(p['path'])
   if not f.is_file() or f.stat().st_size!=p['bytes']:issues.append('MISSING_PART_OR_SIZE_DRIFT')
  need(contract.get('base_only',set(contract['carrier_namespace'])=={'1'}) and not contract.get('overlay_namespace_2_used',False) and contract['actual_available_at'] is contract['actual_published_at'] is None,'DECLARED_NS1_BASE_MODEL')
  caches[bucket]=dict(index=index,census=census,issues=issues,meta=dict(bucket=bucket,native_index=ref['native_index'],census=census_ref,input_complete=complete_ref,input_contract=contract_ref,parts=ref['parts'],prepared_bytes=sum(p['bytes'] for p in ref['parts']),cache_status=complete['status'],consumer_certified=complete.get('consumer_certified',False),carrier_namespace=contract['carrier_namespace'],part_content_rechecked=False,issues=issues))
  save(HERE/f'CARRIER_{bucket:02d}.json',caches[bucket]['meta'])
 scopes=[];allkeys=0;excluded44=0
 for yr in full['years']:
  year=yr['year'];payload=json.loads(checked(yr['scope']));idx=json.loads(checked(payload['qualification_index']));raw=checked(payload['qualification_array']);days=[a['observation_session'] for a in idx['appointments']];need(days==sorted(set(days)) and all(d.startswith(year) for d in days),'YEAR_APPOINTMENT_AXIS')
  for app in idx['appointments']:need(clocks[app['observation_session']]==datetime.fromisoformat(app['quote_ready_at'])==datetime.fromisoformat(app['qualification_asof_at']),'ORIGINAL_ASOF_CALENDAR')
  projected={x['native']:x for x in payload['jobs']};ns=selectors(year)
  with np.load(io.BytesIO(raw),allow_pickle=False) as z:
   ids=z['native'];states=z['state'];need(states.shape==(len(days),21052) and z['date'].tolist()==[a['decision_session'] for a in idx['appointments']],'EXACT_EXISTING_QUALIFICATION')
   for bucket in range(64):
    pos=np.flatnonzero(ids%64==bucket);targets={int(ids[j]):[days[i] for i in np.flatnonzero(states[:,j]==1)] for j in pos if (states[:,j]==1).any()};keys=316*sum(map(len,targets.values()));allkeys+=keys
    if bucket==44:excluded44+=keys;continue
    own=HERE/f'bucket_{bucket:02d}'/year;own.mkdir(parents=True,exist_ok=True);cache=caches[bucket];issues=list(cache['issues']);censusn={x['native'] for x in cache['census']['rows']};axisn={int(ids[j]) for j in pos}
    axis_missing=sorted(axisn-censusn);axis_extra=sorted(censusn-axisn)
    if censusn!=axisn:issues.append('CENSUS_AXIS_MISMATCH')
    observed={int(x) for x in cache['index']['observations']};absent=set(cache['index']['natives_without_observations']);missing=sorted(set(targets)-(observed|absent))
    if missing:issues.append('TARGET_NATIVE_COVERAGE_MISSING')
    targetjobs=[]
    for n,ds in targets.items():
     h=hashlib.sha256(json.dumps(ds,separators=(',',':')).encode()).hexdigest();need(projected[n]['observations']==len(ds) and projected[n]['observation_dates_sha256']==h,'EXACT_FROZEN_FULLSCOPE_PROJECTION');targetjobs.append(projected[n])
    applicable=[x|dict(applies_to_this_scope=True,old_2010_scope_flag_not_reused=True) for x in overlay if x['bucket']==bucket and x['native'] in targets and x['ordinary_first']<=targets[x['native']][-1]]
    known_overlay_axis={x['native'] for x in overlay if x['bucket']==bucket}
    only_declared_axis_gap=issues==['CENSUS_AXIS_MISMATCH'] and set(axis_missing)<=known_overlay_axis and not axis_extra and not (set(axis_missing)&set(targets))
    status=('OVERLAY_ADAPTER_REQUIRED' if applicable else ('CENSUS_AXIS_ADAPTER_REQUIRED' if only_declared_axis_gap else ('MISSING_BINDING' if issues else 'READY_METADATA_ONLY')));prespec=None;sample_error=None
    if status in {'READY_METADATA_ONLY','CENSUS_AXIS_ADAPTER_REQUIRED'}:
     try:
      earliest=ns['metadata_boundaries'](cache['index'],targets);coords,nohistory=ns['sample_selection'](days,targets,earliest,cache['index']['observations'],{k:v for k,v in clocks.items() if k<=year+'-12-31'});prespec=save(own/'PRESPECIFIED_READY.json',dict(status='PRESPECIFIED_BEFORE_ANY_QUOTE_BODY_NOT_NUMERIC_EXPECTATIONS',year=year,bucket=bucket,samples=coords,sample_coordinates=len(coords),sample_cases=4*len(coords),true_no_history_pairs=len(nohistory),target_sha256=hashlib.sha256(wire({str(n):ds for n,ds in targets.items()})).hexdigest(),selection_source=pin(PIPE/'validation/price265_2010_44/plan.py'),year_boundaries=[year+'-01-01',str(int(year)-1)+'-07-01'],quote_body_reads=0,producer_output_reads=0,efficacy_authorized=False,effects=False))
     except Exception as error:status='SAMPLE_PLAN_REQUIRED';sample_error=repr(error)
    scope=dict(status=status,year=year,bucket=bucket,keys=keys,qualified_natives=len(targets),candidate_natives=len(pos),census_counts={label:int(np.sum(states[:,pos]==code)) for label,code in idx['state_codes'].items()},jobs=targetjobs,fullscope_year=yr['scope'],qualification_index=payload['qualification_index'],qualification_array=payload['qualification_array'],calendar=calendarref,calendar_warmup=['1997-12-31',year+'-12-31'],carrier=pin(HERE/f'CARRIER_{bucket:02d}.json'),parts_encoded_bytes=cache['meta']['prepared_bytes'],observed_targets=len(set(targets)&observed),explicit_no_observation_targets=sorted(set(targets)&absent),missing_target_natives=missing,census_axis_missing=axis_missing,census_axis_extra=axis_extra,census_gap_is_declared_overlay_not_target=only_declared_axis_gap,overlay_catalog_records_for_bucket=[x for x in overlay if x['bucket']==bucket],applicable_namespace2_records=applicable,overlay_evidence=evid,prespecified=prespec,sample_error=sample_error,issues=issues,unique_future_write_path=str(own/'execution_v1'),runtime_ready=False,resource_capacity_proven=False,quote_body_reads=0,oracle_calls=0,formal_increment=0,efficacy_authorized=False,effects=False)
    ref=save(own/'SCOPE.json',scope);scopes.append(dict(year=year,bucket=bucket,status=status,keys=keys,natives=len(targets),sample_cases=0 if prespec is None else 4*len(coords),scope=ref,unique_future_write_path=scope['unique_future_write_path']))
 need(allkeys==3243359220 and len(scopes)==1008,'1024_PARTITION_WITH44_EXCLUDED')
 summary=dict(status='1008_SCOPE_METADATA_DISPATCH_PLAN_NOT_EXECUTION',full1024_keys=allkeys,excluded44_keys=excluded44,remaining_keys=sum(x['keys'] for x in scopes),scope_counts=dict(Counter(x['status'] for x in scopes)),keys_by_status={s:sum(x['keys'] for x in scopes if x['status']==s) for s in sorted({x['status'] for x in scopes})},natives=sum(x['natives'] for x in scopes),prespecified_cases=sum(x['sample_cases'] for x in scopes),carrier_buckets=63,fullscope=fullref,carrier_mapping_source=source,scope_adoption=adoptref,calendar=calendarref,excluded_buckets=[44],shared_write_owners=[],quote_body_reads=0,oracle_calls=0,production_calls=0,formal_increment=0,effects=False)
 save(HERE/'SUMMARY.json',summary);save(HERE/'DISPATCH.json',dict(summary=pin(HERE/'SUMMARY.json'),scopes=scopes,proposed_max_lanes=8,resource_parallelism_unverified=True,registered=False,execution_started=False,effects=False));print(json.dumps(summary,ensure_ascii=False))
if __name__=='__main__':main()
