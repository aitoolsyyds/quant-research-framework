from pathlib import Path
import json,hashlib,os,resource,collections,datetime,math,sys
import pyarrow as pa,pyarrow.parquet as pq
Q=Path(__file__).resolve().parent;P=Q.parent;B=P/'B_阶段6统一调用_v20';R=P/'B_V20Beta已签结果接口消费_v1/run_once_v1'
pa.set_cpu_count(1);pa.set_io_thread_count(1)
ledger=[];cache={};before={};issues=[]
def load(p,ref=None,data=False):
 p=Path(p).resolve();assert str(p)not in cache,'NO_REOPEN';st=p.stat();before[str(p)]=(st.st_size,st.st_mtime_ns);z=p.read_bytes();h=hashlib.sha256(z).hexdigest();cache[str(p)]=z
 if ref:assert len(z)==ref['bytes'] and h==ref['sha256'],str(p)
 ledger.append(dict(path=str(p),bytes=len(z),sha256=h,opens=1,numeric=data));assert sum(e['bytes']for e in ledger if e['numeric'])<=6*1024**2
 return z
def js(p,ref=None,data=False):return json.loads(load(p,ref,data))
def check(ok,label):
 if not ok:issues.append(label)
manifest=js(R/'delivery_manifest.json');refs={Path(x['path']).name:x for x in manifest['files']};run={}
# Each necessary run artifact opened once, verified same buffer; metadata not decoded as numerical source.
for n,ref in refs.items():
 z=load(ref['path'],ref,data=n in ['feature_rows.json','source_locators.json']);run[n]=[json.loads(l)for l in z.decode().splitlines()] if n.endswith('.jsonl')else json.loads(z)
plan=js(B/'beta_payload_plan.json');eb=run['execution_binding.json'];authority=js(eb['authority']['path'],eb['authority'])
for k in ['active_entry','baseline_CODE_READY','guard_addendum']:load(eb[k]['path'],eb[k])
accept=js(plan['acceptance']['path'],plan['acceptance']);adoption=js(plan['method_adoption']['path'],plan['method_adoption'])
reg=js(B/'registry.json');rec=reg['records'][plan['source_id']];rt=[t for t in rec['routes']if t['project_version']==plan['project_version'] and t['input_basis']==plan['input_basis']][0]
route=rt['route_id'];ph=hashlib.sha256(json.dumps(plan['parameters'],sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest();planhash=hashlib.sha256(cache[str((B/'beta_payload_plan.json').resolve())]).hexdigest()
expected={};states=collections.Counter();partcounts=[]
for part in plan['parts']:
 z=load(part['path'],part,data=True);t=pq.read_table(pa.BufferReader(z),use_threads=False);rows=t.to_pylist();check(t.num_rows==part['rows'],'partrows:'+part['path']);check(set(x['permaticker']for x in rows)==set(part['native_ids']),'partids')
 typemap={'int64':pa.int64(),'float64':pa.float64(),'string':pa.string(),'timestamp[ns,UTC]':pa.timestamp('ns',tz='UTC')};check(t.schema.equals(pa.schema([(k,typemap[v])for k,v in plan['schema_from_producer_code']]),check_metadata=False),'schema')
 for i,x in enumerate(rows):
  key='SHARADAR:'+str(x['permaticker']);check(key not in expected,'duplicate_source_key');states[x['status']]+=1;expected[key]=(x,part,i)
 partcounts.append(dict(path=part['path'],rows=len(rows),opens=1))
features=run['feature_rows.json'];locs=run['source_locators.json'];check(len(features)==len(locs)==len(expected)==2590,'total2590');check(dict(states)==plan['expected_states'],'states')
locmap={l['security_id']:l for l in locs};check(len(locmap)==2590,'unique_locators');seen=set()
for f in features:
 key=f['security_id'];check(key not in seen,'duplicate_feature');seen.add(key)
 if key not in expected:issues.append('unexpected_key:'+key);continue
 x,part,i=expected[key];v=x['raw_value'];latest=x['latest_required_assumed_at'];state=x['status']
 want=dict(source_id=plan['source_id'],project_definition_version=plan['project_version'],original_definition_version=plan['source_version'],kernel_version='ACCEPTED_TYPED_BETA_CACHE_CONSUMER_V20',equivalence_claim='NAMED_NATIVE_CACHED_CASE_ONLY',parameter_hash=ph,input_manifest_hash=planhash,component_id='BetaTailRisk',security_id=key,period_id='202012',period_convention='YYYYMM',signal_available_at=plan['scope']['signal_at'],latest_input_available_at=latest,availability_basis='APPROVED_ASSUMED_NATIVE_AND_OWN_MONTH_REFERENCE',availability_model_id='FROZEN_D28_V2_REFERENCE_WINDOW_CLOCKS',raw_value=v,value_kind='float',unit_basis=plan['unit'],value_status=state,reason_codes=[] if v is not None else[state],evidence_ref='unified:'+route,direction=None)
 for k,val in want.items():check(f.get(k)==val,'feature:'+key+':'+k)
 check(set(f)==set(want),'feature_fields');check(type(f['raw_value'])is float if v is not None else f['raw_value']is None,'value_type')
 check(x['source_id']==plan['source_id']and x['definition_version']==plan['project_version']and x['month']=='2020-12'and x['decision_at']==plan['scope']['signal_at'],'typed_identity_clock')
 check(x['actual_available_at']is None and x['actual_published_at']is None,'actual_NULL')
 check(latest is None or datetime.datetime.fromisoformat(latest)<=datetime.datetime.fromisoformat(plan['scope']['signal_at']),'dependency_clock')
 check((type(v)is float and math.isfinite(v)and latest is not None)if state.startswith('FINITE_')else v is None,'state_type')
 l=locmap.get(key,{});wantloc=dict(source_id=plan['source_id'],security_id=key,result_part={k:part[k]for k in ['path','bytes','sha256']},result_part_physical_ordinal=i,source_window_proof=part['proof'],proof_join={'permaticker':x['permaticker']},actual_available_at=None,actual_published_at=None)
 check(l==wantloc,'locator:'+key)
check(seen==set(expected),'keyset')
receipt=run['receipt.json'];reads=receipt['reads'];check(len(reads)==64,'receipt64');logs=run['input_reads.jsonl'];check(len(logs)==64 and len({x['path']for x in logs})==64,'log64unique')
for part in plan['parts']:
 rd=reads[part['path']];log=[a for a in logs if a['path']==part['path']];check(rd['bytes']==part['bytes']and rd['sha256']==part['sha256']and rd['opens']==1 and rd['decoded_rows']==part['rows'],'producer_read');check(len(log)==1 and log[0]['sha256']==part['sha256']and log[0]['bytes']==part['bytes']and log[0]['opens']==1,'logread')
check(receipt['PID']==eb['PID']==91784 and run['validation.json']['actual_exit']==0,'exitmetadata');check(receipt['source_reads']==receipt['formula_runs']==receipt['effects']==0,'scope0');check(receipt['RSS_bytes']<=1024**3,'producerRSS');check(receipt['guards']['BETA_V2']['allowed']is True,'actualStage5guard')
check(authority['status']=='CONTROLLER_ADOPT_FIXED_ACCEPTED_CASE_CONSUMPTION_V20'and authority['cases']==['BETA_V2'],'authority');check(authority['CODE_READY']==eb['baseline_CODE_READY']and authority['guard_addendum']==eb['guard_addendum'],'authority_codepins');check(authority['effects_allowed']is False,'noeffects')
rootfiles=[x for x in R.rglob('*')if x.is_file()];rootsize=sum(x.stat().st_size for x in rootfiles);check(rootsize<=authority['output_root_cap'],'whole_root_cap');check({x.name for x in rootfiles}==set(refs)|{'delivery_manifest.json'},'no_unlisted_outputs')
for path,(size,mtime)in before.items():s=Path(path).stat();check((s.st_size,s.st_mtime_ns)==(size,mtime),'drift:'+path)
rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;check(rss<=1024**3,'QARSS')
result=dict(status='PASS_LIMITED_ACTUAL_FIXED_BETA_INTERFACE'if not issues else'ISSUES',PID=os.getpid(),issues=issues,rows=len(features),states=dict(states),numeric_read_bytes=sum(x['bytes']for x in ledger if x['numeric']),QA_typed_opens=64,QA_typed_bytes=272390,producer_typed_opens_separate=64,whole_output_root_bytes=rootsize,RSS_bytes=rss,source_formula_runs=0,consumer_reexecution=0,exit_evidence='producer validation actual_exit0 plus controller native exec-2a160071-a335-490e-84d5-79cdbdc78165 completed exitCode0; not independently re-executed',limitations=['No tail/OLS/formula re-evaluation; accepted mathematical receipt linked','Actual publication remains NULL; fixed assumed clock only','Fixed accepted case consumption, not arbitrary REAL history or all parameters','No effects or labels'])
for n,obj in [('result.json',result),('read_ledger.json',ledger),('part_checks.json',partcounts),('input_versions.json',dict(run_manifest=ledger[0],accepted_math=plan['acceptance'],method_adoption=plan['method_adoption'],authority=eb['authority'],entry=eb['active_entry']))]:(Q/n).write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(result,ensure_ascii=False));sys.exit(bool(issues))
