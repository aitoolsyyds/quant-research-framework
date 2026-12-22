"""Original independent QA/oracle with exact old-A supplemental selection; no production calculator."""
from pathlib import Path
from collections import Counter,defaultdict
import ast,hashlib,importlib.util,json,os,sys,shutil,time
H=Path(__file__).resolve().parent;G=H.parents[1];P=G.parent;N=P/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';BH=G/'month61_remaining_preparation/bucket_24';PLAN=H/'PLAN.json';MIB=1<<20

def doc(p):return json.loads(Path(p).read_bytes())
def pin(p):
 p=Path(p);h=hashlib.sha256();n=0
 with p.open('rb')as f:
  for b in iter(lambda:f.read(MIB),b''):h.update(b);n+=len(b)
 return dict(path=str(p),bytes=n,sha256=h.hexdigest())
def checked(r):assert pin(r['path'])==r;return Path(r['path'])
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def selection(natives):
 p=doc(PLAN);wanted={tuple(k)for k in p['keys']if k[1]in natives};per={int(n):a for n,a in p['per_native'].items()if int(n)in natives};old=doc(BH/'prespecified_scope.json');idx=doc(checked(p['input_index']));parts={r['path']:r for r in p['exact_prepared_parts']};years={}
 for year in sorted({k[0][:4]for k in wanted}):
  anchors={t['period_id']:[]for ts in per.values()for t in ts if t['period_id'].startswith(year)}
  for n,ts in per.items():
   for t in ts:
    if t['period_id']in anchors:anchors[t['period_id']].append((n,t))
  if not anchors:continue
  caps={str(n):max(t['observation_endpoint']for t in ts if t['period_id'].startswith(year))for n,ts in per.items()if any(t['period_id'].startswith(year)for t in ts)};grouped=defaultdict(list)
  for n,cap in caps.items():
   for w in idx['observations'][n]['windows']:
    if w['day_start']<=cap:grouped[w['path']].append(dict(native=int(n),cap=cap,row_group=w['cache_row_group'],rows_before_clipping=w['rows'],frame_hash=w['hash']))
  picks={}
  for mo,axis in old['years'][year]['monthly_axis'].items():
   choices=[]
   for n,t in anchors.get(mo,[]):
    windows=idx['observations'].get(str(n),{'windows':[]})['windows'];endpoint=axis['observation_endpoint'];evidence='CONFIRMED_WINDOW_BOUNDARY'if any(endpoint in [w['day_start'],w['day_end']]for w in windows)else'UNKNOWN_INSIDE_WINDOW'if any(w['day_start']<=endpoint<=w['day_end']for w in windows)else'OUTSIDE_ALL_OBSERVED_WINDOWS';choices.append(dict(native=n,period_id=mo,endpoint_evidence=evidence));picks[mo]=dict(control=choices[0]if choices else None,stress=choices[1]if len(choices)>1 else None,additional=choices[2:],observation_endpoint=axis['observation_endpoint'],score_at=axis['score_at'])
  ys=sorted(k for k in wanted if k[0].startswith(year));years[year]=dict(monthly_axis=old['years'][year]['monthly_axis'],picks=picks,selected_native_caps=caps,exact_parts=[dict(pin=parts[path],exact_row_groups=rs)for path,rs in sorted(grouped.items())],sample=[list(k)for k in ys])
 scope=dict(sources=p['source_ids'],years=years,distinct_sample_natives=len(per),independent_samples=len(wanted));return scope,per,wanted

def setup(root,natives):
 adapter=load(N/'B_MONTH61后续60桶通用独立预期准备_v101/adapter.py','_supplement_original_B101');mod,own,b,f,oracle,bindings=adapter.bootstrap(root,doc(PLAN)['bucket']);adapter.adapt_input(b,bindings);scope,per,wanted=selection(natives);oracle.scope=lambda _:(scope,per,wanted);caps=doc(BH/'execution_scope.json')['budgets']
 def room(_,extra=0,arrow=0):
  assert sum(p.stat().st_size for p in H.rglob('*')if p.is_file())+extra<=caps['output']and f.rss()<=caps['rss']and arrow<=caps['decoded_arrow']and shutil.disk_usage(H).free>=caps['reserve']+extra,'ORIGINAL_SUPPLEMENT_RESOURCE_CAP'
 b.room=room;oracle.resource_ok=lambda arrow=0:room(f,arrow=arrow);oracle.B92_OUTPUT_LIMIT=caps['output'];b.ACTIVE_BUCKET=doc(PLAN)['bucket'];b.SELECTED_NATIVES=len(per);paths=sorted({part['pin']['path']for y in scope['years'].values()for part in y['exact_parts']});prepared=[r for r in doc(PLAN)['exact_prepared_parts']if r['path']in paths];b.SELECTED_FILES=len(prepared);b.SELECTED_BYTES=sum(r['bytes']for r in prepared);b.D75_MAN=doc(BH/'prespecified_scope.json')['base_input_manifest']['sha256'];b.pa.set_cpu_count(2);b.pa.set_io_thread_count(2)
 original=doc(checked(doc(PLAN)['original_readset']))
 def controls(r):
  _,m,c,i,contract=mod.original_metadata(r,doc(PLAN)['bucket'],original);return dict(cache_facts=prepared),m,c,i,contract
 b.d75_controls=controls
 class ExactReader(f.Reader):
  def get(self,path,expected,lane='control'):
   if lane=='payload':assert {r['path']:r for r in prepared}.get(str(path))==expected and self.bytes[lane]+expected['bytes']<=b.SELECTED_BYTES
   return super().get(path,expected,lane)
 return adapter,own,b,f,oracle,bindings,ExactReader,scope,per,wanted

def prepare():
 p=doc(PLAN);assert len(p['keys'])==p['keys_count'] and len(p['source_ids'])==61
 for r in [p['original_B_receipt_preserved'],p['original_B_scope_preserved'],p['input_index'],p['original_readset'],p['original_A_plan'],p['original_B_expected']]:checked(r)
 adapter,own,b,f,oracle,bindings,R,scope,per,wanted=setup(H,set(map(int,p['per_native'])));assert wanted==set(map(tuple,p['keys']))and scope['independent_samples']==p['keys_count'];assert b.SELECTED_BYTES<=doc(BH/'execution_scope.json')['budgets']['encoded_prepared']
 if p['input_mode']=='inherit':assert all(p['old_B_maximum_verified_caps'][n]>=cap for n,cap in p['caps'].items())
 return dict(status='ORIGINAL_BOOTSTRAP_EXACT_A_MINUS_B_METADATA_NO_MATH',keys=len(wanted),input_mode=p['input_mode'],source_bindings=bindings,original_B_unchanged=True)

def input_phase():
 import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
 p=doc(PLAN);adapter,qa,b,f,oracle,bindings,R,scope,per,wanted=setup(H/'extended_input',{187352});assert len(wanted)==61;qa.mkdir(parents=True,exist_ok=False);reader=R();state=Counter();newqa=b.input_pass(f,oracle,reader,state);assert newqa['selected_natives']==1 and reader.bytes['payload']==b.SELECTED_BYTES;save(qa/'verified_input_v1/input_receipt.json',newqa|dict(stats=state,bytes=reader.bytes,code_bindings=bindings,read_events=list(reader.reads.values()),selection_origin='ORIGINAL_A_EXTRA_TRANSITION',production_result_opens=0,effects=False))
 old=doc(checked(p['original_B_receipt_preserved']));checked(old['sample']);table=pq.read_table(old['sample']['path']);inherited=table.filter(pc.and_(pc.equal(table['native_security_id'],124504),pc.less_equal(table['date'],pa.scalar(__import__('datetime').date(2010,12,31),type=pa.date32()))));assert len(inherited)>0;checked(newqa['sample']);fresh=pq.read_table(newqa['sample']['path']);assert fresh.schema.equals(inherited.schema,check_metadata=True)and set(fresh['native_security_id'].to_pylist())=={187352};combined=pa.concat_tables([inherited,fresh]);own=H/'bucket_24';folder=own/'verified_input_v1';folder.mkdir(parents=True);pq.write_table(combined,folder/'sample_prefix.parquet',compression='zstd');refs={}
 for name,r in old['public_reference_checkpoints'].items():checked(r);dest=folder/name;shutil.copyfile(r['path'],dest);refs[name]=pin(dest)
 receipt=dict(status='PASS_INPUT_ONLY',sample=pin(folder/'sample_prefix.parquet'),prepared_sample_rows=len(combined),public_reference_checkpoints=refs,inherited_input=p['original_B_receipt_preserved'],new_independent_input=pin(qa/'verified_input_v1/input_receipt.json'),input_scope='124504 inherited full-field QA plus187352 original full-frame new QA',original_A_selection=pin(PLAN),original_source_opens=0,production_result_opens=0,effects=False);save(folder/'input_receipt.json',receipt);return receipt

def expected_phase(kind):
 adapter,own,b,f,oracle,bindings,R,scope,per,wanted=setup(H,set(map(int,doc(PLAN)['per_native'])));reader=R();stats=Counter();ip=doc(own/'verified_input_v1/input_receipt.json');checked(ip['sample']);assert ip['status']=='PASS_INPUT_ONLY'
 if kind=='expected':result=oracle.compute(reader,ip,stats);assert result['keys']==doc(PLAN)['keys_count'];save(own/'expected_v1/oracle_receipt.json',result|dict(original_A_prespecified=True,original_B_prespecified=False,scope_keys=pin(PLAN),code_bindings=bindings,stats=stats,effects=False))
 else:result=oracle.readback(reader,ip,pin(own/'expected_v1/oracle_receipt.json'),stats);assert result['keys']==doc(PLAN)['keys_count'];save(own/'expected_v1/readback_receipt.json',result|dict(stats=stats,effects=False))
 return result
def compare_phase():
 p=doc(PLAN);bucket,year,last=p['bucket'],p['year'],p['last_index'];own=H/f'bucket_{bucket:02}';ip=doc(own/'verified_input_v1/input_receipt.json');er=doc(own/'expected_v1/oracle_receipt.json');rb=doc(own/'expected_v1/readback_receipt.json');assert er['keys']==rb['keys']==p['keys_count']
 expected=save(H/'SUPPLEMENT_EXPECTED_READY.json',dict(status='A_PRESELECTED_SUPPLEMENT_EXPECTED_READBACK_READY',keys=p['keys_count'],oracle=pin(own/'expected_v1/oracle_receipt.json'),readback=pin(own/'expected_v1/readback_receipt.json'),selection=pin(PLAN),source_contracts=er['source_contracts'],original_B_expected_modified=False,effects=False));E=G/f'month61_{bucket}_{year}_microbatch_process_v1';checked(pin(E/'ROOT_FULL_RECOVERY_ACCEPTANCE.json'));sys.path.insert(0,str(E));load(E/'micro_context.py','micro_context');T=load(E/'tests.py','_frozen_original_scope_binding');annual,loaded=T.actual_binding();runner,plan,prepared,chooser,independent=loaded;check,c,kernel,original_context,_=independent;out=G/f'month61_remaining_native/runs/{p["scope"]}';ready=doc(out/f'producer_attempts/{last:03d}/RESULT_READY.json');note=ready['input_io'];versions=dict(commit_schema_version=runner.COMMIT_VERSION,commit_verifier_sha256=runner.VERIFIER_SHA,checkpoint_launcher_sha256=runner.LAUNCHER_SHA,checkpoint_runtime_config_sha256=runner.RUNTIME_SHA)
 product,bound=check.inspect_product(c,out,plan,ready['commits'],note['identity'],versions);product['pid']=note['pid'];versions['axis_sha256']=runner.AXIS_CODE_SHA;wanted=set(map(tuple,p['keys']));summary=original_context['summary']|dict(sample_keys=len(wanted),sample_sha=hashlib.sha256(json.dumps(sorted(wanted),sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()).hexdigest());profile=original_context['annual']['profile']|dict(sample=wanted,sample_states=er['states_by_year'][str(year)]);refs={str(q.relative_to(own)):pin(q)for folder in ['verified_input_v1','expected_v1']for q in(own/folder).iterdir()if q.is_file()};ctx=original_context|dict(home=own,expected=expected,refs=refs,rows=ip['prepared_sample_rows'],sample_total=p['keys_count'],summary=summary,annual=dict(plan=plan,profile=profile));work=H/f'comparison_{year}';work.mkdir();row,result,readset=check.compare_native(c,ctx,ip['public_reference_checkpoints'],product,bound,pin(out/f'producer_attempts/{last:03d}/RESULT_READY.json'),versions,[pin(E/'ROOT_FULL_RECOVERY_ACCEPTANCE.json'),pin(PLAN),expected],work,kernel);assert row['sample_keys']==len(wanted)and row['differences']==dict(structure=0,sample=0)
 answer=dict(status='ORIGINAL_A_PRESELECTED_EXTRA_KEYS_INDEPENDENTLY_COMPARED',scope=p['scope'],keys=p['keys_count'],summary=row,result=result,readset=readset,input=pin(own/'verified_input_v1/input_receipt.json'),expected=expected,original_B_samples_preserved=1464,original_production_recomputed=False,formal_write=False);save(H/'SUPPLEMENT_RESULT.json',answer);return answer

if __name__=='__main__':
 assert len(sys.argv)==3 and sys.argv[2]=='scope';phase=sys.argv[1];assert phase in ['prepare','input','expected','readback','compare'];r=prepare()if phase=='prepare'else input_phase()if phase=='input'else compare_phase()if phase=='compare'else expected_phase(phase);print(json.dumps(r,ensure_ascii=False,default=str))
