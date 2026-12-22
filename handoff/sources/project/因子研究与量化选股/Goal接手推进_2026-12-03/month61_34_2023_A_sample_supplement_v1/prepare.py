from pathlib import Path
import json,hashlib
G=Path(__file__).resolve().parent.parent;ROOT=Path(__file__).resolve().parent;T=G/'month61_A_sample_supplement_execution_v2/recover.py'
def doc(p):return json.loads(p.read_bytes())
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
for bucket,year,last,mode in [(34,2023,13,'inherit')]:
 H=ROOT/f'{bucket}.{year}';H.mkdir();BH=G/f'month61_remaining_preparation/bucket_{bucket:02}';B=doc(BH/'prespecified_scope.json');pp=G/f'month61_remaining_native/runs/month61.{bucket}.{year}/plan.json';p=doc(pp);A={(m,n,s,'raw')for m,ns in p['independent_sample']['by_month'].items()for n in ns for s in p['exact_scope']['source_ids']};bs=set(map(tuple,B['years'][str(year)]['sample']));keys=sorted(A-bs);assert len(keys)==(793 if bucket==27 else 732);per={}
 for mo,n in sorted({k[:2]for k in keys}):
  c=p['exact_scope']['scheduled_clocks'][mo];per.setdefault(n,[]).append(dict(period_id=mo,observation_endpoint=c['observation_endpoint'],score_at=c['signal_available_at']))
 a=doc(Path(B['source_readset']['path']));idx=doc(Path(a['input_index']['path']));caps={n:max(t['observation_endpoint']for t in ts)for n,ts in per.items()};parts={r['path']:r for r in a['base_readset']['parts']};frames=[dict(native=n,cap=cap,**w)for n,cap in caps.items()for w in idx['observations'][str(n)]['windows']if w['day_start']<=cap];oldcaps={n:max(v['selected_native_caps'].get(str(n),'')for v in B['years'].values())for n in caps};assert mode!='inherit'or all(oldcaps[n]>=cap for n,cap in caps.items());selected=[parts[path]for path in sorted({w['path']for w in frames})]
 plan=dict(scope=f'month61.{bucket}.{year}',bucket=bucket,year=year,last_index=last,input_mode=mode,keys=[list(k)for k in keys],keys_count=len(keys),source_ids=p['exact_scope']['source_ids'],per_native=per,caps=caps,old_B_maximum_verified_caps=oldcaps,exact_prepared_parts=selected,input_index=a['input_index'],original_readset=pin(Path(B['source_readset']['path'])),original_B_receipt_preserved=pin(BH/'verified_input_v1/input_receipt.json'),original_B_scope_preserved=pin(BH/'prespecified_scope.json'),original_A_plan=pin(pp),original_B_expected=pin(BH/'EXPECTED_READY.json'),fixed_tolerance=dict(abs=1e-12,rel=1e-10),selection_origin='ORIGINAL_A_PREPRODUCTION_FIXED_MINUS_B_FROZEN_SAMPLE',B_samples_unchanged=1464,source_template=pin(T),formal_write=False);save(H/'PLAN.json',plan)
 s=T.read_text().replace("BH=G/'month61_remaining_preparation/bucket_26'",f"BH=G/'month61_remaining_preparation/bucket_{bucket:02}'").replace("PLAN=G/'month61_A_sample_supplement_preparation_v1/PLAN.json'","PLAN=H/'PLAN.json'").replace("for year in ['2022','2023']:","for year in sorted({k[0][:4]for k in wanted}):").replace('adapter.bootstrap(root,26)','adapter.bootstrap(root,doc(PLAN)[\'bucket\'])').replace('b.ACTIVE_BUCKET=26','b.ACTIVE_BUCKET=doc(PLAN)[\'bucket\']').replace('mod.original_metadata(r,26,original)',"mod.original_metadata(r,doc(PLAN)['bucket'],original)")
 start=s.index('def prepare():');end=s.index('def expected_phase(',start)
 s=s[:start]+'''def prepare():
 p=doc(PLAN);assert len(p['keys'])==p['keys_count'] and len(p['source_ids'])==61
 for r in [p['original_B_receipt_preserved'],p['original_B_scope_preserved'],p['input_index'],p['original_readset'],p['original_A_plan'],p['original_B_expected']]:checked(r)
 adapter,own,b,f,oracle,bindings,R,scope,per,wanted=setup(H,set(map(int,p['per_native'])));assert wanted==set(map(tuple,p['keys']))and scope['independent_samples']==p['keys_count'];assert b.SELECTED_BYTES<=doc(BH/'execution_scope.json')['budgets']['encoded_prepared']
 if p['input_mode']=='inherit':assert all(p['old_B_maximum_verified_caps'][n]>=cap for n,cap in p['caps'].items())
 return dict(status='ORIGINAL_BOOTSTRAP_EXACT_A_MINUS_B_METADATA_NO_MATH',keys=len(wanted),input_mode=p['input_mode'],source_bindings=bindings,original_B_unchanged=True)

def input_phase():
 import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
 p=doc(PLAN);adapter,own,b,f,oracle,bindings,R,scope,per,wanted=setup(H,set(map(int,p['per_native'])));own.mkdir(parents=True,exist_ok=False)
 if p['input_mode']=='newqa':
  reader=R();state=Counter();result=b.input_pass(f,oracle,reader,state);assert result['selected_natives']==len(per)and reader.bytes['payload']==b.SELECTED_BYTES
  receipt=result|dict(stats=state,bytes=reader.bytes,code_bindings=bindings,read_events=list(reader.reads.values()),input_scope='new exact original-D74 native prefix using frozen B80 full-frame QA',original_A_selection=pin(PLAN),production_result_opens=0,effects=False)
 else:
  old=doc(checked(p['original_B_receipt_preserved']));checked(old['sample']);table=pq.read_table(old['sample']['path']);pieces=[]
  for n,cap in p['caps'].items():pieces.append(table.filter(pc.and_(pc.equal(table['native_security_id'],int(n)),pc.less_equal(table['date'],pa.scalar(__import__('datetime').date.fromisoformat(cap),type=pa.date32())))))
  combined=pa.concat_tables(pieces);assert len(combined)>0 and set(combined['native_security_id'].to_pylist())==set(map(int,p['per_native']));folder=own/'verified_input_v1';folder.mkdir();pq.write_table(combined,folder/'sample_prefix.parquet',compression='zstd');refs={}
  for name,r in old['public_reference_checkpoints'].items():checked(r);dest=folder/name;shutil.copyfile(r['path'],dest);refs[name]=pin(dest)
  receipt=dict(status='PASS_INPUT_ONLY',sample=pin(folder/'sample_prefix.parquet'),prepared_sample_rows=len(combined),public_reference_checkpoints=refs,inherited_input=p['original_B_receipt_preserved'],input_scope='projection of previous full-field independent QA within each verified native cap; no new-source read',original_A_selection=pin(PLAN),original_source_opens=0,production_result_opens=0,effects=False)
 save(own/'verified_input_v1/input_receipt.json',receipt);return receipt

''' +s[end:]
 s=s.replace('setup(H,{110554,113562})',"setup(H,set(map(int,doc(PLAN)['per_native'])))").replace("result['keys']==1403","result['keys']==doc(PLAN)['keys_count']")
 a0=s.index('def compare_phase():');a1=s.index("if __name__=='__main__':",a0)
 s=s[:a0]+'''def compare_phase():
 p=doc(PLAN);bucket,year,last=p['bucket'],p['year'],p['last_index'];own=H/f'bucket_{bucket:02}';ip=doc(own/'verified_input_v1/input_receipt.json');er=doc(own/'expected_v1/oracle_receipt.json');rb=doc(own/'expected_v1/readback_receipt.json');assert er['keys']==rb['keys']==p['keys_count']
 expected=save(H/'SUPPLEMENT_EXPECTED_READY.json',dict(status='A_PRESELECTED_SUPPLEMENT_EXPECTED_READBACK_READY',keys=p['keys_count'],oracle=pin(own/'expected_v1/oracle_receipt.json'),readback=pin(own/'expected_v1/readback_receipt.json'),selection=pin(PLAN),source_contracts=er['source_contracts'],original_B_expected_modified=False,effects=False));E=G/f'month61_{bucket}_{year}_microbatch_process_v1';checked(pin(E/'ROOT_FULL_RECOVERY_ACCEPTANCE.json'));sys.path.insert(0,str(E));load(E/'micro_context.py','micro_context');T=load(E/'tests.py','_frozen_original_scope_binding');annual,loaded=T.actual_binding();runner,plan,prepared,chooser,independent=loaded;check,c,kernel,original_context,_=independent;out=G/f'month61_remaining_native/runs/{p["scope"]}';ready=doc(out/f'producer_attempts/{last:03d}/RESULT_READY.json');note=ready['input_io'];versions=dict(commit_schema_version=runner.COMMIT_VERSION,commit_verifier_sha256=runner.VERIFIER_SHA,checkpoint_launcher_sha256=runner.LAUNCHER_SHA,checkpoint_runtime_config_sha256=runner.RUNTIME_SHA)
 product,bound=check.inspect_product(c,out,plan,ready['commits'],note['identity'],versions);product['pid']=note['pid'];versions['axis_sha256']=runner.AXIS_CODE_SHA;wanted=set(map(tuple,p['keys']));summary=original_context['summary']|dict(sample_keys=len(wanted),sample_sha=hashlib.sha256(json.dumps(sorted(wanted),sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()).hexdigest());profile=original_context['annual']['profile']|dict(sample=wanted,sample_states=er['states_by_year'][str(year)]);refs={str(q.relative_to(own)):pin(q)for folder in ['verified_input_v1','expected_v1']for q in(own/folder).iterdir()if q.is_file()};ctx=original_context|dict(home=own,expected=expected,refs=refs,rows=ip['prepared_sample_rows'],sample_total=p['keys_count'],summary=summary,annual=dict(plan=plan,profile=profile));work=H/f'comparison_{year}';work.mkdir();row,result,readset=check.compare_native(c,ctx,ip['public_reference_checkpoints'],product,bound,pin(out/f'producer_attempts/{last:03d}/RESULT_READY.json'),versions,[pin(E/'ROOT_FULL_RECOVERY_ACCEPTANCE.json'),pin(PLAN),expected],work,kernel);assert row['sample_keys']==len(wanted)and row['differences']==dict(structure=0,sample=0)
 answer=dict(status='ORIGINAL_A_PRESELECTED_EXTRA_KEYS_INDEPENDENTLY_COMPARED',scope=p['scope'],keys=p['keys_count'],summary=row,result=result,readset=readset,input=pin(own/'verified_input_v1/input_receipt.json'),expected=expected,original_B_samples_preserved=1464,original_production_recomputed=False,formal_write=False);save(H/'SUPPLEMENT_RESULT.json',answer);return answer

''' +s[a1:]
 # Per-profile own checkpoint path, all numerical kernels remain imported frozen originals.
 s=s.replace("own=H/'bucket_26';",f"own=H/'bucket_{bucket:02}';")
 s=s.replace('G=H.parent;','G=H.parents[1];');(H/'recover.py').write_text(s);rs=(G/'month61_A_sample_supplement_execution_v2/run.py').read_text().replace('G=H.parent\n','G=H.parents[1]\n');(H/'run.py').write_text(rs);print(H,len(keys),mode)
