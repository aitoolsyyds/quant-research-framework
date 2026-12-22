from pathlib import Path
import importlib.util,json,time
HERE=Path(__file__).resolve().parent
sp=importlib.util.spec_from_file_location('_lane_metadata_prepare',HERE/'run.py');m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m)
scopes=[];snapshot=[]
for b in[27,30]:
 for y in['2024','2025']:
  own=m.V3/'scopes'/f'bucket_{b}'/y/'ns1';t=m.doc(own/'TARGETS.json');pre=m.doc(own/'PRESPECIFIED_READY.json');s=m.doc(own/'SCOPE_READY.json');item=dict(kind='split_ns1',bucket=b,year=y,write_path=str(own),keys=t['component_keys'],natives=len(t['targets']),sample_cases=pre['sample_cases'],inventory_scope=s['full_scope']);scopes.append(item)
  p=m.load(m.V3/'production.py','_lane_prepare_prod');source=p.EXPECTED/'scopes'/f'bucket_{b}'/y/'ns1';p.expected_binding(source);snapshot.append(dict(kind='split_ns1',bucket=b,year=y,checked_natives=len(list(own.glob('CHECK_*.json'))),native_attempts=(own/'native').exists(),runs=(own/'runs').exists(),expected_native0=True,keys=item['keys'],samples=item['sample_cases']))
for x in m.doc(m.OLD/'PLAN.json')['scopes']:
 scopes.append(x|dict(kind='old_ns1'));own=Path(x['write_path']);snapshot.append(dict(kind='old_ns1',bucket=x['bucket'],year=x['year'],checked_natives=len(list(own.glob('CHECK_*.json'))),runs=len(list((own/'runs').iterdir()))if(own/'runs').exists()else 0,expected_exists=(own/'EXPECTED_READY.json').exists(),production_release_exists=(own/'PRODUCTION_RELEASE.json').exists(),keys=x['keys'],samples=x['sample_cases']))
assert len(scopes)==32 and sum(x['keys']for x in scopes[:4])==13490356 and sum(x['sample_cases']for x in scopes[:4])==220
m.save(HERE/'PLAN.json',dict(status='PREPARED_NOT_STARTED',scopes=scopes,scope_count=32,priority_split_scope_count=4,split_natives=185,split_keys=13490356,split_samples=220,old_scope_count=28,old_keys=86742000,old_samples=1692,keys=sum(x['keys']for x in scopes),single_lane=True,formal_write=False,expected_policy='reuse all frozen split and27/2010 expected; other27 old scopes get first original expected only',resource_precondition='ROOT waits for current NS2 parent10914/other active lanes and reassesses slot; no extra concurrency'))
own=m.OLD/'scopes/bucket_27/2010';n=109595;target=m.doc(own/'TARGETS.json');days=target['targets'][str(n)];check=m.doc(own/f'CHECK_{n}.json');ready=m.doc(m.checked(check['ready']));binding=m.doc(own/f'runs/{n}/SCOPE.json');assert ready['binding']==binding and ready['keys']==316*len(days)==79632 and check['counts']['numeric']['checked']==16;assert binding['schedule']==m.ev.digest({str(n):days})and binding['scope']==[n]
s=m.doc(own/'SCOPE_READY.json');complete,=[r for r in s['input_controls']if Path(r['path']).name=='INPUT_COMPLETE.json'];inputsha=m.ev.digest([m.pin(own/p)for p in['SCOPE_READY.json','TARGETS.json','PRESPECIFIED_READY.json','EXPECTED_READY.json']]+[complete,*s['parts']]);assert binding['input']==inputsha
checkphase=m.ev.original.phase(own,str(n),'check');assert m.doc(own/f'native/{n}/check.log')==check;segments=[]
for i,path in enumerate(sorted((own/'segments').glob(f'{n}_segment*.json')),1):
 task=f'{n}_segment{i:03d}';assert path.name==task+'.json';phase=m.ev.original.phase(own,task,'compute');result=m.doc(path);assert result['pid']==phase['pid']and result['result']['published']<=12;segments.append(dict(phase=phase,result=m.pin(path)))
assert segments and m.doc(Path(segments[-1]['result']['path']))['result']['complete']is True
nr=m.doc(m.checked(ready['natives'][0]));keys=tablebytes=0
for ref in nr['blocks']:
 cm=m.doc(m.checked(ref));assert cm['binding']==binding and cm['native']==n and cm['keys']==316*len(cm['dates']);keys+=cm['keys'];tablebytes+=sum(x['bytes']for x in cm['tables'].values())
assert keys==79632
m.save(HERE/'OLD_FIRST_NATIVE_SOURCE_MAP.json',dict(status='EXISTING_OWNER_METADATA_AND_REAL_PHASES_VERIFIED_NOT_RECOMPUTED',native=n,bucket=27,year='2010',original_owner=str(own),check=m.pin(own/f'CHECK_{n}.json'),ready=check['ready'],check_phase=checkphase,compute_segments=segments,source_binding=binding,expected=check['expected'],keys=keys,samples=16,committed_table_bytes=tablebytes,blocks=len(nr['blocks']),parent55919_observed_identity=m.q.process_identity(55919),new_queue_phase_claimed=False,table_payloads_opened=False))
m.save(HERE/'COVERAGE_SNAPSHOT.json',dict(status='LIMITED_27_30_METADATA_SNAPSHOT',observed_at=time.time(),scopes=snapshot,current_ns2_parent10914=m.q.process_identity(10914),old_parent55919=m.q.process_identity(55919),already_checked_old_native_keys=79632,already_checked_old_native_samples=16,full_scopes_collected=0,formal_credit=0));print(json.dumps(dict(scopes=32,keys=sum(x['keys']for x in scopes),old_reused_keys=keys,old_table_bytes=tablebytes,ns2_parent_active=m.q.process_identity(10914)is not None)))
