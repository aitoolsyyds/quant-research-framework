from pathlib import Path
import json,hashlib,gzip,os,resource,sys,time
H=Path(__file__).resolve().parent;P=H.parent;B=P/'B_MONTH56输出说明修正_v41';R=P/'D_统一REAL分批运行_v47/runs/real_8family_fixed202012_v1'
ledger=[];pins=[];start=time.time()
def sha(b):return hashlib.sha256(b).hexdigest()
def read(p,category,pin=None):
 before=p.stat();raw=p.read_bytes();after=p.stat();assert(before.st_size,before.st_mtime_ns)==(after.st_size,after.st_mtime_ns)
 if pin:assert(len(raw),sha(raw))==(pin['bytes'],pin['sha256'])
 ledger.append(dict(path=str(p),bytes=len(raw),sha256=sha(raw),category=category,opens=1,mtime_ns=before.st_mtime_ns));return raw
 def_unreachable=None
def save(n,x):
 b=(json.dumps(x,ensure_ascii=False,sort_keys=True,indent=2,allow_nan=False)+'\n').encode();(H/n).write_bytes(b);return dict(path=n,bytes=len(b),sha256=sha(b))
def canon(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
def identical(a,b):
 if type(a)is not type(b):return False
 if isinstance(a,dict):return a.keys()==b.keys() and all(identical(a[k],b[k]) for k in a)
 if isinstance(a,list):return len(a)==len(b) and all(identical(x,y) for x,y in zip(a,b))
 if type(a)is float:return a.hex()==b.hex()
 return a==b
# Public frozen bindings, no independent accepted answer or original source opened.
bmanifest=read(B/'delivery_manifest.json','control');assert sha(bmanifest)=='1a8817fd763a1d6bd612364cc73bff08d3e7ff0969ffe53a5202be0e7759a74c'
manifest=json.loads(bmanifest);lookup={r['relative_path']:r for r in manifest['files']}
code=read(B/'output_metadata.py','code',lookup['output_metadata.py']);assert sha(code)=='dcf391e5fecd9492ffa02b286a29cd062084178cb9249ee36eb5781279221617'
mappingraw=read(B/'metadata_mapping.json','control',lookup['metadata_mapping.json']);mapping=json.loads(mappingraw)
env={'__file__':str(B/'output_metadata.py'),'__name__':'A53_frozen_boundary'};exec(compile(code,env['__file__'],'exec'),env);boundary=env['Boundary'](mapping)
commitpath=R/'commits/MONTH56.json';commitraw=read(commitpath,'control');commit=json.loads(commitraw);assert commit['batch']=='MONTH56' and commit['rows']==179 and len(commit['parts'])==1
partpin=commit['parts'][0];src=(R/partpin['path']).resolve();assert src.is_relative_to((R/'parts').resolve()) and partpin['bytes']<=16*2**20
save('STARTED.json',dict(PID=os.getpid(),source_commit_sha256=sha(commitraw),input_pin=partpin,allowed_changed_existing_fields=dict(unit_basis=179,project_version=3),rule='High52 project_version only; all other original fields exact; no formulas',numeric_read_cap=16*2**20))
raw=read(src,'MONTH56_numeric_part',partpin)
# Capture standard-json parsed rows at the boundary's single original parse, avoiding a second original decode.
original=[];standard_json=json
class CaptureJSON:
 @staticmethod
 def loads(line):
  r=standard_json.loads(line);original.append(r);return r
 dumps=staticmethod(standard_json.dumps)
env['json']=CaptureJSON
newraw,helper_receipt=boundary.overlay_buffer(raw,partpin['sha256'])
env['json']=standard_json
corrected=[json.loads(line) for line in gzip.decompress(newraw).splitlines() if line]
assert len(original)==len(corrected)==179
expected_keys={(sid,'SHARADAR:'+str(pid),comp,'202012') for sid,s in mapping['sources'].items() for pid in s['allowed_native_ids'] for comp in s['components']}
oldkeys=[(r['source_id'],r['security_id'],r['component_id'],r['period_id']) for r in original];newkeys=[(r['source_id'],r['security_id'],r['component_id'],r['period_id']) for r in corrected]
assert len(set(oldkeys))==179 and set(oldkeys)==expected_keys and oldkeys==newkeys and len({k[0] for k in oldkeys})==56
added_allowed={'metadata_overlay_version','input_role_units','native_component_project_version','native_component_unit','approved_math_project_version'}
proof=[];counts={'unit_basis':0,'project_version':0};invariant_scalars=0
for key,old,new in zip(oldkeys,original,corrected):
 sid=old['source_id'];rule=mapping['sources'][sid];changed=[k for k in old if not identical(old[k],new.get(k))]
 assert set(old)<=set(new) and set(new)-set(old)<=added_allowed
 assert set(changed)<= {'unit_basis','project_version'}
 assert new['unit_basis']==rule['output_unit'] and new['project_version']==rule['approved_project_version']
 if 'project_version' in changed:assert sid=='OSAP:2026.10:High52'
 for k in changed:counts[k]+=1
 immutable_old={k:v for k,v in old.items() if k not in {'unit_basis','project_version'}}
 immutable_new={k:new[k] for k in old if k not in {'unit_basis','project_version'}}
 assert identical(immutable_old,immutable_new)
 # Own independent hashes cover every unchanged old field, including tagged float hex, NULL, state, clocks and locators.
 beforehash=sha(canon(immutable_old));afterhash=sha(canon(immutable_new));assert beforehash==afterhash
 proof.append(dict(key=key,changed=changed,unchanged_old_fields=len(immutable_old),old_invariant_sha256=beforehash,new_invariant_sha256=afterhash,raw_value_unchanged=identical(old.get('raw_value'),new.get('raw_value')),old_row_sha256=sha(canon(old)),new_row_sha256=sha(canon(new))))
 invariant_scalars+=len(immutable_old)
assert counts==dict(unit_basis=179,project_version=3),counts
assert len(newraw)<=16*2**20
(H/'MONTH56_metadata_corrected_00000.jsonl.gz').write_bytes(newraw)
newpin=dict(path='MONTH56_metadata_corrected_00000.jsonl.gz',bytes=len(newraw),sha256=sha(newraw),rows=179)
save('row_invariance_proof.json',dict(rows=proof,total_unchanged_old_fields=invariant_scalars,comparison='Independent recursive exact type/key comparison; floats hex and encoded tags retained; only two whitelisted existing fields excluded'))
save('helper_receipt.json',helper_receipt)
save('incremental_commit.json',dict(batch='MONTH56',generation='A53_MONTH56_METADATA_ONLY_V1',parent_commit=dict(path=str(commitpath),bytes=len(commitraw),sha256=sha(commitraw)),parent_part=dict(path=str(src),**{k:v for k,v in partpin.items() if k!='path'}),parts=[newpin],rows=179,sources=56,changed_existing_counts=counts,states=commit['states'],status='WAIT_INDEPENDENT_CONTROLLER_ACCEPTANCE',original_D47_unmodified=True))
# No second source body read: stat and previously verified buffer hashes retain exact parent binding.
assert src.stat().st_size==partpin['bytes'] and src.stat().st_mtime_ns==ledger[-1]['mtime_ns']
assert commitpath.stat().st_size==len(commitraw)
rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
assert rss<=2**30
save('read_ledger.json',dict(reads=ledger,source_part_reads=1,source_part_bytes=len(raw),source_original_body_reads=0,accepted_old_answer_reads=0,factor_calls=0,note='Original part parsed once inside frozen overlay; captured JSON rows independently compared to new output. New output decoded in memory. No helper invariance hash used as independent expected.'))
save('result.json',dict(status='PASS_METADATA_CORRECTION_WAIT_CONTROLLER',PID=os.getpid(),actual_exit=0,rows=179,sources=56,changed=counts,all_other_old_fields_exact=True,total_unchanged_old_fields=invariant_scalars,new_part=newpin,original_part_sha256=partpin['sha256'],RSS_peak_bytes=rss,seconds=time.time()-start,numeric_bytes=len(raw),code_control_bytes=sum(r['bytes'] for r in ledger if r['category']!='MONTH56_numeric_part'),math_calls=0))
print(json.dumps(dict(PID=os.getpid(),status='PASS',rows=179,changed=counts,newpart=newpin,RSS=rss)),flush=True)
