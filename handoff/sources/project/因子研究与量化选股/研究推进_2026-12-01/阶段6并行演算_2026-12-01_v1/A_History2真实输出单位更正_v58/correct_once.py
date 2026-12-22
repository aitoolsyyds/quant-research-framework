from pathlib import Path
from collections import Counter
import json,gzip,hashlib,os,sys,resource,time
H=Path(__file__).resolve().parent;P=H.parent;B=P/'B_History2输出单位边界_v45';R=P/'D_统一REAL分批运行_v47/history_beta_release_v6/runs/real_history_beta_fixed202012_recovery_v6'
ledger=[];start=time.time()
def sha(b):return hashlib.sha256(b).hexdigest()
def read(p,cat,pin=None):
 a=p.stat();b=p.read_bytes();z=p.stat();assert(a.st_size,a.st_mtime_ns)==(z.st_size,z.st_mtime_ns)
 if pin:assert(len(b),sha(b))==(pin['bytes'],pin['sha256'])
 ledger.append(dict(path=str(p),bytes=len(b),sha256=sha(b),mtime_ns=a.st_mtime_ns,category=cat,opens=1));return b
 def_unreachable=None
def save(n,x):
 b=(json.dumps(x,ensure_ascii=False,indent=2,sort_keys=True,allow_nan=False)+'\n').encode();(H/n).write_bytes(b);return dict(path=n,bytes=len(b),sha256=sha(b))
def canonical(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
def same(a,b):
 if type(a)is not type(b):return False
 if type(a)is dict:return a.keys()==b.keys() and all(same(a[k],b[k]) for k in a)
 if type(a)is list:return len(a)==len(b) and all(same(x,y) for x,y in zip(a,b))
 if type(a)is float:return a.hex()==b.hex()
 return a==b
mraw=read(B/'delivery_manifest.json','control');assert sha(mraw)=='3326a4102ac7314cfebea407fd04983caead3a4971a4ec572bc1b40af4c3f65a'
m=json.loads(mraw);mp={x['relative_path']:x for x in m['files']}
code=read(B/'history_units.py','code',mp['history_units.py']);assert sha(code)=='2d578cf9ffbc369a3769d4e8fc1500deb1541e1418957d6d2cf01bb9c8f41e7a'
mappingraw=read(B/'unit_mapping.json','control',mp['unit_mapping.json']);mapping=json.loads(mappingraw)
# Frozen boundary transitive imports are public helpers only; explicitly ledger their source bytes.
for p in [P/'B_财报162输出单位边界_v43/unit_boundary.py',P/'D_REAL统一计算入口_v46/support.py',P/'B_MONTH56输出说明修正_v41/output_metadata.py']:read(p,'code')
ns={'__file__':str(B/'history_units.py'),'__name__':'A58_boundary'};exec(compile(code,ns['__file__'],'exec'),ns);boundary=ns['HistoryUnitBoundary'](mapping)
cp=R/'commits/HISTORY2.json';craw=read(cp,'control');assert sha(craw)=='3422b0746cdcc6096f09bf128d2e22310f9010e4c2fff4fac4c0530228128736';commit=json.loads(craw);assert commit['rows']==5180 and len(commit['parts'])==21 and commit['batch']=='HISTORY2'
assert sum(x['bytes'] for x in commit['parts'])<8*2**20
save('STARTED.json',dict(PID=os.getpid(),parent_commit_sha256=sha(craw),part_readset=commit['parts'],scope='5180 unit_basis only; no fields added/deleted, no formula'))
expected={(sid,target,comp,'202012') for sid,s in mapping['sources'].items() for target in s['targets'] for comp in s['components']};assert len(expected)==5180
seen=set();sources=set();proof=[];newpins=[];states=Counter();units=Counter();changes=0;invariants=0
for i,pin in enumerate(commit['parts']):
 p=(R/pin['path']).resolve();assert p.is_relative_to((R/'parts').resolve());raw=read(p,'HISTORY2_new_result_part',pin)
 with gzip.GzipFile(fileobj=__import__('io').BytesIO(raw)) as g:plain=g.read(8*2**20+1)
 assert len(plain)<=8*2**20
 original=[json.loads(line) for line in plain.splitlines() if line];fixed=[]
 for ordinal,old in enumerate(original):
  key=(old['source_id'],old['security_id'],old['component_id'],old['period_id']);assert key in expected and key not in seen;seen.add(key);sources.add(key[0])
  new=boundary.correct(old);assert new.keys()==old.keys();assert old['unit_basis']!=new['unit_basis'];changes+=1
  want=mapping['sources'][key[0]]['output_unit'];assert new['unit_basis']==want
  a={k:v for k,v in old.items() if k!='unit_basis'};b={k:v for k,v in new.items() if k!='unit_basis'};assert same(a,b)
  ah=sha(canonical(a));bh=sha(canonical(b));assert ah==bh;invariants+=len(a)
  proof.append(dict(parent_part=pin['path'],parent_row_ordinal=ordinal,key=key,old_nonunit_sha256=ah,new_nonunit_sha256=bh,unchanged_old_fields=len(a),old_unit=old['unit_basis'],new_unit=want,old_row_sha256=sha(canonical(old)),new_row_sha256=sha(canonical(new))))
  fixed.append(new);states[new['state']]+=1;units[want]+=1
 newraw=gzip.compress(b''.join(canonical(row)+b'\n' for row in fixed),mtime=0);name=f'HISTORY2_unit_corrected_{i:05d}.jsonl.gz';(H/name).write_bytes(newraw)
 newpins.append(dict(path=name,bytes=len(newraw),sha256=sha(newraw),rows=len(fixed),parent_part=pin))
 assert p.stat().st_size==len(raw) and p.stat().st_mtime_ns==ledger[-1]['mtime_ns']
 print('PART',i,'rows',len(fixed),'parentSHA',pin['sha256'],'newSHA',sha(newraw),flush=True)
assert seen==expected and len(sources)==2 and changes==5180
assert units=={'weightedordinalrank':2590,'log-sales-growth perlogRDintensity slope':2590};assert dict(states)==commit['states']
assert sum(x['bytes'] for x in newpins)<8*2**20
save('row_invariance_proof.json',dict(rows=proof,nonunit_fields_exact=invariants,method='Independent typed recursive comparison plus own canonical hashes, not boundary self-check equality/digest'))
save('incremental_commit.json',dict(batch='HISTORY2',generation='A58_DECLARED_OUTPUT_UNIT_ONLY_V1',parent_commit=dict(path=str(cp),bytes=len(craw),sha256=sha(craw)),parts=newpins,rows=5180,sources=2,states=states,output_units=units,fields_added=0,fields_removed=0,existing_field_changed=dict(unit_basis=5180),status='WAIT_CONTROLLER_INDEPENDENT_ACCEPTANCE'))
rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024);assert rss<=2**30
numeric=sum(x['bytes'] for x in ledger if x['category']=='HISTORY2_new_result_part');assert numeric<8*2**20
save('read_ledger.json',dict(reads=ledger,new_result_numeric_bytes=numeric,new_result_part_reads=21,source_data_reads=0,old_answer_reads=0,math_calls=0,transitive_import_note='Public support/encoding imports reread by standard loader, public bytecode not syscall-metered; no numeric source'))
save('result.json',dict(status='PASS_SAME_VALUE_UNIT_CORRECTION_WAIT_CONTROLLER',PID=os.getpid(),actual_exit=0,rows=5180,sources=2,parts=21,changed_units=units,changed_existing_fields=dict(unit_basis=5180),nonunit_old_fields_exact=invariants,states=states,numeric_read_bytes=numeric,code_control_metered_bytes=sum(x['bytes'] for x in ledger if x['category']!='HISTORY2_new_result_part'),RSS_peak_bytes=rss,seconds=time.time()-start,new_parts=newpins,source_math_calls=0,old_answer_reads=0))
print('A58',os.getpid(),'PASS',dict(units),'numeric',numeric,'RSS',rss,flush=True)
