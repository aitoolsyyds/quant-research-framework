from pathlib import Path
import json,hashlib,re,ast,subprocess,sys,collections
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;OLD=BASE/'other6_full_history_smoke_v1'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def read(p):return json.loads(p.read_bytes())
def write(p,x):
 with p.open('x') as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
def checkref(r):assert pin(Path(r['path']))==r
configs=[];entries=[];roots=[]
for task in sys.argv[1:]:
 bucket,year=task.split('.')[-2:];own=HERE/task/'execution_v1';dest=BASE/('other6_native_'+bucket+'_'+year+'_v1');dest.mkdir()
 c=read(own/'EXPECTED_CANDIDATE.json');samples=read(own/'SAMPLES.json');print('sample schema',type(samples).__name__);assert len({tuple(x['key']) for x in samples['samples']})==84;assert {tuple(x['key']) for x in samples['samples']}=={tuple(x['key']) for x in c['values']}
 assert c['sample_count']==len(c['values'])==84 and not c['production_results_opened'] and not c['production_operators_imported']
 for key in ['plan','samples','source_specs','input_projection','release']:checkref(c[key])
 native=[]
 for phase in ['projection','expected']:
  launch=BASE/'other6_special_oracle_v1/native'/task/(phase+'.launch.json');exit=BASE/'other6_special_oracle_v1/native'/task/(phase+'.exit.json');e=read(exit);l=read(launch);assert e['native_exit']==0 and e['reason'] is None and e['pid']==l['pid'];native += [pin(launch),pin(exit)]
 oldroot=read(OLD/'ORACLE_ROOT_ACCEPTANCE.json');root=dict(status='SPECIAL84_ROWS_SAMPLE_KEYS_AND_NATIVE_PROOFS_PROGRAM_VERIFIED',task=task,keys=read(own/'PLAN.json')['output_keys'],samples=84,states=dict(collections.Counter(x['state'] for x in c['values'])),candidate=pin(own/'EXPECTED_CANDIDATE.json'),projection=pin(own/'PROJECTION.json'),native=native,all_keys_independent_arithmetic=False,effects=False)
 write(dest/'ORACLE_ROOT_ACCEPTANCE.json',root)
 c['status']='OTHER39_DAILY6_INDEPENDENT_EXPECTED_READY';c['candidate']=pin(own/'EXPECTED_CANDIDATE.json');c['native_parent_review']=pin(dest/'ORACLE_ROOT_ACCEPTANCE.json');c['limitations']=read(OLD/'EXPECTED_READY.json')['limitations'];write(dest/'EXPECTED_READY.json',c)
 ad=read(OLD/'ADOPTION.json');ad.update(plan=pin(own/'PLAN.json'),independent_ready=pin(dest/'EXPECTED_READY.json'),scope='Exact frozen '+task+'; user Goal calculation correctness only');write(dest/'ADOPTION.json',ad)
 req=read(OLD/'REQUEST.json');req.update(output=str(dest/'outputs/real_first'),plan=pin(own/'PLAN.json'),adoption=pin(dest/'ADOPTION.json'),independent_ready=pin(dest/'EXPECTED_READY.json'));write(dest/'REQUEST.json',req)
 code=(OLD/'entry.py').read_text();oldplan=repr(read(OLD/'REQUEST.json')['plan']);assert oldplan in code;code=code.replace(oldplan,repr(req['plan'])).replace('other39-daily6.00.2010',task);(dest/'namespace_binding.py').write_text((BASE/'other6_special_oracle_v1/production_namespace.py').read_text());code=code.replace(' runner.load=scoped_load',' runner.load=scoped_load\n namespace=load(\"_special_exact_namespace\",HERE/\"namespace_binding.py\");namespace.bind(runner)');(dest/'entry.py').write_text(code);compile(code,str(dest/'entry.py'),'exec')
 release=read(OLD/'RELEASE.json');refs=[]
 for ref in release['pins']:
  p=Path(ref['path'])
  if p.is_relative_to(OLD):p=dest/p.relative_to(OLD)
  elif p.name=='PLAN.json':p=own/'PLAN.json'
  refs.append(pin(p))
 refs.append(pin(dest/'namespace_binding.py'));release['pins']=refs;write(dest/'RELEASE.json',release)
 cfg=read(OLD/'config.json');t=cfg['tasks'][0];t['id']=task;t['cwd']=str(dest)
 for key in ['command','check_command']:t[key]=[str(x).replace(str(OLD),str(dest)) for x in t[key]]
 t['outputs']=[str(dest/'outputs/real_first')];t['inputs']=[pin(dest/n) for n in ['REQUEST.json','EXPECTED_READY.json','ADOPTION.json','ORACLE_ROOT_ACCEPTANCE.json','RELEASE.json']]+[pin(own/'PLAN.json')];configs.append(t)
 pol=read(OLD/'policy.json')
 for e in pol['entries']:
  e['cwd']=str(dest);e['argv_prefix']=[str(x).replace(str(OLD),str(dest)) for x in e['argv_prefix']];e['tail_regex']=[e['role'],re.escape(str(dest/'outputs/real_first'))];e['pins']=[pin(dest/'entry.py') if Path(r['path'])==OLD/'entry.py' else r for r in e['pins']];e['pins'].append(pin(dest/'namespace_binding.py'));entries.append(e)
 roots.append(str(dest/'outputs'))
 p=subprocess.run([str(Path.cwd()/'.venv-qlib/bin/python'),'-B',str(dest/'entry.py'),'preflight'],capture_output=True,text=True);write(dest/'PREFLIGHT.json',dict(argv=p.args,native_exit=p.returncode,stdout=p.stdout,stderr=p.stderr));assert p.returncode==0,p.stderr
assert len(configs)==1;batch=dest;cfg=read(OLD/'config.json');cfg['tasks']=configs;write(batch/'config.json',cfg);pol=read(OLD/'policy.json');pol.update(state_dir=str(batch/'state'),output_roots=roots,entries=entries);write(batch/'policy.json',pol)
print('BUILT',batch)
