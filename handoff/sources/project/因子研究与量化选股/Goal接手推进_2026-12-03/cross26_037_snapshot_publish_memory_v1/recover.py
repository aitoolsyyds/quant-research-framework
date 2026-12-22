"""Read and republish already-calculated cache bytes only; no runtime/quotes/formulas."""
from pathlib import Path
import importlib.util,json,os,sys,resource,time,gc,copy
H=Path(__file__).resolve().parent;OLD=H.parent/'cross26_037_production_cache_candidate_v1'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def save(p,x):
 with p.open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
def fail(f):
 try:f()
 except(ValueError,AssertionError):return
 raise AssertionError('NEGATIVE_NOT_REJECTED')
def main(kind):
 assert kind in ['baseline','candidate','fixtures','fixtures2'];new=load(H/'transaction.py','_private_candidate');old=load(OLD/'transaction.py','_frozen_baseline');plan=json.loads((H/'PLAN.json').read_bytes())
 for r in plan['pins']:assert new.pin(r['path'])==r
 if kind in ['fixtures','fixtures2']:
  # Existing original artificial C47 test is reused with its own immutable inputs;
  # only its transaction module/HERE output root change. No real market math.
  integration=load(OLD/'integration.py','_original_fixture_integration');integration.tx=new;sys.modules['integration']=integration
  test=load(OLD/'tests.py','_original_fixture');test.T=new;test.HERE=OLD;work=H/'artificial2';work.mkdir();publication=test.fixture_compute(work)
  d=json.loads(next((work/'fixture_cache').glob('*.json')).read_bytes());root=H/'race';root.mkdir();first=new.publish(root,new.digest(d['key']),d);original_bytes=(root/(new.digest(d['key'])+'.json')).read_bytes();other=copy.deepcopy(d);other['creator']=other['creator']|dict(pid=other['creator']['pid']+1);second=new.publish(root,new.digest(d['key']),other);assert second[0]=='EQUIVALENT_FIRST_WINNER_RETAINED'and second[2]==d['creator']and(root/(new.digest(d['key'])+'.json')).read_bytes()==original_bytes
  # Force the actual link-race handler deterministically while preserving a fully valid first winner.
  root2=H/'forced_race';root2.mkdir();real_link=new.os.link
  def racing(src,dst):
   Path(dst).write_bytes(new.blob(other));raise FileExistsError(dst)
  try:
   new.os.link=racing;race=new.publish(root2,new.digest(d['key']),d)
  finally:new.os.link=real_link
  assert race[0]=='EQUIVALENT_FIRST_WINNER_RETAINED'and race[2]==other['creator']and json.loads(Path(race[1]['path']).read_bytes())==other
  negatives=[]
  for field in ['schema','key','before','after','after_sha256','creator_contract']:
   bad=copy.deepcopy(other)
   if field=='creator_contract':bad[field]['source_version']='DRIFT'
   elif field in ['key','before','after']:bad[field]=['NoneType',None]
   else:bad[field]='DRIFT'
   fail(lambda:new.equivalent_winner(d,bad));negatives.append(field)
  # All transition/schema/restore/bind/mathematics functions remain byte-for-byte source-equivalent.
  import ast
  def funcs(p):return {n.name:ast.dump(n)for n in ast.parse(p.read_text()).body if isinstance(n,ast.FunctionDef)}
  a,b=funcs(OLD/'transaction.py'),funcs(H/'transaction.py');assert {k for k in a if a[k]!=b[k]}=={'pin','publish'}
  save(H/'FIXTURE_RESULT.json',dict(status='PASS_ARTIFICIAL_ORIGINAL_FULL_SOURCE_LOOP_AND_PUBLICATION_PATHS',publication=publication,firstwinner_and_forced_link_race=True,full_transition_schema_source_drift_negatives=negatives,unchanged_functions=[k for k in a if a[k]==b[k]],real_factor_calls=0,producer_memory_solved=False));return
 T=old if kind=='baseline'else new;root=H/(kind+'_republication');root.mkdir();results=[]
 for r in sorted(plan['cache_pins'],key=lambda r:r['bytes']):
  start=time.perf_counter();doc=json.loads(new.checked(r).read_bytes());name=Path(r['path']).stem;assert T.digest(doc['key'])==name
  ref_before=new.pin(r['path']);kind_result,ref,creator=T.publish(root,name,doc)
  assert kind_result=='ORIGINAL_FULL_MISS_PERSISTED'and ref['bytes']==r['bytes']and ref['sha256']==r['sha256']and creator==doc.get('creator')and new.pin(r['path'])==ref_before
  results.append(dict(cache_name=name,bytes=r['bytes'],content_sha256=r['sha256'],publication_kind=kind_result,creator=creator,seconds=time.perf_counter()-start,process_highwater_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,full_document_binding_and_typed_transition_validated=True));del doc;gc.collect()
 save(H/(kind.upper()+'_RESULT.json'),dict(status='PASS_REAL_SEVEN_CACHE_FULL_PUBLICATION_REPLAY_NO_FACTOR',kind=kind,files=results,highwater_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,real_factor_calls=0,producer_memory_solved=False))
if __name__=='__main__':main(sys.argv[1])
