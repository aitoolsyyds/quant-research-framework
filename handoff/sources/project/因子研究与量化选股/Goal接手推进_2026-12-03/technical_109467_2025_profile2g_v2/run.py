from pathlib import Path
import sys,json,os,fcntl,ast,subprocess,shutil,time
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H));import api
assert Path(api.__file__).resolve()==H/'api.py'
sys.path.insert(0,str(api.G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity

def admission(l):
 source=api.FROOT/'run.py';tree=ast.parse(source.read_text());nodes=[n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name in ['resource','admission']];assert len(nodes)==2;ns=dict(H=H,subprocess=subprocess,shutil=shutil,time=time,json=json);exec(compile(ast.Module(body=nodes,type_ignores=[]),str(source)+':same_profile_admission','exec'),ns);return ns['admission'](l)
def preflight():
 p,l=api.release();compute,check,req,oracle,targets=api.bound();assert req['rss_cap']==2<<30 and req['output_cap']==1<<30 and req['arrow_cap']==128<<20 and req['threads']==2
 assert not list((api.OLD/'runs/109467/109467').glob('block_*/COMMIT.json'))and not list((api.OLD/'segments').glob('109467*'))and not(api.OLD/'CHECK_109467.json').exists()
 with(api.OLD/'owner.lock').open('r')as lease:fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
 b=api.remaining(H,api.phase_plan('109467_segment001','compute'),'compute');assert b['already_used_seconds']==p['prior_compute001_seconds']+p['prior_profile_compute001_seconds']
 return p,l,b

def main():
 assert sys.argv[1:]in [['preflight'],['run']];p,l,b=preflight()
 if sys.argv[1]=='preflight':print(json.dumps(dict(status='ORIGINAL_FULL265_YEAR_SOURCE_AND_NEW_PROFILE_FRONTDOOR0_NO_FORMULA',keys=79000,blocks=63,samples=16,source_rows=7044,old_commits=0,new_resources=l,first_compute_remaining=b,formula_calls=0)));return
 selection=api.doc(H/'EXECUTION_SELECTION.json');assert selection['status']=='DELEGATED_ORIGINAL2025_FULLYEAR_PROFILE2G_EXECUTION'and selection['release']==api.pin(H/'RELEASE.json')and selection['profile']==p['profile'],'EXACT_NEW_SCOPE_SELECTION'
 with(H/'execution.lock').open('a')as lock,(api.OLD/'owner.lock').open('r')as old:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);fcntl.flock(old,fcntl.LOCK_EX|fcntl.LOCK_NB);assert not(H/'runs').exists()and not(H/'native').exists(),'FRESH_NO_RETRY'
  window=admission(l);reuse=api.prepare_checkpoint();api.guard({});api.save(H/'STARTED.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),argv=list(sys.orig_argv),profile=p['profile'],release=api.pin(H/'RELEASE.json'),resources=l,source_reuse=reuse,original_time=b,admission=window));phase=api.make_phase();records=[]
  try:
   for i in range(1,7):
    task=f'109467_segment{i:03d}';phase(H,api.phase_plan(task,'compute'),'compute');r=api.doc(H/'segments'/(task+'.json'));assert r['result']['published']<=12;records.append(api.native(task,'compute',r))
    if r['result']['complete']:break
   assert r['result']['complete'];phase(H,api.phase_plan('109467','check'),'check');result=api.doc(H/'FINAL_CHECK_RESULT.json');check=api.native('109467','check',result);assert result['check']['counts']['structure']['checked']==79000 and result['check']['counts']['numeric']==dict(mode='prespecified_sample',checked=16,expected=16,differences=0)
   api.save(H/'TERMINAL.json',dict(status='ORIGINAL2025_FULL79000_STRUCTURE_AND16_GOLD_NEW_PROFILE0_WAIT_ROOT',phases=records,check=check,keys=79000,samples=16,profile=p['profile'],old_failure_preserved=True,all_keys_independent_arithmetic=False,annual_bytes=api.guard({}),formal_credit=0))
  except BaseException as e:api.save(H/'FAILED.json',dict(error=repr(e),no_auto_retry=True,old_failure_preserved=True));raise
if __name__=='__main__':main()
