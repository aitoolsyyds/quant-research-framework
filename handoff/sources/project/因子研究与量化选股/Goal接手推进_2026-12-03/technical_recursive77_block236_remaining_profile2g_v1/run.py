from pathlib import Path
import sys,json,os,ast,time,subprocess,shutil,fcntl
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H));import api
assert Path(api.__file__).resolve()==H/'api.py'
sys.path.insert(0,str(api.G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity

def stub(scope):
 scope.mkdir(parents=True);ref=api.pin(H/'recover.py');(scope/'recover.py').write_text("from pathlib import Path\nimport sys,hashlib,importlib.util\nr="+repr(ref)+"\np=Path(r['path']);assert hashlib.sha256(p.read_bytes()).hexdigest()==r['sha256']\nsys.path.insert(0,str(p.parent))\ns=importlib.util.spec_from_file_location('_block236_exact_native',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.main(Path(__file__).resolve().parent)\n")
def admission(l):
 source=api.FROOT/'run.py';nodes=[n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name in ['resource','admission']];ns=dict(H=H,subprocess=subprocess,shutil=shutil,time=time,json=json);exec(compile(ast.Module(body=nodes,type_ignores=[]),str(source)+':same_headroom_gate','exec'),ns);return ns['admission'](l)
def main():
 assert sys.argv[1:]in [['preflight'],['run']];cfg,p,full,l=api.release();ns,_,proof=api.bound();api.merge_function();compute=api.remaining(api.numerical(),p,'compute');storage=api.remaining(api.numerical(),p,'storage');assert compute['already_used_seconds']>=795.7691655429662 and storage['already_used_seconds']>=133.51421979197767
 if sys.argv[1]=='preflight':print(json.dumps(dict(status='ADOPTED_DEC12_REUSE_ORIGINAL3DAY_AND428_STORE_METADATA0',new_days=p['days'],new_keys=321,reused_keys=107,block_keys=428,full_with_finite_keys=1264,compute=compute,storage=storage,formula_calls=0)));return
 api.selection('compute',p);api.selection('storage',p);api.selection('merge',full)
 with(H/'execution.lock').open('a')as lock,(api.Q/'queue.lock').open('r')as old:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);fcntl.flock(old,fcntl.LOCK_EX|fcntl.LOCK_NB);assert not api.numerical().exists()and not api.merged_scope().exists(),'FRESH_NO_AUTO_RETRY'
  gate=admission(l);api.guard(p);stub(api.numerical());stub(api.merged_scope());api.save(api.merged_scope()/'CHAIN_INPUT.json',dict(commits=cfg['chain']));api.save(H/'STARTED.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),argv=list(sys.orig_argv),profile=cfg['profile'],release=api.pin(H/'RELEASE.json'),reused_dec12_root=cfg['prior_single_day'],admission=gate,compute_budget=compute,storage_budget=storage));phase=api.make_phase()
  try:
   phase(api.numerical(),p,'compute');a=api.native('compute','NUMERICAL_RESULT.json');phase(api.numerical(),p,'storage');b=api.native('storage','STORAGE_RESULT.json');phase(api.merged_scope(),full,'merge');c=api.native('merge','BLOCK_STORAGE_RESULT.json');r=api.doc(api.merged_scope()/'BLOCK_STORAGE_RESULT.json');assert r['keys']==428 and r['full_block_capacity']['full_block_keys']==1264
   api.save(H/'TERMINAL.json',dict(status='ORIGINAL_BLOCK236_REUSED107_NEW321_RECURSIVE428_AND_FINITE836_FULL1264_CHECK0_WAIT_ROOT',compute=a,cold=b,merge=c,keys=428,full_block_keys=1264,dec12_not_recomputed=True,prior_finite836_not_recomputed=True,remaining_compute=api.remaining(api.numerical(),p,'compute'),remaining_storage=api.remaining(api.merged_scope(),full,'merge'),profile=cfg['profile'],formal_credit=0))
  except BaseException as e:api.save(H/'FAILED.json',dict(error=repr(e),no_auto_retry=True));raise
if __name__=='__main__':main()
