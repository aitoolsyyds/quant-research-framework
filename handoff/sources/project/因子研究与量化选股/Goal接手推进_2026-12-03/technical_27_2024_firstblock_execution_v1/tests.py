"""Artificial checkpoint, interpreter boundary and metadata only."""
from pathlib import Path
from datetime import date,datetime,timezone
import copy,hashlib,importlib.util,json,os,sys,tempfile
import recover as r

def rejects(fn):
 try:fn()
 except (ValueError,AssertionError):return
 raise AssertionError('EXPECTED_REJECTION')
def main():
 checks=0
 for p in r.HERE.glob('*.py'):compile(p.read_text(),str(p),'exec')
 checks+=1
 probe=r.doc(r.HERE/'INTERPRETER_PROBE.json')
 argv=[probe['launch_python'],'-B','-u',str(r.HERE/'recover.py'),'gate',r.TASK]
 runtime=[probe['runtime_python'],*argv[1:]]
 launch=dict(argv=argv,pid=os.getpid(),rss_cap=1<<30)
 olddoc=r.doc;oldargv=sys.orig_argv
 def fake_doc(p):return probe if Path(p).name=='INTERPRETER_PROBE.json' else launch
 try:
  r.doc=fake_doc;sys.orig_argv=runtime;r.runtime('gate');checks+=1
  sys.orig_argv=argv;rejects(lambda:r.runtime('gate'));checks+=1
  sys.orig_argv=[*runtime[:-1],'wrongtask'];rejects(lambda:r.runtime('gate'));checks+=1
 finally:r.doc=olddoc;sys.orig_argv=oldargv
 readset=r.doc(r.GOAL.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术265六日两桶校准入口准备_v125/readset.json')
 ref=readset['upstream_code']['checkpoint'];checkpoint=r.load(r.checked(ref),'_fixture_original_checkpoint')
 row=dict(native_security_id=109467,date=date(2024,1,2),source_namespace_id=1,source_row_id=1,original_row_group=0,original_row_offset=0,field_issue_mask=0,assumed_available_at=datetime(2024,1,3,tzinfo=timezone.utc),published_at=None,available_at=None)
 row.update({f:1.0 for f in checkpoint.FIELDS});row.update({f+s:True for f in checkpoint.FIELDS for s in ['_purpose_quality_ready','_domain_ready']})
 with tempfile.TemporaryDirectory() as td:
  root=Path(td);binding=dict(test_only=True,chunk_days=4);checkpoint.save(root,{109467:[row]},binding)
  values,manifest=checkpoint.load(root,binding);assert values[109467][0]['close']==1.0;checks+=1
  rejects(lambda:checkpoint.load(root,dict(test_only=True,chunk_days=1)));checks+=1
  data=(root/'window.parquet').read_bytes();(root/'window.parquet').write_bytes(data+b'bad');rejects(lambda:checkpoint.load(root,binding));checks+=1
  (root/'window.parquet').write_bytes(data)
  corrupted=copy.deepcopy(manifest);corrupted['natives'][0]['digest']='0'*64
  rejects(lambda:checkpoint.verify(data,corrupted));checks+=1
 # No actual checkpoint, namespace data, gate, driver or formula was executed.
 print(json.dumps(dict(status='PASS_PREEXECUTION_METADATA_AND_ARTIFICIAL_SOURCE_CHECKPOINT',checks=checks,real_quote_tables_decoded=0,gate_calls=0,compute_calls=0,phase_subprocesses_started=0)))
if __name__=='__main__':main()
