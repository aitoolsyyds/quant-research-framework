"""In-memory policy/schema fixtures only. Never launch phases or write native receipts."""
from unittest.mock import patch
from pathlib import Path
import copy,importlib.util,json
HERE=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_thin_controller_test',HERE/'run.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
def reject(fn):
 try:fn()
 except AssertionError:return
 raise AssertionError('NOT_REJECTED')
def main():
 cases=[];order=[];m.sequence(lambda k:order.append(k),lambda:order.append('compute_gate'),lambda:order.append('check_gate'));assert order==['compute','compute_gate','check','check_gate'];cases.append('compute_gate_before_check')
 def error():raise AssertionError('ARTIFICIAL_FAILURE')
 order=[];reject(lambda:m.sequence(lambda k:order.append(k),error,lambda:None));assert order==['compute'];cases.append('compute_gate_failure_no_check')
 order=[]
 def stage(k):order.append(k);error()
 reject(lambda:m.sequence(stage,lambda:None,lambda:None));assert order==['compute'];cases.append('compute_native_failure_no_check')
 p=dict(task='ARTIFICIAL_SCHEMA_ONLY');e=dict(pid=987654321,identity=[987654321,'ARTIFICIAL_START'],source='OWN_SUBPROCESS_WAIT',native_exit=0,reason=None);l=dict(pid=e['pid'],identity=e['identity'],argv=[str(m.GOAL.parent.parent/'.venv-qlib/bin/python'),'-B','-u',str(m.CANDIDATE/'recover.py'),'compute',p['task']],rss_cap=1<<30)
 def call(a,b,identity=lambda pid:None,groups=lambda:{}):
  with patch.object(m,'doc',side_effect=[a,b]):return m.native('compute',p,identity,groups)
 call(e,l);cases.append('positive_schema_fixture_only_no_native_evidence')
 for key,value in [('source','DRIVER_EXIT'),('native_exit',-15),('pid',123)]:
  bad=e|{key:value};reject(lambda:call(bad,l));cases.append(key+'_drift_rejected')
 bad=copy.deepcopy(l);bad['identity'][1]='DIFFERENT';reject(lambda:call(e,bad));cases.append('start_identity_drift_rejected')
 bad=copy.deepcopy(l);bad['argv'][-1]='OTHER';reject(lambda:call(e,bad));cases.append('argv_drift_rejected')
 reject(lambda:call(e,l,identity=lambda pid:tuple(e['identity'])));cases.append('live_pid_rejected');reject(lambda:call(e,l,groups=lambda:{e['identity'][0]:0}));cases.append('zero_rss_group_still_present_rejected')
 print(json.dumps(dict(status='ARTIFICIAL_IN_MEMORY_FLOW_AND_NATIVE_SCHEMA_FIXTURES_PASSED',cases=cases,count=len(cases),actual_phases_launched=0,native_receipts_written=0),ensure_ascii=False))
if __name__=='__main__':main()
