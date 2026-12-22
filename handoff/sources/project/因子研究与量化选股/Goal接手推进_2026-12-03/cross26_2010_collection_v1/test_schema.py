"""Artificial schema and in-memory transaction fixtures, never official evidence."""
from copy import deepcopy
from types import FunctionType
import json
import collect as c
import post as p

def schema_fixture():
 scope=dict(bucket=0,year='2010');request=dict(scope=scope,endpoint_block=8,sources=[dict(source_id=str(i)) for i in range(26)])
 ref=dict(path='/ARTIFICIAL/request',bytes=1,sha256='fixture');job=dict(bucket=0,keys=26,request=ref,gold=ref)
 gold=dict(request=ref,scope=scope,effects=False,values=[dict(key=[i],state='HELD') for i in range(312)]);witness=dict(samples=312,reference_unknowns_preserved=True)
 ready=dict(native_pid=10,request=ref,keys=26,sources=26,effects=False,states={'HELD':26});receipt=dict(status='passed',complete=True,scope=scope,full_keys=26,independent_samples=312,differences=0,effects=False,states={'HELD':26})
 method=dict(status='EXACT_ORIGINAL_PRODUCER_AND_STREAM_FULL_COMPARE_RETURNED',bucket=0,scope=scope,keys=26,samples=312,finite_arithmetic_cases=0,states={'HELD':26},request=ref,gold=ref,all_keys_independent_arithmetic=False,full_history_complete=False,formal_posted=False,efficacy_authorized=False,effects=False,budget=dict(output_bytes=256<<20,rss_bytes=1<<30,threads=2,endpoint_block=8))
 exits={k:dict(native_exit=0,reason=None,source='OWN_SUBPROCESS_WAIT',pid=pid,identity=[pid,'fixture'],peak_sampled_rss=100) for k,pid in [('compute',10),('check',11)]}
 launches={k:dict(pid=e['pid'],identity=e['identity'],argv=['ARTIFICIAL',k,'cross26.00.2010'],rss_cap=1<<30) for k,e in exits.items()}
 return [job,request,gold,witness,ready,receipt,method,exits['compute'],exits['check'],launches]

def main():
 fixture=schema_fixture();c.validate_documents(*fixture);rejected=0
 for index,field,value in [(4,'native_pid',999),(5,'independent_samples',311),(5,'differences',1),(7,'native_exit',-15),(6,'finite_arithmetic_cases',1),(4,'keys',25)]:
  bad=deepcopy(fixture);bad[index][field]=value
  try:c.validate_documents(*bad)
  except ValueError:rejected+=1
  else:raise AssertionError('invalid schema accepted')
 old=dict(keys=263952,prespecified_cases=312,finite_arithmetic_cases=0,states={'HELD':263952},evidence={'ARTIFICIAL':'old44'})
 old_event=dict(event=p.EVENT,task_id='cross26.44.2010',evidence=old['evidence'],keys=old['keys'],samples=312,states=old['states'],finite_arithmetic_samples=0)
 state=dict(raw={p.L.INDEX:b'ARTIFICIAL_FISCAL_INDEX_UNCHANGED',p.L.PROGRESS:p.L.wire({p.AXIS:p.metric({'cross26.44.2010':old})}),p.L.EVENTS:(json.dumps(old_event)+'\n').encode()})
 record=dict(task_id='cross26.00.2010',keys=26,prespecified_cases=312,finite_arithmetic_cases=0,states={'HELD':26},evidence={'ARTIFICIAL':'new00'})
 def synthetic_only(r):c.need(r==record,'ONLY_EXACT_ARTIFICIAL_TEST_RECORD')
 change=FunctionType(p.changes.__code__,p.changes.__globals__|{'verify_record':synthetic_only})
 added,after=change(None,deepcopy(state),[record]);assert added==['cross26.00.2010'];assert after[p.L.INDEX]==state['raw'][p.L.INDEX]
 assert change(None,{'raw':after},[record])==([],{})
 prior=json.loads(after[p.L.PROGRESS])[p.AXIS]['accepted_scopes'];assert prior['cross26.44.2010']==old
 try:change(None,deepcopy(state),[record,record])
 except ValueError:pass
 else:raise AssertionError('duplicate accepted')
 corrupted=deepcopy(after);data=json.loads(corrupted[p.L.PROGRESS]);data[p.AXIS]['accepted_scopes']['cross26.00.2010']['evidence']={'ARTIFICIAL':'drift'};corrupted[p.L.PROGRESS]=p.L.wire(data)
 try:change(None,{'raw':corrupted},[record])
 except ValueError:pass
 else:raise AssertionError('prior event evidence drift accepted')
 result=dict(status='ARTIFICIAL_SCHEMA_AND_MEMORY_IDEMPOTENCY_TESTS_PASSED',invalid_schema_cases_rejected=rejected,new_scope_once=True,duplicate_replay_noop=True,duplicate_input_rejected=True,prior_evidence_drift_rejected=True,old44_unchanged=True,fiscal_index_byte_unchanged=True,real_financial_formula_runs=0,official_write=False,fixture_not_business_acceptance=True)
 (c.HERE/'TEST_RESULT.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
