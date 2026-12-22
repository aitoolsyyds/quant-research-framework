"""One History2 artificial API call through exact candidate facade and B45 unit boundary."""
from pathlib import Path
from copy import deepcopy
from decimal import Decimal, localcontext
from fractions import Fraction
from collections import Counter
import hashlib
import json
import os
import resource
import sys
from entry import load, H, N

attempts=[];public_opens=[]
def audit(event,args):
    if event=='open'and isinstance(args[0],(str,bytes,os.PathLike)):
        p=Path(os.fsdecode(args[0])).resolve()
        if p.is_relative_to(N)and(p.suffix in {'.parquet','.npz','.csv','.zip','.gz'}or p.name in {'dependency_windows.json','beta_REAL.json','effective_outputs.json'}):
            attempts.append(str(p));raise AssertionError('NO_REAL_BODY_PART_OR_OLD_ANSWER_B46')
        if p.is_relative_to(N)and p.is_file()and not args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT):
            public_opens.append(dict(path=str(p),full_open_upper=p.stat().st_size))
sys.addaudithook(audit)
api=load();checks=[]
def ck(ok,name):
    assert ok,name;checks.append(name)
candidate=api._modules['history_facade']
ck(api._modules['family_adapters'].history_facade is candidate,'actual_family_adapter_candidate_object')
ck(api.history_clock_pin['sha256']=='35c7c87eb5959f77a26fd5f342b0c0599a8ecace02db2aca3cc93ef3ecda2054','exact_adopted_clockcompat_SHA')
beta=api._modules['beta_facade'];beta_function=beta.calculate
beta_pin=next(p for p in api.bindings['public_pins']if p['path'].endswith('/beta_facade.py'))
ck(str(Path(beta.__file__).resolve())==beta_pin['path'],'original_Beta_module_path')
catalog=api.catalog();before_catalog=api.digest(catalog)
ids=catalog['real_scope_bindings']['HISTORY2']['output_ids'][:3]
SID='OSAP:2026.10:MeanRankRevGrowth';RD='OSAP:2026.10:RDAbility'
clock='2021-01-04T21:00:00+00:00'
payload=dict(data_origin='ARTIFICIAL_SYNTHETIC',ids=ids,
             carrier_states={ids[0]:'VALID_CARRIER',ids[1]:'SOURCE_MISSING_ARTIFICIAL',ids[2]:'HELD_ARTIFICIAL_COVERAGE'},
             rank=Fraction(2,7),rd_value='0.'+'1234567890'*8,clock=clock)
builder_calls=[]
def build(p):
    module=api._modules['support'].module('_B46_ACTUAL_D43_MODULE',N/'D_REAL历史均秩研发恢复_v43/real_context.py')
    class Index:
        def select(self,*args):raise AssertionError('NO_SOURCE_SELECTION_OR_MATH_RECOMPUTE')
    coverage={sid:dict(state='CONFIRMED_NATIVE_NONEMPTY_FULL_PROJECTION',evidence='ARTIFICIAL_PREPARED_PROVIDER')for sid in p['ids']}
    proof=dict(origin='REAL',input_kind='D22_1_ACCEPTED_PREPARED_ARY',fields=['revenue','revenueusd','rnd'],coverage_evidence=['ARTIFICIAL_ONLY_NO_REAL_INPUT_ACCEPTANCE_CLAIM'])
    context=module.RealFinancialContext(Index(),{},coverage,proof)
    def carrier(month,sid):
        state=p['carrier_states'][sid]
        row=dict(reportperiod='2020-06-30',fiscalperiod='2020-FY')if state=='VALID_CARRIER'else None
        return (row,state),[dict(clock=p['clock'],known_at=p['clock'],typed_locator='ARTIFICIAL_CARRIER:'+sid)]
    def ranks(month):
        part={sid:dict(rank=p['rank']if i==0 else None,state='FINITE'if i==0 else'SOURCE_NULL'if i==1 else'HELD',reason='ARTIFICIAL')for i,sid in enumerate(p['ids'])}
        return part,None,[dict(clock=p['clock'],known_at=p['clock'])],[p['clock']]
    def rdcohort(month):
        item=dict(reportperiod='2020-06-30',value=p['rd_value'],state='FINITE',reason=None,current_input_cells=[],annual_inputs=[])
        return {p['ids'][0]:item},None,[],[p['clock']]
    context.pool=lambda month:(p['ids'][:],None,[p['clock']])
    context.carrier=carrier;context.ranks=ranks;context.rdcohort=rdcohort
    builder_calls.append('ARTIFICIAL_PREPARED_PROVIDER')
    return dict(module=module,context=context,notices=[],notice_clock=None,_d46_prepared_payload=p)
header=api.header('HISTORY2',ids,origin='ARTIFICIAL_SYNTHETIC',input_hash=api.digest(payload),reference_manifest='ARTIFICIAL_THREE_PREPARED_PROVIDER_STATES')
scope=api.scope({'HISTORY2':header},origin='ARTIFICIAL_SYNTHETIC')
factory=api.in_memory_factory({'HISTORY2':header},{'HISTORY2':build},{'HISTORY2':payload})
requests=[api.request(s,scope)for s in [SID,RD]]
events=Counter();oldprofile=sys.getprofile()
candidate_path=str(Path(candidate.__file__).resolve())
unit_path=str(N/'B_History2输出单位边界_v45/history_units.py')
def profile(frame,event,arg):
    if event=='call':
        if frame.f_code.co_filename==candidate_path and frame.f_code.co_name=='calculate':events['actual_candidate_calculate']+=1
        if frame.f_code.co_filename==unit_path and frame.f_code.co_name=='correct':events['actual_B45_unit_correct']+=1
sys.setprofile(profile)
try:rows,receipt=api.calculate_real(requests,factory,scope)
finally:sys.setprofile(oldprofile)
ck(events=={'actual_candidate_calculate':2,'actual_B45_unit_correct':6},'profile_actual_facade_and_unit_boundary')
ck(factory.prepare_counts=={'HISTORY2':1}and builder_calls==['ARTIFICIAL_PREPARED_PROVIDER'],'one_shared_artificial_prepare')
ck(receipt['component_calls']==2 and not receipt['actual_REAL_execution'],'one_artificial_API_call_two_sources')
ck(len(rows)==6 and len({(r['source_id'],r['security_id'],r['component_id'])for r in rows})==6,'six_exact_keys')
by={(r['source_id'],r['security_id']):r for r in rows}
for source in [SID,RD]:
    for i,native in enumerate(ids):
        row=by[source,native]
        ck(row['state']==['FINITE','SOURCE_NULL','HELD'][i],'three_states_'+source+str(i))
        ck(row['raw_kind']=='decimal80_text'and row['unit_basis']==api.history_units.sources[source]['output_unit'],'declared_kind_unit_'+source+str(i))
        ck(row['latest_input_available_at']==clock and row['actual_published_at']is None,'clocks_unchanged_'+source+str(i))
        if i:
            ck(row['raw_value']is None and row['raw_exact']is None,'NULL_HELD_not_zero_'+source+str(i))
        else:
            with localcontext()as dc:
                dc.prec=80
                expected=Decimal(2)/Decimal(7)if source==SID else Decimal(payload['rd_value'])
            ck(type(row['raw_value'])is Decimal and row['raw_value'].as_tuple()==expected.as_tuple(),'exact_decimal_'+source)
ck(api._modules['beta_facade']is beta and beta.calculate is beta_function,'Beta_original_object_and_function_unchanged')
ck(before_catalog==api.digest(api.catalog()),'B44_catalog_unchanged_by_composition')
class Never:
    def __getattr__(self,name):raise AssertionError('NO_FACTORY_FOR_INTERNAL_REJECT')
wrong=deepcopy(requests[0]);wrong['source_version']='WRONG'
rejected,reject_receipt=api.calculate_real([wrong],Never(),scope)
ck(reject_receipt['component_calls']==0 and all(r['state']=='REJECTED'and r['raw_value']is None for r in rejected),'internal_reject_before_factory')
ck(all(r['unit_basis']=='BOUND_SOURCE_COMPONENT_UNITS'for r in rejected),'internal_reject_not_corrected')
ck(not attempts,'no_REAL_body_parts_oldanswer')
sink=api._modules['support'].module('_B46_SINK',N/'B_阶段6统一调用_v18/output_handling.py').OutputRoot(H,16*1024**2)
sink.write_json('public_result.json',dict(status='PASS_ONE_ARTIFICIAL_HISTORY_ENTRY_CALL_NOT_REAL',PID=os.getpid(),actual_exit=0,checks=checks,check_count=len(checks),profile_events=events,component_rows=6,states=dict(Counter(r['state']for r in rows)),positive_receipt=receipt,reject_receipt=reject_receipt,REAL_body_reads=0,actual_parts_reads=0,old_answer_reads=0,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,public_full_open_conservative_upper=sum(r['full_open_upper']for r in public_opens),public_opens=public_opens,source_reference_selection_calls=0,limitations='Actual D43 module/RealFinancialContext type and actual facade/normalize/unit path; prepared providers are fresh ARTIFICIAL literals, not historical ranks/cohorts or REAL math. Beta binding asserted unchanged, not rerun.'))
print('PASS_B46_COMPOSITE_ENTRY',len(checks),'PID',os.getpid())
