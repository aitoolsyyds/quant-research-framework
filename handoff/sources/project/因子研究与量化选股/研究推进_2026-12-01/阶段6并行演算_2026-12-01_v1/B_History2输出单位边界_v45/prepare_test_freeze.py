"""One public-only process: contract pins -> mapping -> artificial checks -> frozen delivery."""
from pathlib import Path
from copy import deepcopy
from decimal import Decimal
from fractions import Fraction
from collections import Counter
import ast
import gzip
import hashlib
import importlib.util
import json
import os
import resource
import sys
import time

H = Path(__file__).resolve().parent
N = H.parent
start = time.monotonic()
paths = [N/p for p in [
    'C_HistoryBeta三来源独立比较准备_v55/normalization_contract.json',
    'C_HistoryBeta三来源独立比较准备_v55/adapters.py',
    'D_REAL历史均秩研发恢复_v43/real_context.py',
    'D_REAL历史均秩研发两项共享接入_v42/real_context.py',
    'D_历史截面均秩与RD两项共享上下文_v38/component.py',
    'D_REAL历史均秩研发恢复_v43/run_real.py',
    'D_REAL统一计算入口_v46/history_facade.py',
    'D_REAL统一计算入口_v46/catalog.json',
    'B_财报162输出单位边界_v43/unit_boundary.py',
    'D_REAL统一计算入口_v46/support.py',
    'B_MONTH56输出说明修正_v41/output_metadata.py',
    'D_统一REAL分批运行_v47/runner.py']]
if sum(p.stat().st_size for p in paths)>32*1024**2:
    raise ValueError('PUBLIC_PREFLIGHT32MIB')
PUBLIC = {}
pins = []
for path in paths:
    raw = path.read_bytes()
    PUBLIC[str(path)] = raw
    pins.append(dict(path=str(path), bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest()))

def module(name,path):
    raw=PUBLIC[str(path)]
    spec=importlib.util.spec_from_file_location(name,path)
    value=importlib.util.module_from_spec(spec)
    sys.modules[name]=value
    exec(compile(raw,str(path),'exec'),value.__dict__)
    return value

# Any numerical input/result body would be an error; public code/control and own outputs only.
attempts=[]
def audit(event,args):
    if event=='open'and isinstance(args[0],(str,bytes,os.PathLike)):
        path=Path(os.fsdecode(args[0])).resolve()
        if path.is_relative_to(N)and (path.suffix in {'.parquet','.npz','.csv','.zip','.gz'} or path.name in {'dependency_windows.json','effective_outputs.json','beta_REAL.json'}):
            attempts.append(str(path));raise AssertionError('NO_REAL_BODY_OR_OLD_ANSWER_B45')
sys.addaudithook(audit)

contract=json.loads(PUBLIC[str(paths[0])])['HISTORY2']
tree=ast.parse(PUBLIC[str(N/'D_历史截面均秩与RD两项共享上下文_v38/component.py')])
literal=next(ast.literal_eval(n.value)for n in tree.body if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='SPECS'for t in n.targets))
catalog=json.loads(PUBLIC[str(N/'D_REAL统一计算入口_v46/catalog.json')])
targets=catalog['real_scope_bindings']['HISTORY2']['output_ids']
assert len(targets)==len(set(targets))==2590
mapping={}
for sid,unit in contract.items():
    record=catalog['records'][sid]
    assert (unit['project'],unit['contract_unit'])==tuple(literal[sid])
    assert record['effective_project_version']==unit['project'] and record['parameters']=={} and record['components']==['raw_value'] and record['raw_kind_contract']=='decimal80_text'
    mapping[sid]=dict(source_id=sid,source_version=record['source_version'],project_version=record['effective_project_version'],parameters={},components=['raw_value'],raw_kind='decimal80_text',targets=targets,output_unit=unit['contract_unit'])
assert "unit_basis=SPECS[source][1]" in PUBLIC[str(N/'D_REAL历史均秩研发恢复_v43/run_real.py')].decode()
assert "SPECS=m.SPECS" in PUBLIC[str(N/'D_REAL历史均秩研发恢复_v43/real_context.py')].decode()
assert 'SPECS=shared.SPECS' in PUBLIC[str(N/'D_REAL历史均秩研发两项共享接入_v42/real_context.py')].decode()
output_spec=importlib.util.spec_from_file_location('_B45_SINK',N/'B_阶段6统一调用_v18/output_handling.py')
output=importlib.util.module_from_spec(output_spec);output_spec.loader.exec_module(output)
sink=output.OutputRoot(H,16*1024**2)
unit_mapping=dict(version='B45_HISTORY2_DECLARED_OUTPUT_UNIT_V1',sources=mapping,evidence=pins,
                  unit_binding='D43 outrow.SPECS -> D42.SPECS -> D38 literal; original thin wire may omit unit, no claim observed there',expected_full_keys=5180)
sink.write_json('unit_mapping.json',unit_mapping)
spec=importlib.util.spec_from_file_location('_B45_TEST_BOUNDARY',H/'history_units.py')
history=importlib.util.module_from_spec(spec);spec.loader.exec_module(history)
boundary=history.HistoryUnitBoundary(unit_mapping)
serializer=module('_B45_D47_SERIALIZER',N/'D_统一REAL分批运行_v47/runner.py')
checks=[]
def ck(ok,name):
    assert ok,name;checks.append(name)
def rejects(fn,name):
    try:fn()
    except (ValueError,KeyError):checks.append(name)
    else:raise AssertionError(name)
ck(history.HistoryUnitBoundary.overlay_buffer is history.base.UnitBoundary.overlay_buffer,'reuse_B43_overlay_method_exact')
ck(history.HistoryUnitBoundary.normalize_component_output is history.base.UnitBoundary.normalize_component_output,'reuse_B43_normalize_method_exact')
rows=[]
values=[Decimal('-0.00000000'),Decimal('0.'+'1234567890'*8),Decimal('-123456789012345678901234567890.1234000'),None,None]
for sid,entry in mapping.items():
    for i,value in enumerate(values):
        row=dict(source_id=sid,source_version=entry['source_version'],project_version=entry['project_version'],
                 parameters={},security_id=targets[i],component_id='raw_value',period_id='202012',
                 signal_available_at='2021-01-04T21:00:00+00:00',latest_input_available_at=None if i==4 else'2021-01-04T21:00:00+00:00',
                 raw_value=value,raw_exact=None if value is None else str(value),raw_kind='decimal80_text',
                 raw_exact_rational_diagnostic=Fraction(-10**40,7),state='FINITE'if value is not None else'SOURCE_NULL'if i==3 else'HELD',
                 unit_basis='ADOPTED_NATIVE_ARY_COHORT_SOURCE_UNIT',origin='ARTIFICIAL',actual_published_at=None,
                 dependency_locator={'fixture':'ARTIFICIAL_ONLY','ordinal':i})
        original=deepcopy(row);corrected=boundary.correct(row)
        ck(corrected['unit_basis']==entry['output_unit'],'declared_'+sid+str(i))
        ck({k:v for k,v in corrected.items()if k!='unit_basis'}=={k:v for k,v in row.items()if k!='unit_basis'},'all_other_fields_exact')
        ck(corrected['raw_value']is None if value is None else corrected['raw_value'].as_tuple()==value.as_tuple(),'Decimal_tuple_NULL_signedzero_exact')
        ck(type(corrected['raw_exact_rational_diagnostic'])is Fraction and corrected['raw_exact_rational_diagnostic']==row['raw_exact_rational_diagnostic'],'Fraction_diagnostic_no_downcast')
        ck(boundary.correct(corrected)==corrected and row==original,'idempotent_original_immutable')
        rows.append(row)
for field,bad in [('source_id','OSAP:2026.10:BetaTailRisk'),('source_version','WRONG'),('project_version','GENERIC_ALIAS'),('parameters',{'x':1}),('raw_kind','float64'),('unit_basis','BOUND_SOURCE_COMPONENT_UNITS'),('period_id','202011')]:
    row=deepcopy(rows[0]);row[field]=bad;rejects(lambda row=row:boundary.correct(row),'reject_'+field)
raw=gzip.compress(b''.join(serializer.dumps(row)for row in rows),mtime=0)
keys=[(row['source_id'],row['security_id'],row['component_id'],row['period_id'])for row in rows]
fixed,receipt=boundary.overlay_buffer(raw,hashlib.sha256(raw).hexdigest(),keys)
old=[json.loads(line)for line in gzip.decompress(raw).splitlines()];new=[json.loads(line)for line in gzip.decompress(fixed).splitlines()]
for a,b in zip(old,new):
    ck({k:v for k,v in a.items()if k!='unit_basis'}=={k:v for k,v in b.items()if k!='unit_basis'},'typed_buffer_nonunit_exact')
    ck(a['raw_value']==b['raw_value']and a['raw_exact_rational_diagnostic']==b['raw_exact_rational_diagnostic'],'Decimal_Fraction_tags_not_decoded')
ck(len(receipt['rows_proof'])==10 and receipt['original_part_sha256']==hashlib.sha256(raw).hexdigest(),'row_hash_original_partSHA_proof')
rejects(lambda:boundary.overlay_buffer(raw,'0'*64,keys),'wrong_partSHA')
rejects(lambda:boundary.overlay_buffer(raw,hashlib.sha256(raw).hexdigest(),keys[:-1]),'wrong_expected_keys')
calls=[]
def normalize(*args):calls.append(args);return deepcopy(rows[1])
result=boundary.normalize_component_output(normalize,{}, {}, {}, {}, {},'raw_value')
ck(len(calls)==1 and result['raw_value'].as_tuple()==rows[1]['raw_value'].as_tuple(),'future_success_normalize_thin_composition')
ck(not attempts,'no_REAL_body_oldanswer_or_current_part')
sink.write_json('public_result.json',dict(status='PASS_HISTORY2_UNIT_ONLY_ARTIFICIAL_NOT_REAL_OVERLAY',PID=os.getpid(),actual_exit=0,checks=checks,check_count=len(checks),artificial_rows=10,full_scope_metadata_keys=len(boundary.keys),REAL_body_reads=0,old_answer_reads=0,actual_overlay=False,math_calls=0,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,single_process=True,public_bound_bytes=sum(p['bytes']for p in pins),fixture='10 artificial Decimal80/signed0/NULL/HELD rows + Fraction diagnostic; actual B43 overlay reused; normalizer callback is a control double'))
sink.write_json('control_read_ledger.json',dict(status='ONE_MAIN_PROCESS_SHARED_PUBLIC_CACHE',pins=pins,bytes=sum(p['bytes']for p in pins),cap=32*1024**2,earlier_bounded_inspections='One catalog inspection earlier plus small source/code inspections; separate knownapprox2.15MB, not source data; current process cache reused',numeric_body_reads=0))
print('PASS_B45_HISTORY_UNITS',len(checks),'PID',os.getpid(),'PUBLIC',sum(p['bytes']for p in pins))
