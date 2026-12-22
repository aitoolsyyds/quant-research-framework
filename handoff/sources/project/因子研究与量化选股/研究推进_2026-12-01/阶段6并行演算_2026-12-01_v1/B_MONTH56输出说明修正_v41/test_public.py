"""Original emit/normalize/serializer, artificial values only. No calculate or data body."""
from pathlib import Path
from copy import deepcopy
from collections import Counter
import gzip
import hashlib
import importlib.util
import json
import os
import resource
import sys
from output_metadata import Boundary, load_mapping, digest, FEATURE_CHANGED, FEATURE_ADDED

H=Path(__file__).resolve().parent;N=H.parent
mapping=json.loads((H/'metadata_mapping.json').read_bytes());boundary=Boundary(mapping)
plan=json.loads((N/'B_D46真实供给工厂_v39/active_factory_plan.json').read_bytes())
forbidden={pin['path']for family in plan['families'].values()for pin in family['inputs']}
attempts=[]
def audit(event,args):
    if event=='open'and isinstance(args[0],(str,bytes,os.PathLike)):
        p=str(Path(os.fsdecode(args[0])).resolve())
        if p in forbidden or p.endswith('effective_outputs.json') or p.endswith('.jsonl.gz'):
            attempts.append(p);raise AssertionError('NO_REAL_VALUES_OR_OLD_ANSWERS_IN_B41')
sys.addaudithook(audit)
def module(name,path):
    s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
engine_module=module('_B41_ACTUAL_C45_EMIT',N/'C_REAL月窗与市场56共享接入_v45/bridge.py')
paths=sys.path[:];aliases={k:sys.modules.pop(k,None)for k in ['support','family_adapters','history_facade','beta_facade']}
try:
    sys.path.insert(0,str(N/'D_REAL统一计算入口_v46'))
    dispatcher=module('_B41_ACTUAL_NORMALIZE',N/'D_REAL统一计算入口_v46/dispatcher.py')
finally:
    sys.path[:]=paths
    for k,v in aliases.items():
        if v is None:sys.modules.pop(k,None)
        else:sys.modules[k]=v
serializer=module('_B41_ACTUAL_D47_SERIALIZER',N/'D_统一REAL分批运行_v47/runner.py')
catalog=json.loads((N/'D_REAL统一计算入口_v46/catalog.json').read_bytes())
adopted=boundary.catalog_copy(catalog)
checks=[]
def ck(ok,name):
    assert ok,name;checks.append(name)
def rejects(fn,name):
    try:fn()
    except (ValueError,KeyError):checks.append(name)
    else:raise AssertionError(name)
engine=object.__new__(engine_module.Engine);engine.test_only=True
wrapped=object.__new__(engine_module.Engine);wrapped.test_only=True
boundary.install_engine(wrapped)
ck(type(wrapped)is engine_module.Engine,'runtime_class_and_calculate_unchanged')
ck(boundary.install_engine(wrapped)is wrapped,'instance_overlay_idempotent')
old_rows=[];new_rows=[];native_checks=0
for sid,spec in mapping['sources'].items():
    for i,pid in enumerate(spec['allowed_native_ids']):
        value=[-0.0,1.125,None,None][i%4]
        state='FINITE'if value is not None else'HELD'if i==3 else'SOURCE_NULL'
        deps=[dict(assumed_available_at='2021-01-04T21:00:00+00:00',locator='ARTIFICIAL_ONLY',state='VALID')]
        args=(sid,'SHARADAR:'+str(pid),value,state,'ARTIFICIAL_METADATA_TEST',deps,dict(fixture='ARTIFICIAL'))
        native=engine.emit(*args,units=spec['native_unit']);fixed=wrapped.emit(*args,units=spec['native_unit'])
        stable=set(native)-{'unit','project_version'}
        ck(all(native[k]==fixed[k]for k in stable),'native_nonmetadata_unchanged_'+sid+str(pid))
        ck(fixed['unit_basis']==spec['output_unit']and fixed['native_component_project_version']==spec['native_project_version'],'native_exact_unit_project_'+sid+str(pid))
        native_checks+=1
        base_rec=catalog['records'][sid];rec=adopted['records'][sid]
        common=dict(source_id=sid,source_version=spec['source_version'],parameters=deepcopy(spec['parameters']),
                    components=spec['components'],security_ids=['SHARADAR:'+str(pid)],score_period='202012',signal_available_at='2021-01-04T21:00:00+00:00')
        scope=dict(origin='ARTIFICIAL_SYNTHETIC');header=dict(input_manifest_hash='ARTIFICIAL',prepared_context_hash='ARTIFICIAL',reference_manifest='ARTIFICIAL')
        oldq=dict(common,project_version=base_rec['effective_project_version'])
        newq=dict(common,project_version=rec['effective_project_version'])
        old=dispatcher.normalize(oldq,base_rec,native,scope,header,'raw')
        corrected=boundary.feature(old)
        future=boundary.normalize_component_output(dispatcher.normalize,newq,rec,fixed,scope,header,'raw')
        ck(corrected['raw_value']==old['raw_value']and corrected['state']==old['state']and future['state']==old['state'],'actual_normalize_value_status_'+sid+str(pid))
        ck(future['unit_basis']==corrected['unit_basis']==spec['output_unit']and future['project_version']==spec['approved_project_version'],'future_unified_correct_binding_'+sid+str(pid))
        old_rows.append(old);new_rows.append(corrected)
ck(native_checks==179,'complete179_artificial_scope')
ck(sum(catalog['records'][s]!=adopted['records'][s]for s in catalog['records'])==56,'catalog_only56_metadata_records_changed')
ck(all(catalog['records'][s]==adopted['records'][s]for s in catalog['records']if s not in mapping['sources']),'other471_catalog_records_unchanged')
ck(boundary.catalog_copy(adopted)==adopted,'catalog_overlay_idempotent')
for field,bad in [('source_version','WRONG'),('project_version','UNPROVEN_ALIAS'),('parameters',{'wrong':1}),('unit_basis','USD_GUESSED')]:
    row=deepcopy(old_rows[0]);row[field]=bad;rejects(lambda row=row:boundary.feature(row),'reject_'+field)
high=next(r for r in new_rows if r['source_id']=='OSAP:2026.10:High52')
ck(high['project_version']=='HIGH52_REGISTERED_ADJUSTED_P_SUBEXPRESSION_FIXEDCASE_v1'and high['native_component_project_version']=='OSAP_HIGH52_ALREADY_SPLIT_ADJUSTED_P','High52_formal_and_native_not_conflated')
plain=b''.join(serializer.dumps(r)for r in old_rows);raw=gzip.compress(plain,mtime=0);partsha=hashlib.sha256(raw).hexdigest()
out,receipt=boundary.overlay_buffer(raw,partsha);decoded=[json.loads(line)for line in gzip.decompress(out).splitlines()]
counts=Counter(k for r in receipt['rows_proof']for k in r['changed'])
ck(counts=={'unit_basis':179,'project_version':3},'exact179_unit_3High52_project_changes')
ck(receipt['original_part_sha256']==partsha and len(receipt['rows_proof'])==179,'original_partSHA_and179_row_valuehash')
for original,corrected in zip([json.loads(line)for line in plain.splitlines()],decoded):
    ck({k:v for k,v in original.items()if k not in FEATURE_CHANGED|FEATURE_ADDED}=={k:v for k,v in corrected.items()if k not in FEATURE_CHANGED|FEATURE_ADDED},'all_serialized_nonmetadata_exact')
    ck(original['raw_value']==corrected['raw_value'],'D47_floathex_NULL_zero_no_decode')
rejects(lambda:boundary.overlay_buffer(raw,'0'*64),'wrong_partSHA')
partial=gzip.compress(serializer.dumps(old_rows[0]),mtime=0)
rejects(lambda:boundary.overlay_buffer(partial,hashlib.sha256(partial).hexdigest()),'incomplete_keyset')
ck(not attempts,'zero_REAL_body_oldanswer_attempts')
sink=module('_B41_SINK',N/'B_阶段6统一调用_v18/output_handling.py').OutputRoot(H,16*1024**2)
sink.write_json('public_result_release.json',dict(status='PASS_ARTIFICIAL_EMIT_NORMALIZE_AND_BUFFER_METADATA_ONLY',PID=os.getpid(),actual_exit=0,check_count=len(checks),checks=checks,artificial_rows=179,changed_counts=counts,body_attempts=attempts,REAL_body_reads=0,factor_calculate_calls=0,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,fixture='Artificial-0/1.125/NULL/HELD through actual Engine.emit, D46.normalize and D47 typed serializer; no Engine.calculate or REAL part used'))
print('PASS_B41_METADATA',len(checks),'179_ARTIFICIAL_ROWS','PID',os.getpid())
