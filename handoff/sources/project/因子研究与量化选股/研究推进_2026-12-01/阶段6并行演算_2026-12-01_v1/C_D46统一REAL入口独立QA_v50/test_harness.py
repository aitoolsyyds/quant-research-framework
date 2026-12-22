from pathlib import Path
from copy import deepcopy
from collections import Counter
import json,os,resource,time,argparse
from harness import SpyFactory,make_request,invoke_stub_and_check_normal,assert_rejected_or_held
from contract_double import ContractDouble
H=Path(__file__).resolve().parent
parser=argparse.ArgumentParser();parser.add_argument('--out-dir',required=True);args=parser.parse_args();OUT=Path(args.out_dir).resolve();OUT.mkdir(parents=True,exist_ok=False)
index=json.loads((H/'owned_public/source_index527.json').read_text())
sets=json.loads((H/'owned_public/source_sets.json').read_text())
specs={row['source_id']:row for row in index['rows']}
checks=[]
def ck(name,condition):
    assert condition,name
    checks.append(name)
ck('exact527_unique',len(specs)==len(index['rows'])==527)
flat=[source for sources in sets['sets'].values()for source in sources]
ck('exact8families_no_overlap',len(flat)==len(set(flat))==527 and set(flat)==set(specs))
ck('skip6_disjoint533',len(sets['skip6'])==6 and not set(sets['skip6'])&set(specs) and 527+6==sets['denominator533'])
ck('all578declared_components',sum(len(s['components'])for s in specs.values())==578 and all(s['components']for s in specs.values()))
requests=[make_request(spec,'PUBLIC:'+source)for source,spec in specs.items()]
scope={'scope_id':'PUBLIC_SYNTHETIC_PROTOCOL_ONLY','clock':'2021-01-04T21:00:00+00:00','unit':'STUB_DECLARED_UNIT','output_ids':['SHARADAR:90001','SHARADAR:90002'],'long_id_exceptions':{'OSAP:2026.10:High52':['SHARADAR:90003']},'input_manifest_hash':'PUBLIC_FIXED_INPUT_HASH','reference_members':['SHARADAR:90001','SHARADAR:90002','SHARADAR:90003']}
entry=ContractDouble(specs,sets['skip6'],trusted_scope=scope)
features,_=invoke_stub_and_check_normal(entry,requests,SpyFactory(specs),scope,specs)
ck('527stub_calculations578components1156keys',len(features)==1156)
# A small multi-family subset also contains two requests sharing PRICE265.
chosen=[]
for batch in sets['sets']:
    chosen.append(make_request(specs[sets['sets'][batch][0]],'REP:'+batch))
chosen.append(make_request(specs['TALIB::FRACTAL'],'REP:INTEGER_PRICE'))
a,_=invoke_stub_and_check_normal(entry,chosen,SpyFactory(specs,16),scope,specs)
scope_b=deepcopy(scope);scope_b['input_manifest_hash']='PUBLIC_FIXED_INPUT_HASH_B'
chosen_b=deepcopy(chosen)
for request in chosen_b:request['context_manifest_id']='PUBLIC_SYNTHETIC_INPUT_B'
b,_=invoke_stub_and_check_normal(ContractDouble(specs,sets['skip6'],trusted_scope=scope_b),chosen_b,SpyFactory(specs,24),scope_b,specs)
ck('different_input_changes_output',any(x['raw_value']!=y['raw_value']for x,y in zip(a,b)))
for state in ['SOURCE_NULL','HELD']:
    rows,_=invoke_stub_and_check_normal(entry,chosen,SpyFactory(specs,state=state),scope,specs)
    ck('retain_keys_and_kind_'+state,len(rows)==len(a) and all(r['raw_value']is None for r in rows))
# Finite numeric0 explicitly differs from a NULL, using a single-component integer contract.
q=make_request(specs['TALIB::CDLHAMMER'],'REP:ZERO')
rows,_=invoke_stub_and_check_normal(entry,[q],SpyFactory(specs,0),scope,specs)
ck('true_integer_zero_preserved',rows[0]['raw_value']==0 and type(rows[0]['raw_value'])is int)
negative=[('unknown_source',{'source_id':'UNKNOWN:SOURCE'}),('skip6',{'source_id':sets['skip6'][0]}),('wrong_version',{'source_version':'wrong'}),('wrong_project',{'effective_project_version':'wrong'}),('wrong_params',{'parameters':{'unapproved':1}}),('wrong_component',{'component_ids':['UNKNOWN']}),('wrong_route',{'registration_route_or_variant':None}),('early_signal',{'signal_available_at':'2020-12-31T21:00:00+00:00'})]
for name,change in negative:
    bad=deepcopy(chosen[0]);bad.update(change);factory=SpyFactory(specs)
    try:entry([bad],context_factory=factory,scope_manifest=scope)
    except ValueError:ck('reject_before_prepare_'+name,not factory.prepare_calls and not factory.calculate_calls)
    else:raise AssertionError(name)
for field,value in [('unit','WRONG'),('scope_id','UNKNOWN')]:
    wrong=deepcopy(scope);wrong[field]=value;factory=SpyFactory(specs)
    try:entry(chosen,context_factory=factory,scope_manifest=wrong)
    except ValueError:ck('reject_metadata_'+field,not factory.prepare_calls)
    else:raise AssertionError(field)
for mutation in ['query_not_calculate','prepare_each_request','output_pool_as_reference','integer_to_float','drop_component','module_alias_leak']:
    try:invoke_stub_and_check_normal(ContractDouble(specs,sets['skip6'],mutation,trusted_scope=scope),chosen,SpyFactory(specs),scope,specs)
    except AssertionError as e:checks.append('harness_detects_'+mutation+':'+str(e))
    else:raise AssertionError('undetected mutation:'+mutation)
for field, value in [('output_ids',['SHARADAR:90003']), ('long_id_exceptions',{'TALIB::SMA':['SHARADAR:90003']}), ('reference_members',['SHARADAR:90001']), ('input_manifest_hash','CHANGED_HASH')]:
    changed=deepcopy(scope);changed[field]=value;factory=SpyFactory(specs)
    try:entry(chosen,context_factory=factory,scope_manifest=changed)
    except ValueError:ck('reject_header_drift_'+field,not factory.prepare_calls)
    else:raise AssertionError('header drift:'+field)
q=deepcopy(chosen[0]);q['security_ids_or_output_pool_id']=['SHARADAR:90003']
try:entry([q],context_factory=SpyFactory(specs),scope_manifest=scope)
except ValueError:checks.append('request_cannot_self_authorize_reference_member_as_output')
else:raise AssertionError('output scope')
class BadWorker(SpyFactory):
    def __init__(self, specs, field):
        super().__init__(specs);self.field=field
    def calculate(self, request, context):
        rows=super().calculate(request,context)
        for row in rows:row[self.field]='WRONG_NATIVE_METADATA'
        self.worker_returns[-1]=(request['request_id'],deepcopy(rows))
        return rows
for field in ['source_id','source_version','effective_project_version','origin']:
    ck('reject_raw_worker_'+field,assert_rejected_or_held(entry,[chosen[0]],BadWorker(specs,field),scope,'NATIVE_WORKER_IDENTITY_MISMATCH')=='REJECTED_EXCEPTION')
    ck('allow_explicit_HELD_bad_worker_'+field,assert_rejected_or_held(ContractDouble(specs,sets['skip6'],'held_native_metadata',trusted_scope=scope),[chosen[0]],BadWorker(specs,field),scope,'NATIVE_WORKER_IDENTITY_MISMATCH')=='EXPLICIT_HELD_OR_REJECTED')
    try:assert_rejected_or_held(ContractDouble(specs,sets['skip6'],'normalize_relabel_native',trusted_scope=scope),[chosen[0]],BadWorker(specs,field),scope,'NATIVE_WORKER_IDENTITY_MISMATCH')
    except AssertionError as error:ck('harness_detects_silent_relabel_'+field,str(error)=='BAD_WORKER_BECAME_FINITE')
    else:raise AssertionError('hidden normalization:'+field)
class UnknownNative(SpyFactory):
    def calculate(self, request, context):
        rows=super().calculate(request,context)
        for row in rows:row['native_state']='FINITE_UNKNOWN_PLUGIN'
        self.worker_returns[-1]=(request['request_id'],deepcopy(rows));return rows
class ArtificialBetaProof(SpyFactory):
    def prepare(self,batch_id,context_manifest_id,scope):
        context=super().prepare(batch_id,context_manifest_id,scope)
        context['reference_proof']['origin']='ARTIFICIAL';self.prepared_returns[-1]=deepcopy(context);return context
class MissingClock(SpyFactory):
    def prepare(self,batch_id,context_manifest_id,scope):
        context=super().prepare(batch_id,context_manifest_id,scope)
        context['clock']=None;self.prepared_returns[-1]=deepcopy(context);return context
extra_cases=[('unknown_native_finite_prefix',UnknownNative,chosen[0],'UNKNOWN_NATIVE_STATE','finite_prefix_state','UNKNOWN_NATIVE_STATE_HIDDEN'),('beta_ARTIFICIAL_proof',ArtificialBetaProof,next(q for q in chosen if specs[q['source_id']]['batch_id']=='BETA1'),'BETA_REFERENCE_PROOF_ORIGIN','skip_beta_proof','ARTIFICIAL_BETA_PROOF_HIDDEN'),('agefam_missing_clock',MissingClock,next(q for q in chosen if specs[q['source_id']]['batch_id']=='AGEFAM2'),'MISSING_REQUIRED_CLOCK','signal_fallback_clock','MISSING_REQUIRED_CLOCK_HIDDEN')]
for name,factory_type,request,reason,mutation,expected_error in extra_cases:
    ck('reject_'+name,assert_rejected_or_held(entry,[request],factory_type(specs),scope,reason)=='REJECTED_EXCEPTION')
    try:assert_rejected_or_held(ContractDouble(specs,sets['skip6'],mutation,trusted_scope=scope),[request],factory_type(specs),scope,reason)
    except AssertionError as error:ck('harness_detects_'+name,str(error)=='BAD_WORKER_BECAME_FINITE')
    else:raise AssertionError('hidden:'+name)
def leaky_refusal(*args,**kwargs):
    import sys
    from types import ModuleType
    sys.modules['context']=ModuleType('LEAK_ON_ERROR')
    raise ValueError('NATIVE_WORKER_IDENTITY_MISMATCH')
try:assert_rejected_or_held(leaky_refusal,[chosen[0]],BadWorker(specs,'origin'),scope,'NATIVE_WORKER_IDENTITY_MISMATCH')
except AssertionError as error:ck('harness_detects_alias_leak_on_error',str(error)=='MODULE_ALIAS_LEAK_ON_REFUSAL')
else:raise AssertionError('error aliasleak')
result={'status':'PASS_HARNESS_SELFTEST_ONLY_NOT_D46','PID':os.getpid(),'actualexit':0,'checks':checks,'source_metadata':527,'components':578,'stub_output_keys':1156,'stub_calculate_calls':527,'shared_prepare_calls':8,'D46_invocations':0,'REAL_or_paid_body_reads':0,'RSS_peak':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'scope':'Public synthetic values. No eight-family mathematical or REAL preparation acceptance.'}
(OUT/'harness_selftest_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print('HARNESS_SELFTEST_PASS',len(checks),os.getpid())
