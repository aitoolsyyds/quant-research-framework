"""New public artificial cases, no old or new REAL result access."""
import copy,gzip,hashlib,importlib.util,json,os,resource,sys,time
from pathlib import Path
from decimal import Decimal
from fractions import Fraction
from compare_only import *
H=Path(__file__).resolve().parent

def main():
 checks=[]
 def check(name,condition):
    if not condition:raise AssertionError(name)
    checks.append(name)
 def rejects(name,fn):
    try:fn()
    except (ComparisonError,ValueError,TypeError,KeyError):checks.append(name);return
    raise AssertionError(name)
 base=dict(source_id='PUBLIC:DEMO',security_id='SHARADAR:123',component_id='x',period_id='202012',parameters={'n':3},unit_basis='PUBLIC_FIXTURE_UNIT',source_version='PUBLIC_DEMO_V1',project_version='C51_ARTIFICIAL_TEST_ONLY',origin='REAL',state='FINITE',native_state='FINITE',raw_kind='float64',raw_value=1.25,signal_available_at='2021-01-04T21:00:00Z',latest_input_available_at='2020-12-31T21:00:01Z',reason_codes=[])
 # REAL here tests schema only: values are invented and explicitly never written as actual REAL outputs.
 def normalized(**changes):return normalize_new(dict(base,**changes))
 a=normalized();check('identical',compare_rows([a],[copy.deepcopy(a)])['status']=='MATCH')
 check('missing',compare_rows([a],[])['counts']=={'MISSING_KEY':1})
 check('extra',compare_rows([],[a])['counts']=={'EXTRA_KEY':1})
 check('duplicate',compare_rows([a],[a,a])['counts']['DUPLICATE_KEY']==1)
 for name,field,v in [('identity','security_id','SHARADAR:999'),('params','parameters',{'n':4}),('component','component_id','y'),('period','period_id','202011'),('kind','raw_kind','integer')]:
    q=copy.deepcopy(a);q[field]=v;check(name,compare_rows([a],[q])['status']=='DIFFERENCES')
 for field,v in [('project_version','other'),('source_version','other'),('native_state','FINITE_OTHER'),('latest_input_available_at','2020-12-30T21:00:01+00:00'),('reason',['changed'])]:
    q=copy.deepcopy(a);q[field]=v;check('metadata_'+field,compare_rows([a],[q])['counts'].get('METADATA')==1)
 zero=normalized(raw_value=0.0);null=normalized(state='SOURCE_NULL',native_state='SOURCE_NULL',raw_value=None)
 check('zero_not_null',compare_rows([zero],[null])['status']=='DIFFERENCES')
 rejects('finite_null',lambda:normalized(raw_value=None))
 rejects('held_nonnull',lambda:normalized(state='HELD'))
 rejects('integer_bool',lambda:normalized(raw_kind='integer',raw_value=False))
 check('integer_zero',normalized(raw_kind='integer',raw_value=0)['raw']==0)
 check('integer_null_kind',normalized(raw_kind='integer',raw_value=None,state='HELD')['raw_kind']=='integer')
 rejects('rational_float',lambda:normalized(raw_kind='rational_exact',raw_value=0.5))
 rejects('decimal_float',lambda:normalized(raw_kind='decimal80_text',raw_value=0.5))
 for kind,v in [('rational_exact',Fraction(2,7)),('decimal80_text',Decimal('0.12345678901234567890123456789'))]:
    q=normalized(raw_kind=kind,raw_value=v,raw_exact=str(v));check(kind,compare_rows([q],[copy.deepcopy(q)])['status']=='MATCH')
 rejects('sidecar_conflict',lambda:normalized(raw_kind='rational_exact',raw_value=Fraction(1,3),raw_exact='1/2'))
 b=normalized(raw_value=1.2500000001)
 check('no_invented_epsilon',compare_rows([a],[b])['counts']=={'TOLERANCE_UNBOUND':1})
 fixturetol={'PUBLIC:DEMO':dict(atol=1e-8,rtol=0,evidence='PUBLIC_ARTIFICIAL_TOLERANCE_NOT_SOURCE_ACCEPTANCE',version='fixture1')}
 check('explicit_fixture_tolerance',compare_rows([a],[b],fixturetol)['status']=='MATCH')
 rejects('bad_tolerance',lambda:compare_rows([a],[b],{'PUBLIC:DEMO':{'atol':1}}))
 tags=[({'$d47':'float64_hex','value':(1.25).hex()},1.25),({'$d47':'Fraction','numerator':2,'denominator':7},Fraction(2,7)),({'$d47':'Decimal','value':'1.234567890123456789'},Decimal('1.234567890123456789'))]
 for tag,v in tags:check('decode_'+tag['$d47'],type(decode_wire(tag))is type(v)and decode_wire(tag)==v)
 check('escaped_tag_dict',decode_wire({'$d47':'dict','items':[['$d47','not_a_tag'],['a',3]]})=={'$d47':'not_a_tag','a':3})
 rejects('unknown_tag',lambda:decode_wire({'$d47':'unknown','value':1}))
 rejects('duplicate_dict_items',lambda:decode_wire({'$d47':'dict','items':[['x',1],['x',2]]}))
 rejects('fraction_bool_denominator',lambda:decode_wire({'$d47':'Fraction','numerator':1,'denominator':True}))
 body=gzip.compress((json.dumps(dict(base,raw_value={'$d47':'float64_hex','value':1.25.hex()}))+'\n').encode())
 check('gzip_jsonl_decode',normalize_new(decode_part(body)[0])==a)
 rejects('decompression_cap',lambda:decode_part(body,10))
 rejects('too_many_part_rows',lambda:decode_part(gzip.compress(b'{}\n'*257)))
 rejects('naive_clock',lambda:normalized(signal_available_at='2021-01-04T21:00:00'))
 rejects('artificial_in_real_wire',lambda:normalized(origin='ARTIFICIAL'))
 rejects('unknown_finite_state',lambda:map_state('PRICE265','FINITE_UNKNOWN_PLUGIN'))
 check('explicit_held_enum',map_state('PRICE265','HELD_TEST',('HELD_TEST',))=='HELD')
 old=dict(base);old['raw']=old.pop('raw_value');old['status']=old.pop('state');old.pop('native_state');old.pop('raw_kind');old['scalar_kind']='float64'
 binding={k:base[k]for k in ('source_id','source_version','project_version','parameters','component_id','period_id','raw_kind')}
 check('old_projection',compare_rows([project_old(old,'PRICE265',binding)],[a])['status']=='MATCH')
 bad=dict(old,source_id='WRONG');rejects('legacy_wrong_identity',lambda:project_old(bad,'PRICE265',binding))
 missing=dict(old);missing.pop('parameters');rejects('missing_params_not_silent',lambda:project_old(missing,'PRICE265',binding))
 bound=dict(binding,metadata_bound_fields=['parameters']);check('explicit_fixed_params_binding',project_old(missing,'PRICE265',bound)['bound_fields']==['parameters'])
 # D47 exact wire roundtrip uses actual runner code only through AST-selected pure typed/dumps.
 import ast
 runner=H/'owned_control/D47_runner_candidate.py'
 tree=ast.parse(runner.read_text());nodes=[n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name in ('typed','dumps')]
 env={'Fraction':Fraction,'Decimal':Decimal,'date':date,'datetime':datetime,'json':json}
 exec(compile(ast.Module(body=nodes,type_ignores=[]),str(runner),'exec'),env)
 check('actual_D47_pure_wire_functions_only',len(nodes)==2)
 for v in [1.25,Fraction(2,7),Decimal('0.123456789012345678901'),{'$d47':'ordinary','x':Fraction(1,3)}]:
    wire=json.loads(env['dumps'](v));got=decode_wire(wire);check('D47_roundtrip_'+type(v).__name__,type(got)is type(v)and got==v)
 spec=importlib.util.spec_from_file_location('c51_output',H.parent/'B_阶段6统一调用_v18/output_handling.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
 if sys.platform!='darwin':rss*=1024
 result={'status':'PASS_PUBLIC_ARTIFICIAL_ONLY','checks':len(checks),'names':checks,'pid':os.getpid(),'rss_peak_bytes':rss,'actual_REAL_results_read':0,'old_result_bodies_read':0,'math_kernel_calls':0,'fixture_origin':'ARTIFICIAL values with REAL wire-schema labels solely for boundary testing; not actual REAL outputs','native_exit_expected':0}
 m.OutputRoot(H,32*1024**2).write_json('test_result_final.json',result)
 print(json.dumps(result),flush=True)
if __name__=='__main__':main()
