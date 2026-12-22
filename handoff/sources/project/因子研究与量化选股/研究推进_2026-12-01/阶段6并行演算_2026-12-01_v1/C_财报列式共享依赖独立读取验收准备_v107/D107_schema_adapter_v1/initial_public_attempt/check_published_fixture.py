"""Read only the frozen D107 public schema and the seven public fixture tables."""
import hashlib
import json
import os
import resource
from copy import deepcopy
from decimal import Decimal,localcontext
from fractions import Fraction
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from adapter import Partition
from reader_core import difference,key,wire

H=Path(__file__).resolve().parent
D107=H.parents[1]/'D_财报共享依赖列式存储校准_v107'
READY_SHA='66da9eebf7e265ab4c9c7f5dcd49716652d8d1b9ccaafc4402d7ba03a0a345db'
pa.set_cpu_count(2)
pa.set_io_thread_count(2)
pins={}
def read(name,descriptor=None,sha=None):
    p=D107/name
    b=p.read_bytes()
    h=hashlib.sha256(b).hexdigest()
    if descriptor:
        assert (str(p),len(b),h)==(descriptor['path'],descriptor['bytes'],descriptor['sha256'])
    elif sha:
        assert h==sha
    else:
        raise AssertionError('unbound')
    pins[name]=dict(bytes=len(b),sha256=h)
    return b

ready=json.loads(read('CODE_READY.json',sha=READY_SHA))
assert ready['status']=='D107_PUBLIC_SCHEMA_AND_CODEC_FROZEN'
manifest=json.loads(read('execution_code_manifest.json',ready['manifest']))
spec=read('PACKAGE_SPEC.md',ready['protocol'])
schema=json.loads(read('schema.json',ready['schema']))
fixture=json.loads(read('artificial_v1/result.json',ready['public_input_fixture']))
read('test_public.py',manifest['members']['test_public.py'])
buffers={n:read(f'artificial_v1/bucket=00/{n}.parquet',manifest['members'][f'artificial_v1/bucket=00/{n}.parquet'])
         for n in schema['tables']}
p=Partition(schema,buffers)
got=list(p.rows())

# Rebuild explicit truth from public fixture specifications, not an encoder or decoder call.
with localcontext() as ctx:
    ctx.prec=80
    encoded_fraction=Fraction(Decimal(2).sqrt())
v={'parquet_physical_ordinal':1234567890123,'filing_day':'2018-01-03','parse':0,'domain':8192,
   'data':{'raw_decimal':'123456789012345678901234567890.000000000000000018','empty':[],'null':None}}
x={'path':'A:2','source_ref':{'used_versions':[v,deepcopy(v)],'clock':'2021-01-04T21:00:00+00:00'}}
y={'path':'B:2','source_ref':{'used_versions':[dict(v,domain=0),v]}}
literal={'security_id':'ARTIFICIAL:41','source_id':'FAKE:pilot','period_id':'202012','component_id':'raw_exact',
         'source_version':'abc','project_version':'xy','state':'FINITE','raw_kind':'rational_exact',
         'unit_basis':'DIMENSIONLESS','actual_published_at':None,'raw_value':str(encoded_fraction),
         'raw_exact':str(encoded_fraction),'raw_numerator':str(encoded_fraction.numerator),
         'raw_denominator':str(encoded_fraction.denominator),'used':[x,y,x],
         'details':{'branches':{'ARY':{'used':[]},'ARQ':{'used':[y,x,y]}},
             'extra':[{'same_label':False},{'same_label':0},{'same_label':0.0},
                      {'signed_zero':-0.0},{'negative_int':-2**63},{'unicode':'分支'}]}}
held=deepcopy(literal)
held.update(state='HELD',source_id='FAKE:held',used=None,raw_exact=None)
del held['raw_numerator']
held['details']['branches']['ARQ']['used']=None
missing=deepcopy(held);missing['source_id']='FAKE:missing'
del missing['used'];del missing['details']['branches']['ARY']['used']
reverse=deepcopy(literal);reverse.update(source_id='FAKE:reverse',used=[y,x,x])
literal['details']['extra']+=[{'variants':obj,'order':i} for i,obj in enumerate([None,[],{}])]
expected=[literal,held,missing,reverse]

checks=[]
def check(name,cond):
    assert cond,name
    checks.append(name)

def reject(name,test,reason):
    try:test()
    except ValueError as e:check(name,str(e)==reason)
    else:raise AssertionError(name)

check('complete_reference_wire_matches',len(got)==len(expected)==fixture['keys']==4 and
      all(wire(a)==wire(b) and not list(difference(a,b)) for a,b in zip(got,expected,strict=True)))
check('full_unique_identity',len({key(x) for x in got})==4)
check('version_array_sequence',got[0]['used'][0]['source_ref']['used_versions']==[v,v])
check('selected_and_unselected_dependencies_preserved',got[0]['used']==[x,y,x] and got[0]['details']['branches']['ARQ']['used']==[y,x,y])
check('negative_zero_and_bool_integer_float_preserved',list(difference(got[0]['details']['extra'][3]['signed_zero'],0.0))==[((),'FLOAT_BITS')] and
      [type(z['same_label']) for z in got[0]['details']['extra'][:3]]==[bool,int,float])
check('exact_integer_pair',Fraction(got[0]['raw_exact'])==encoded_fraction and
      Fraction(int(got[0]['raw_numerator']),int(got[0]['raw_denominator']))==encoded_fraction)
check('intentional_adversarial_HELD_raw_value_residual_is_preserved',
      got[1]['raw_value']==str(encoded_fraction) and got[1]['raw_exact'] is None)
fact=p.facts.read(use_threads=False).to_pylist()[0]
reject('unknown_presence_bit',lambda:p.row(dict(fact,present=1<<17)),'PRESENCE_MASK_OUT_OF_RANGE')
reject('unmarked_physical_value',lambda:p.row(dict(fact,present=0)),'UNMARKED_PHYSICAL_VALUE')
reject('dangling_ordered_root',lambda:p.row(dict(fact,used_path=2**32-1)),'INVALID_LEAF_PATHS_REFERENCE')
for where in ([('state','=','HELD')],[('source_id','=','FAKE:pilot')],
              [('security_id','=','ARTIFICIAL:41'),('period_id','=','202012')],
              [('period_id','=','202011')]):
    cols=['security_id','source_id','period_id','component_id','state']
    narrow=pq.read_table(pa.BufferReader(buffers['facts']),columns=cols,filters=where,use_threads=False).to_pylist()
    base=[{k:r[k] for k in cols} for r in expected if all(r[k]==v for k,_,v in where)]
    check('projection_'+repr(where),narrow==base)
with (H/'result.json').open('x') as out:
    json.dump(dict(status='D107_FROZEN_PUBLIC_FORMAT_INDEPENDENT_FIXTURE_PASS',
        checks=checks,keys=4,pid=os.getpid(),rss_peak_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        fixture_read_pins=pins,artificial_only=True,candidate_real_opens=0,old_accepted_body_opens=0),out,ensure_ascii=False,indent=2)
    out.write('\n')
print(f'C107_PUBLISHED_FIXTURE_PASS checks={len(checks)} pid={os.getpid()}',flush=True)
