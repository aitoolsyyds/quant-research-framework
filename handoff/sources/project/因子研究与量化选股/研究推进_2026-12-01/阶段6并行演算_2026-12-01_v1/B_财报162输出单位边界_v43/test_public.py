"""Artificial exact rationals and lossless serialized rows, no REAL part or finance input."""
from pathlib import Path
from copy import deepcopy
from fractions import Fraction
from collections import Counter
import gzip
import hashlib
import importlib.util
import json
import os
import resource
import sys
from unit_boundary import load_mapping, public, H, N, digest

boundary=load_mapping();mapping=json.loads((H/'unit_mapping.json').read_bytes())
plan=json.loads((N/'B_D46真实供给工厂_v39/active_factory_plan.json').read_bytes())
forbidden={r['path']for f in plan['families'].values()for r in f['inputs']};attempts=[]
def audit(event,args):
    if event=='open'and isinstance(args[0],(str,bytes,os.PathLike)):
        p=str(Path(os.fsdecode(args[0])).resolve())
        if p in forbidden or p.endswith('.jsonl.gz') or '/actual_run_v4/'in p:
            attempts.append(p);raise AssertionError('NO_REAL_PART_OLD_ANSWER_OR_INPUT_IN_B43')
sys.addaudithook(audit)
serializer=public('_B43_D47_SERIALIZER',N/'D_统一REAL分批运行_v47/runner.py')
checks=[]
def ck(ok,name):
    assert ok,name;checks.append(name)
def rejects(fn,name):
    try:fn()
    except (ValueError,KeyError):checks.append(name)
    else:raise AssertionError(name)
rows=[]
for sid,spec in mapping['sources'].items():
    for i,native in enumerate(spec['targets']):
        value=[Fraction(0),Fraction(-17,31),Fraction(10**60+1,10**30+7),None,None][i]
        state='FINITE'if value is not None else'SOURCE_NULL'if i==3 else'HELD'
        row=dict(source_id=sid,source_version=spec['source_version'],project_version=spec['project_version'],
                 parameters=deepcopy(spec['parameters']),security_id=native,component_id=spec['components'][0],
                 period_id='202012',signal_available_at='2021-01-04T21:00:00+00:00',
                 raw_kind='rational_exact',raw_value=value,raw_exact=None if value is None else str(value),
                 state=state,latest_input_available_at=None if i==4 else'2021-01-04T21:00:00+00:00',
                 actual_published_at=None,unit_basis='BOUND_SOURCE_COMPONENT_UNITS',origin='ARTIFICIAL',
                 dependency_locator={'fixture':'ARTIFICIAL_ONLY','ordinal':i})
        out=boundary.correct(row)
        ck(out['unit_basis']==spec['output_unit'],'declared_unit_'+sid+str(i))
        ck({k:v for k,v in out.items()if k!='unit_basis'}=={k:v for k,v in row.items()if k!='unit_basis'},'all_other_fields_'+sid+str(i))
        ck(out['raw_value']is None if value is None else type(out['raw_value'])is Fraction and out['raw_value']==value,'Fraction_NULL_exact_'+sid+str(i))
        ck(boundary.correct(out)==out,'idempotent_'+sid+str(i))
        rows.append(row)
ck(len(rows)==810,'all810_artificial_keys')
units=Counter(boundary.correct(r)['unit_basis']for r in rows)
ck(units=={'DIMENSIONLESS_REPORTED_PERIOD_NATIVE_RATIO':790,'DAYS':20},'exact790_ratio20days')
for field,value in [('source_id','UNKNOWN'),('source_version','BAD'),('project_version','BAD'),('parameters',{'wrong':1}),('raw_kind','float64'),('period_id','202011'),('unit_basis','USD_GUESSED')]:
    r=deepcopy(rows[0]);r[field]=value;rejects(lambda r=r:boundary.correct(r),'reject_'+field)
part_rows=[];part_count=0
for start in range(0,len(rows),256):
    source=rows[start:start+256];plain=b''.join(serializer.dumps(r)for r in source);raw=gzip.compress(plain,mtime=0)
    keys=[(r['source_id'],r['security_id'],r['component_id'],r['period_id'])for r in source]
    out,proof=boundary.overlay_buffer(raw,hashlib.sha256(raw).hexdigest(),keys)
    new=[json.loads(line)for line in gzip.decompress(out).splitlines()];old=[json.loads(line)for line in plain.splitlines()]
    for a,b in zip(old,new):
        ck({k:v for k,v in a.items()if k!='unit_basis'}=={k:v for k,v in b.items()if k!='unit_basis'},'serialized_all_nonunit_exact')
        ck(a['raw_value']==b['raw_value'],'serialized_Fraction_tags_unchanged')
    ck(proof['original_part_sha256']==hashlib.sha256(raw).hexdigest(),'original_part_pin')
    part_rows+=new;part_count+=1
ck(part_count==4 and len(part_rows)==810,'four_artificial_parts_complete810')
rejects(lambda:boundary.overlay_buffer(raw,'0'*64,keys),'wrong_part_sha')
rejects(lambda:boundary.overlay_buffer(raw,hashlib.sha256(raw).hexdigest(),keys[:-1]),'wrong_expected_part_keyset')
# Existing normalizer callback is invoked once; returned Fraction and all state remain untouched.
calls=[]
def normalize(*args):calls.append(args);return deepcopy(rows[1])
out=boundary.normalize_component_output(normalize,{}, {}, {}, {}, {}, 'raw_exact')
ck(len(calls)==1 and out['raw_value']==rows[1]['raw_value'],'thin_normalizer_delegation')
ck(not attempts,'zero_REAL_body_attempts')
sink=public('_B43_SINK',N/'B_阶段6统一调用_v18/output_handling.py').OutputRoot(H,16*1024**2)
sink.write_json('public_result.json',dict(status='PASS_ARTIFICIAL_UNIT_ONLY_NO_REAL_OVERLAY',PID=os.getpid(),actual_exit=0,checks=checks,check_count=len(checks),artificial_rows=810,artificial_parts=4,units=units,body_attempts=attempts,REAL_input_or_result_reads=0,factor_calls=0,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,fixture_origin='ARTIFICIAL Fraction0/negative/large rational/NULL/HELD; D47 serializer only, no finance kernel'))
print('PASS_B43_UNIT_ONLY',len(checks),'810_ARTIFICIAL_ROWS','PID',os.getpid())
