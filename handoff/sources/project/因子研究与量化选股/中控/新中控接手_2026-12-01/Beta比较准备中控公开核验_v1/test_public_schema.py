from pathlib import Path
from decimal import Decimal,localcontext
import sys,json,copy,importlib.util,hashlib,resource,os
import pyarrow as pa
from typed_details import expected_schema,verify_typed_details
P=Path(__file__).resolve().parent;ref=json.loads((P/'pure_comparator_reference.json').read_text());raw=Path(ref['path']).read_bytes();assert hashlib.sha256(raw).hexdigest()==ref['sha256'];sp=importlib.util.spec_from_file_location('accepted_pure_comparator',ref['path']);C=importlib.util.module_from_spec(sp);sp.loader.exec_module(C)
checks=[];sid='OSAP:2026.10:BetaTailRisk';v='ARTIFICIAL_ONLY';month='2020-12';clock='2021-01-04T21:00:00+00:00'
details=[dict(permaticker=i,value=x,status='FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT'if x is not None else'NATIVE_LT72_VALID_PAIRS',source_id=sid,definition_version=v,month=month,decision_at=clock,window_observed_rows=1,pairs=1,window_details=[dict(month=month,x_state='VALID',y_state='VALID',locator=dict(bucket=0,file_ordinal=i))],latest_required_assumed_at=clock,actual_available_at=None,actual_published_at=None)for i,x in [(1,0.),(2,None)]]
rows=[{k:(d['value']if k=='raw_value'else d[k])for k in expected_schema().names}for d in details];table=pa.Table.from_pylist(rows,schema=expected_schema());assert verify_typed_details(table,details,sid,v,month,clock)==dict(rows=2,finite=1,NULL=1);checks.append('REAL_ZERO_AND_NULL_DISTINCT')
def deny(n,fn):
 try:fn()
 except ValueError as e:checks.append(dict(case=n,error=str(e)))
 else:raise AssertionError(n)
verify=lambda tab,det:verify_typed_details(tab,det,sid,v,month,clock)
deny('FLOAT32',lambda:verify(table.set_column(1,'raw_value',table['raw_value'].cast(pa.float32())),details))
deny('FUTURE_LABEL_COLUMN',lambda:verify(table.append_column('forward_label',pa.array([1.,2.])),details))
deny('DUPLICATE_NATIVE',lambda:verify(pa.Table.from_pylist([rows[0],rows[0]],schema=expected_schema()),details))
z=copy.deepcopy(details);z[0]['latest_required_assumed_at']='2021-01-04T21:00:01+00:00';deny('CLOCK_DRIFT',lambda:verify(table,z))
z=copy.deepcopy(details);z[0]['value']=1.;deny('VALUE_DRIFT',lambda:verify(table,z))
z=copy.deepcopy(rows);z[0]['raw_value']=float('nan');deny('NAN',lambda:verify(pa.Table.from_pylist(z,schema=expected_schema()),details))
assert C.compare_target_pool(details,copy.deepcopy(details))=={};checks.append('FULL_DETAILS_COMPARISON_VALID')
z=copy.deepcopy(details);z[0]['window_details'][0]['locator']['file_ordinal']+=1;assert C.compare_target_pool(details,z);checks.append('WINDOW_LOCATOR_DRIFT_DETECTED')
z=copy.deepcopy(details);z[1]['status']='SOURCE_NULL';assert C.compare_target_pool(details,z);checks.append('NULL_REASON_NOT_IGNORED')
deny('MISSING_TARGET',lambda:C.compare_target_pool(details,details[:1]))
t=dict(status='FINITE_DECIMAL_MATHEMATICAL_TAIL',population_rows=22,population_classes=22,valid_rows=22,held_rows=0,reason_counts={'VALID:VALID_PRICEINDEX_RETURN':22},reference_assumed_at=clock,latest_valid_assumed_at=clock,actual_available_at=None,actual_published_at=None,locator_partitions=[dict(key='ARTIFICIAL',bucket=0,month=month,row_group=0,rows=22)],value='0.125',cutoff=-.25,n=3)
assert C.compare_tail(t,copy.deepcopy(t))==[];checks.append('TAIL_EXACT_METADATA_VALID')
z=copy.deepcopy(t);z['locator_partitions']*=2;assert C.compare_tail(t,z);checks.append('LOCATOR_MULTISET_MULTIPLICITY_RETAINED')
with localcontext()as ctx:
 ctx.prec=180;z=copy.deepcopy(t);z['value']=str(Decimal(t['value'])+Decimal('1e-60'));assert C.compare_tail(t,z);checks.append('FROZEN_STRICT_TOLERANCE_REJECTS')
z=copy.deepcopy(t);z['valid_rows']=21;assert C.compare_tail(t,z);checks.append('FULL_DENOMINATOR_DRIFT_DETECTED')
result=dict(status='PASS_15_PUBLIC_SCHEMA_AND_COMPARISON_CASES',PID=os.getpid(),checks=checks,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,producer_result_body_reads=0,own_real_answer_body_reads=0,only_artificial_inmemory_table=True)
(P/'public_schema_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result),flush=True)
