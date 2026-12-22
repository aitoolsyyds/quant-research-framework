"""Only artificial raw tokens; A future function is subject, frozen D math is oracle."""
import sys,json,hashlib
from pathlib import Path
from decimal import Decimal
from datetime import datetime,timezone
import pyarrow as pa
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;O=P.parent;STAGE=O.parent.parent
R=STAGE/'持仓零值粒度质量修复_v1/real_release_v1'
sys.path.insert(0,str(O));import oracle
sys.path.insert(0,str(R));from g6_domain_clean import clean
from common_repair import zero_safe_mismatch
checks=[]
def ck(name,ok,detail=None):
    checks.append({'name':name,'pass':bool(ok),'detail':detail})
    if not ok:raise AssertionError(name)
def mismatch(value,quantum_exp):
    if value is None:return False
    sign,digits,exp=value.as_tuple();v=Decimal((sign,digits,exp-quantum_exp))
    return bool(oracle.domain(v,[{'check':'integral'}])[0])
# The predicate receives normalized values. Expected truth comes only from exact mathematical multiples.
for power,values in [(6,['0','-0','0E-18','0E+8','100000','1200000','1230000','-1200000','1',None]),(3,['0','-0E-18','0.000000000000000000','100','1200','1250','-1200','1',None])]:
    vals=[Decimal(x)if x is not None else None for x in values]
    expected=[mismatch(x,power-1)for x in vals]
    actual=zero_safe_mismatch(pa.array(vals,type=pa.decimal256(76,18)),power-1).to_pylist()
    ck('predicate_quantum_'+str(power),actual==expected,{'normalized_tokens':values,'expected':expected,'actual':actual})
tokens=['0','0E-18','-0','1.2','1.23','1.25','1.20e0','-1.23','1.20001',None,'']
positive=negative=zero=0;rows=0
for table in ['holdings','holdings_ticker','holdings_investor']:
    spec=json.loads((STAGE/'全局公共清洗多表扩展_v3/production/tables'/table/'spec.json').read_text())
    source={}
    for f in spec['fields']:
        name=f['name']
        if f['source_unit']in ('USD millions','unit thousands'):values=tokens
        elif f['kind']=='decimal':values=['0']*len(tokens)
        elif name=='date':values=['2020-06-30']*len(tokens)
        elif name=='investorid':values=['000001']*len(tokens)
        elif name=='securitytype':values=['SHR']*len(tokens)
        else:values=['ARTIFICIAL_FIXTURE']*len(tokens)
        source[name]=values
    raw=pa.table({k:pa.array(v,type=pa.string())for k,v in source.items()})
    facts,q,errors,qc,keys=clean(raw,spec,0,0,0,{})
    ff,qq=facts.to_pydict(),q.to_pydict();expected_error=set();any_context=[False]*len(tokens);bad=[False]*len(tokens);domainbad=[False]*len(tokens)
    for index,f in enumerate(spec['fields']):
        name=f['name']
        for i,token in enumerate(source[name]):
            expected=oracle.evaluate(token,f)
            ck(table+'.'+name+'.value.'+str(i),ff[name][i]==expected.value)
            ck(table+'.'+name+'.parse.'+str(i),qq[name][i]==expected.parse_code)
            ck(table+'.'+name+'.domain.'+str(i),qq['domain__'+name][i]==expected.domain_mask)
            bad[i]|=expected.parse_code>=4 and expected.parse_code!=10;domainbad[i]|=bool(expected.domain_mask)
            if expected.parse_code>=4:expected_error.add((i,index,expected.parse_code))
            for code in expected.domain_codes:expected_error.add((i,index,code))
            if f['source_unit']in ('USD millions','unit thousands'):
                flag=mismatch(expected.value,f['scale_power10']-1)
                col='context__'+name+'__SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED'
                ck(table+'.'+name+'.resolution.'+str(i),qq[col][i]==int(flag))
                any_context[i]|=flag
                if flag:expected_error.add((i,index,2007));positive+=1
                elif expected.value is not None and expected.value!=0:negative+=1
                elif expected.value is not None:zero+=1
    actual_error={(r['parquet_physical_ordinal'],r['field_index'],r['code'])for r in errors.to_pylist()}
    ck(table+'.all_sparse_errors_exact',actual_error==expected_error)
    for i in range(len(tokens)):
        expected=1|(0 if table=='holdings_investor'else 4)|(2 if bad[i]else 0)|(512 if domainbad[i]else 0)|(8192 if any_context[i]else 0)
        ck(table+'.rowmask.'+str(i),ff['row_issue_mask'][i]==expected)
    ck(table+'.leadingzero_investor'if 'investorid'in source else table+'.entity',ff['investorid']==['000001']*len(tokens)if 'investorid'in source else ff['entity_kind']==[spec['entity_kind']]*len(tokens))
    rows+=len(tokens)
# The opt-in future function cannot accidentally replace G3/G4 writers.
for table in ['actions','events','daily','funds']:
    try:clean(pa.table({'fixture':['x']}),{'table':table},0,0,0,{})
    except PermissionError:ck('reject_non_G6_'+table,True)
    else:ck('reject_non_G6_'+table,False)
ck('true_nonzero_violations_protected',positive>0)
ck('legal_nonzero_grid_protected',negative>0)
ck('ordinary_and_scientificzero_protected',zero>0)
result={'status':'PASS_ARTIFICIAL_FUTURE_ZERO_SAFE_BOUNDARIES','checks':checks,'check_count':len(checks),'artificial_rows':rows,'true_nonzero_violation_field_cases':positive,'legal_nonzero_grid_field_cases':negative,'zero_field_cases':zero,'real_data_nonzero_violation_claim':0,'source_body_RG_reads':0,'A_convert_used_as_expected':False,'future_function_under_test':str(R/'g6_domain_clean.py'),'future_function_sha256':hashlib.sha256((R/'g6_domain_clean.py').read_bytes()).hexdigest(),'finished_at_utc':datetime.now(timezone.utc).isoformat(),'python':sys.executable,'pyarrow_version':pa.__version__}
(P/'future_fixture_results.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:result[k]for k in ['status','check_count','artificial_rows','true_nonzero_violation_field_cases','legal_nonzero_grid_field_cases','zero_field_cases','source_body_RG_reads']}))
