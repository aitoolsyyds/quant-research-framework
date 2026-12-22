"""Artificial inputs only. No actual source data row/row-group/batch read."""
import copy
import json
import sys
from datetime import date,datetime,timezone
from decimal import Decimal,localcontext
import pyarrow as pa
import pyarrow.parquet as pq
from generate_config import P,COMMON,TABLES,configuration,binding
sys.dont_write_bytecode = True
sys.path.insert(0,str(COMMON))
from kernel import convert,CODES

checks=[]
conversions=[]
def check(name,ok,detail=None):
    checks.append({'name':name,'pass':bool(ok),'detail':detail})
    if not ok:
        raise AssertionError(name)

# Instrument the generator's only parquet access: allow footer/schema but deny body APIs.
original = pq.ParquetFile
footer_opens=[]
class FooterOnly:
    def __init__(self,path):
        self.p = original(path)
        footer_opens.append(str(path))
    @property
    def schema_arrow(self): return self.p.schema_arrow
    @property
    def metadata(self): return self.p.metadata
    @property
    def num_row_groups(self): return self.p.num_row_groups
    def read(self,*a,**k): raise AssertionError('FORBIDDEN_SOURCE_BODY_READ')
    def read_row_group(self,*a,**k): raise AssertionError('FORBIDDEN_SOURCE_RG_READ')
    def read_row_groups(self,*a,**k): raise AssertionError('FORBIDDEN_SOURCE_RGS_READ')
    def iter_batches(self,*a,**k): raise AssertionError('FORBIDDEN_SOURCE_BATCH_READ')
pq.ParquetFile = FooterOnly
try:
    specs,footers = configuration()
finally:
    pq.ParquetFile = original
check('generator_only_three_footer_opens',len(footer_opens)==3,footer_opens)
check('generated_JSON_exactly_matches_generator',json.loads((P/'table_specs.json').read_text())==specs)
check('only64_fields_no_fundamentals',list(specs)==list(TABLES) and sum(len(x['fields'])for x in specs.values())==64)
flat = {(t,f['name']):f for t,s in specs.items()for f in s['fields']}
check('54_decimal_3_date_7_text',sum(f['kind']=='decimal'for f in flat.values())==54 and sum(f['kind']=='date'for f in flat.values())==3 and sum(f['kind']=='text'for f in flat.values())==7)
check('16_counts_explicit_decimal_not_native_ID',sum(f['semantic_count_int64_target']for f in flat.values())==16 and all(f['kind']=='decimal' for f in flat.values()if f['semantic_count_int64_target']))

def converted(name,field,raw,expected,codes):
    out,status,qc = convert(pa.array(raw,pa.string()),field)
    actual = out.to_pylist()
    check(name,actual==expected and status.to_pylist()==codes,{'raw':raw,'expected':[str(x)if isinstance(x,Decimal)else x for x in expected],'actual':[str(x)if isinstance(x,Decimal)else x for x in actual],'codes':[CODES[x]for x in status.to_pylist()]})
    check(name+'_QC_total',sum(qc[c]for c in CODES.values())==len(raw))
    conversions.append({'test':name,'field':field['name'],'kind':field['kind'],'scale_power10':field['scale_power10'],'raw':raw,'normalized':[str(x)if isinstance(x,Decimal)else x.isoformat()if isinstance(x,date)else x for x in actual],'codes':[CODES[x]for x in status.to_pylist()],'qc':qc})

for (t,n),f in flat.items():
    if f['kind']=='decimal':
        raw=['1.25','0','-2',None,'','NA','NaN','1e2']
        with localcontext() as ctx:
            ctx.prec=120
            factor=Decimal(10)**f['scale_power10']
            expected=[Decimal('1.25')*factor,Decimal(0),Decimal(-2)*factor,None,None,None,None,Decimal(100)*factor]
        converted(t+'.'+n,f,raw,expected,[0,0,0,1,2,4,5,0])
    elif f['kind']=='date':
        converted(t+'.'+n,f,['2020-02-29','2021-02-29','2020-2-29','2020-06-30','2020-06-29','NA','',None],[date(2020,2,29),None,None,date(2020,6,30),date(2020,6,29),None,None,None],[0,7,7,0,0,7,2,1])
    elif n=='securitytype':
        converted(t+'.'+n,f,['SHR','PUT','ZZZ','NA','shr','',None],['SHR','PUT','ZZZ','NA','shr',None,None],[0,0,10,10,10,2,1])
    else:
        converted(t+'.'+n,f,['NA','000001','0',' A ','',None],['NA','000001','0',' A ',None,None],[0,0,0,0,2,1])

# Precision and scale boundaries are independently specified, not a second call as oracle.
value = flat['holdings','value']
units = flat['holdings','units']
pct = flat['holdings_ticker','percentoftotal']
converted('money_precision_and_overflow',value,['123456789012345678901234567890123456789012345678901.123456789012345678','1e51','1e52','1e-24','1e-25'],[Decimal('123456789012345678901234567890123456789012345678901123456.789012345678'),Decimal('1e57'),None,Decimal('1e-18'),None],[0,0,11,0,6])
converted('quantity_exact_scale_boundary',units,['1e-21','1e-22','1.2'],[Decimal('1e-18'),None,Decimal('1200')],[0,6,0])
converted('percentage_fraction_boundary',pct,['12.5','100','1e-16','1e-17'],[Decimal('0.125'),Decimal('1'),Decimal('1e-18'),None],[0,0,0,6])
for t,s in specs.items():
    check(t+'_no_production_auth',s['authorized'] is False)
    check(t+'_physical_order',list(f['name']for f in s['fields'])==list(f['name']for f in footers[t]['fields']))
    check(t+'_unknown_actual_assumed_time',all(s[k]is None for k in ['published_at','available_at','assumed_available_at','availability_model_id']))
    check(t+'_unknown_release_not_date45','DO_NOT_SET_DATE_PLUS45' in s['time_contract']['lag45_rule'])
    check(t+'_no_investor_security_identity',s['native_entity_rules']['native_security_id']is None and s['native_entity_rules']['candidate_native_security_id']is None)
    check(t+'_three_purpose_hold_retained',s['purpose_eligibility']['holdings_source_uses_count']==3 and s['purpose_eligibility']['historical_signal'].startswith('WAIT_'))
    check(t+'_source_reference_retained',s['source_locator_contract']['original_csv_line']is None and s['source_locator_contract']['identity'][-1]=='field_name')
    check(t+'_only_known_usd_amounts',all((f['currency_basis']=='USD')==(f['source_unit']=='USD millions')for f in s['fields']))
    check(t+'_scale_exactly_once',all(f['scale_power10']=={'USD millions':6,'unit thousands':3,'percent':-2}.get(f['source_unit'],0)for f in s['fields']))
    check(t+'_business_constraints_honestly_pending',all(f['domain_validation_status']=='DECLARED_NOT_ENFORCED_BY_KERNEL_CONVERT'for f in s['fields']))
check('FND_not_PRF_despite_description_typo',flat['holdings_investor','fndunits']['security_type_family']['code']=='FND' and bool(flat['holdings_investor','fndunits']['semantic_qualifiers']))
# These boundary values demonstrate kernel parsing versus pending semantic eligibility.
count=flat['holdings_ticker','shrholders']
converted('count_storage_not_int64_assertion',count,['0','-1','1.5','9223372036854775808'],[Decimal(0),Decimal(-1),Decimal('1.5'),Decimal('9223372036854775808')],[0,0,0,0])
check('count_semantic_hold_explicit',count['semantic_count_constraint']=='INTEGER_AND_NONNEGATIVE_AND_LE_INT64_MAX_REQUIRED_FOR_COUNT_USE')
check('six_char_ID_not_numeric',flat['holdings','investorid']['kind']=='text' and flat['holdings_investor','investorid']['kind']=='text')
# Existing kernel lacks holdings-specific entity branch: configuration does not claim implementation.
check('entity_integration_not_falsely_claimed',all('NO_HOLDINGS_ENTITY_BRANCH' in s['native_entity_rules']['kernel_clean_batch_support']for s in specs.values()))
result={'version':'D.holdings-config.1','status':'PASS_CONFIGURATION_AND_SYNTHETIC_CONVERT_SCOPE_PENDING_CONTROLLER','created_at_utc':datetime.now(timezone.utc).isoformat(),'checks':checks,'check_count':len(checks),'conversions':conversions,'raw_body_reads':0,'raw_row_groups_read':0,'source_footer_opens':3,'python':sys.executable,'python_version':sys.version,'pyarrow_version':pa.__version__,'kernel_binding':binding(COMMON/'kernel.py'),'not_claimed':['Production holdings entity support','Count int64/domain validation','Quarter-end business validation','Actual publication or amendments','Real full-source numeric coverage','Release of3historical holdings uses']}
(P/'fixture_results.json').write_text(json.dumps(result,ensure_ascii=False,default=str,indent=2)+'\n')
print(json.dumps({k:result[k]for k in ['status','check_count','raw_body_reads','raw_row_groups_read']}))
