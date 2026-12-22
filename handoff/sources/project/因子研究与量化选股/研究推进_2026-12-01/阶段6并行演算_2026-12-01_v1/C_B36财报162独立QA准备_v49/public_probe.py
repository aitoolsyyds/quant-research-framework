"""Selected public B36 boundary AST only. No bridge import/public loaders/payload."""
from pathlib import Path
from fractions import Fraction as F
from datetime import datetime,date,timedelta
from types import SimpleNamespace
import ast,json,copy,calendar,bisect,os,resource
H=Path(__file__).resolve().parent;C=H/'owned_public';specs={}
for name in ['D_财报155上下文缺失与合并修复_v31__specs.json','D_有符号角色七项共享上下文_v32__specs.json']:specs.update(json.loads((C/name).read_text())['records'])
source=(C/'B_REAL财报162共享接入_v36__bridge.py').read_text();tree=ast.parse(source);selected=[n for n in tree.body if isinstance(n,(ast.FunctionDef,ast.ClassDef)) and n.name in ['input_quality','request','effective_fields','preflight','SelectedFiscalContext']]
BASE=SimpleNamespace(FiscalContext=object,aware=lambda x:datetime.fromisoformat(x),number=F,month=lambda x:int(x[:4])*12+int(x[5:7])-1,mlabel=lambda n:f'{n//12:04}-{n%12+1:02}')
ns=dict(SPECS=specs,BASE=BASE,PERIOD='202012',SIGNAL='2021-01-04T21:00:00+00:00',TARGETS=[107345,108317,108939,199059,165518],date=date,calendar=calendar,bisect=bisect)
exec(compile(ast.Module(body=selected,type_ignores=[]),'OWNED_B36_BOUNDARY_AST','exec'),ns)
checks=[]
def ck(n,b):assert b,n;checks.append(n)
fields=sorted({f for s in specs.values() for f in (s.get('source_entry')or{}).get('numeric_fields',['assets'])});sid='ARTIFICIAL:C49';meta=dict(origin='ARTIFICIAL',identities={sid:dict(currency='USD',entity_scope='NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE')},field_contracts={f:dict(normalized_unit='currency',consumer_scale_power10=0,currency_basis='NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED') for f in fields},accounting={'ARY':'ANNUAL_FLOW_AND_PERIOD_END_BALANCE','ARQ':'DISCRETE_QUARTER_FLOW_AND_PERIOD_END_BALANCE'})
for source_id in specs:
 s=ns['preflight'](ns['request'](source_id,sid,'ARTIFICIAL'),meta);ck('public_metadata_call:'+source_id,s['source_id']==source_id)
wrong=copy.deepcopy(meta);wrong['field_contracts']['ebitda']['consumer_scale_power10']=6
ck('unused_unit_local',ns['preflight'](ns['request']('JKP153:cash_at',sid,'ARTIFICIAL'),wrong)['source_id']=='JKP153:cash_at')
try:ns['preflight'](ns['request']('JKP153:op_at',sid,'ARTIFICIAL'),wrong)
except ValueError as e:ck('required_unit_rejected',str(e)=='UNBOUND_UNIT_OR_ROLE:ebitda')
else:raise AssertionError('requiredunit')
ck('OSAP_GPlag_schema_union_separate',len(specs['OSAP:2026.10:GPlag']['source_entry']['numeric_fields'])>3 and set(ns['effective_fields'](specs['OSAP:2026.10:GPlag']))=={'assets','cor','revenue'})
raw=[dict(dimension='ARY',reportperiod='2019-12-31',fiscalperiod='2019-FY')];cells=[]
for f in fields:cells.append(dict(dimension='ARY',reportperiod='2019-12-31',field=f,filing_date='2020-02-01',assumed_available_at='2020-02-03T21:00:00+00:00',value='10',status='valid_native_fact',source_quality_state='VALID',parquet_physical_ordinal=7,source_row_group=0,source_row_offset=7,prepared_locator={'part_id':'SYNTHETIC'}))
# Superset supply schema constructor, no calculation; strict dependencies use per-fieldcells.
ctx=ns['SelectedFiscalContext'](sid,raw,cells,fields,[],'ARTIFICIAL');row=ctx.selected['ARY','2019-12-31'];p=ctx.cells(row,'ARY','2019-12-31',['assets','cashneq']);ck('shared_schema_superset_two_field_projection',set(p)=={'assets','cashneq'} and all(x['state']=='VALID' for x in p.values()))
bad=copy.deepcopy(cells)
for a in bad:
 if a['field']=='rnd':a.update(value=None,status='HELD_UNKNOWN',source_quality_state='HELD')
bctx=ns['SelectedFiscalContext'](sid,raw,bad,fields,[],'ARTIFICIAL');prow=bctx.selected['ARY','2019-12-31'];v=bctx.cells(prow,'ARY','2019-12-31',['assets','cashneq']);ck('unused_badfield_projection_identical',v==p);ck('required_badfield_preserved',bctx.cells(prow,'ARY','2019-12-31',['rnd'])['rnd']['state']=='REJECTED_QUALITY')
q=dict(assumed_available_at=None,value=None,status='missing_source',source_quality_state='SOURCE_NULL');ck('unclocked_NULL_not_zero',ns['input_quality'](q)=='HELD_UNKNOWN');q['assumed_available_at']='2020-02-03T21:00:00+00:00';ck('explicit_clocked_SOURCE_NULL',ns['input_quality'](q)=='SOURCE_MISSING')
# Independent literal arithmetic: different from producer operators, no selected real facts.
flow_ebitda=[F(x) for x in [20,22,24,26]];rd=[F(0),F(1),F(2),F(3)];cor=list(map(F,[50,55,60,65]));opex=list(map(F,[7,8,9,10]));interest=list(map(F,[1,2,3,4]));op=sum(flow_ebitda)+sum(rd);expenses=sum(cor)+sum(opex);ope=sum(flow_ebitda)-sum(interest)
literals={'JKP153:cash_at':F(10,100),'JKP153:op_at':op/F(200),'JKP153:op_atl1':op/F(100),'JKP153:opex_at':expenses/F(200),'JKP-EXT251:opex_gr1':expenses/F(240)-1,'JKP-EXT251:opex_gr3':expenses/F(220)-1,'JKP-EXT251:ope_gr1a':(ope-F(60))/F(100),'JKP-EXT251:ope_gr3a':(ope-F(50))/F(80),'OSAP:2026.10:GPlag':F(200-100,100)}
expected=['1/10','49/100','49/50','33/25','1/10','1/5','11/50','2/5','1'];ck('nine_literal_fraction_answers',[str(x) for x in literals.values()]==expected)
ck('strict4Q_not_partial_or_YTD',sum(flow_ebitda)==92 and len(flow_ebitda)==4 and sum(flow_ebitda)!=26)
(H/'literal_cases.json').write_text(json.dumps(dict(origin='NEW_SYNTHETIC_ONLY',answers={k:str(v) for k,v in literals.items()},quarterly_inputs=dict(ebitda=[20,22,24,26],rnd=[0,1,2,3],cor=[50,55,60,65],opex=[7,8,9,10],interest=[1,2,3,4]),note='These literals independently fix arithmetic operands only; not fullcarry/merge/model810 oracle.'),indent=2)+'\n')
(H/'public_probe_result.json').write_text(json.dumps(dict(status='PASS_PUBLIC_SNAPSHOT_BOUNDARY_PREPARATION',PID=os.getpid(),actualexit=0,checks=checks,selected_AST_functions=[n.name for n in selected],executed_full_B36_bridge=False,real_payload_reads=0,producer_numeric_oracle_imports=0,RSS_peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss),indent=2)+'\n');print('PUBLIC_PROBE_PASS',len(checks),os.getpid())
