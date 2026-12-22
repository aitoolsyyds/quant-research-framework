"""Additional source-predicate and consumer NULL checks; frozen V11 unchanged."""
import hashlib,importlib.util,json,sys
from fractions import Fraction as F
from pathlib import Path
from dataclasses import asdict
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;BASE=P.parent;V=BASE/'D_JKP效率周转算子_v11';BOARD=BASE.parents[1];RUN=BASE.parent
sys.path.insert(0,str(V))
from operators import calculate
from flow_context import PurposeContext,InputIssue,merge
interface=RUN/'阶段6计算正确性验收/C_计算接口复用审查_v1/interface_sketch.py';spec=importlib.util.spec_from_file_location('signed_feature_row',interface);module=importlib.util.module_from_spec(spec);sys.modules[spec.name]=module;spec.loader.exec_module(module)
def pin(f):
 b=Path(f).read_bytes();return {'path':str(f),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
checks=[]
# Literal exact source6370 predicate, independent of production operator implementation.
for label,a,b,c in [('negative',5,3,10),('zero',5,3,8),('positive',5,3,7)]:
 value=F(a)+F(b)-F(c);want=value if value>=0 else None
 row={k:{'value':F(v),'state':'VALID','refs':()}for k,v in {'inventory':a,'receivables':b,'payables':c,'cor':365,'revenue':365}.items()};ctx=PurposeContext({24000:row,23988:row},24000,'ARY')
 try:got=calculate('cash_conversion',ctx,25);reason=None
 except InputIssue as e:got=None;reason=e.code
 assert got==want
 if label=='negative':assert reason=='SOURCE_CASH_CONVERSION_NEGATIVE_FILTER_NULL'
 checks.append({'case':'source6370_'+label,'literal_unfiltered':str(value),'expected':str(want)if want is not None else None,'actual':str(got)if got is not None else None,'reason':reason,'pass':True})
# Actual accepted annual/quarter merge is the financial consumer, no scores/labels.
for label,av,qv,ad,qd,want,dim in [
 ('annualNULL_quarterpositive',None,F(2),'2019-12-31','2020-06-30',F(2),'ARQ'),
 ('bothNULL',None,None,'2019-12-31','2020-06-30',None,'ARQ'),
 ('annualzero_quarterNULL',F(0),None,'2019-12-31','2020-06-30',F(0),'ARY'),
 ('annualpositive_quarterNULL',F(3),None,'2019-12-31','2020-06-30',F(3),'ARY'),
 ('equaldate_annualzero',F(0),F(2),'2019-12-31','2019-12-31',F(0),'ARY')]:
 annual={'value':av,'reportperiod':ad,'dimension':'ARY'};quarter={'value':qv,'reportperiod':qd,'dimension':'ARQ'};got,reason=merge(annual,quarter);assert got['value']==want and got['dimension']==dim;checks.append({'case':'actualmerge_'+label,'actual_value':str(got['value'])if got['value']is not None else None,'reason':reason,'pass':True})
rows=json.loads((V/'raw_values_units_v11_1.json').read_text());ccc=[r for r in rows if r['source_id']=='JKP-EXT251:cash_conversion'];assert len(ccc)==3
for r in ccc:
 assert r['raw_value']is None and r['value_status']=='SOURCE_DEFINED_NULL'
 f=module.FeatureRow(**dict(r,reason_codes=tuple(r['reason_codes'])));payload=json.loads(json.dumps(asdict(f)));assert payload['raw_value']is None and payload['value_status']=='SOURCE_DEFINED_NULL';assert payload['reason_codes']==r['reason_codes'];assert payload['security_id']==r['security_id'];checks.append({'case':'actual_FeatureRow_roundtrip_'+r['security_id'],'None_preserved':True,'zero_substitution':False,'key_preserved':True,'pass':True})
# Inspect original source bytes and exact predicate rather than agreement of two calculators.
contract=json.loads((V/'batch_contract.json').read_text());source=Path(contract['public_source']['path']);lines=source.read_text().splitlines();assert '>= 0' in lines[6369]and '.otherwise(fl_none())'in lines[6371]
write('source_predicate_evidence.json',{'source':pin(source),'lines':[{'line':i,'text':lines[i-1]}for i in range(6357,6375)],'independent_rule':'keepexactinv_days+rec_days-ap_days iff>=0; negative->NULL,zero retained','full_originalPolars_execution':False})
write('checks.json',{'status':'PASS_SOURCE_PREDICATE_AND_FINANCIAL_NULL_CONSUMERS','checks':checks,'source_fact_reads':0,'source_quality_reads':0,'limits':['Existing financial merge and FeatureRow/JSON roundtrip actually tested. CommonCdispatcher inspected: finite artificialRSIonly, no bound financialconsumer; no claim of downstreamportfolio/scoringintegration.','CCC actual3allNULL; no realpositivefinite branch certified.','No NaN/Inf sourcePolars claim fromPython comparison; onlyexactfinite andNone cases.']})
write('input_manifest.json',{'V11_manifest':pin(V/'delivery_manifest.json'),'V11_units_output':pin(V/'raw_values_units_v11_1.json'),'V11_operator':pin(V/'operators.py'),'V11_flow_context':pin(V/'flow_context.py'),'actual_merge':pin(BASE/'D_JKP共享余额算子_v5/context_v5_1.py'),'FeatureRow':pin(interface),'public_source':pin(source),'controller_V10_acceptance':pin(BOARD/'中控/新中控接手_2026-12-01/JKP流量比率13项真实计算与合同更正中控验收_v1.json')})
print(json.dumps({'status':'PASS','checks':len(checks),'no_real_source_read':True}))
