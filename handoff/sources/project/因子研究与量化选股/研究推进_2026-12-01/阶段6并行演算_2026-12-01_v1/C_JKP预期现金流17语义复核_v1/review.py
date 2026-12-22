"""Read D frozen definitions/public source and small result metadata only; no D imports."""
from pathlib import Path
import ast,collections,datetime,hashlib,json
H=Path(__file__).resolve().parent;D=H.parent/'D_JKP预期现金流算子_v14';B=H.parents[2]
def read(p):return json.loads(p.read_text())
def bind(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
c=read(D/'batch_contract.json');ready=read(D/'READY.json');public=Path(c['public_source']['path']);old=D.parent/'D_JKP共享余额算子_v5'
paths=[D/n for n in ['batch_contract.json','operators.py','flow_context.py','run_formulas.py','test_manual.py','READY.json','delivery_manifest.json','delivery_readback.json','raw_values.json','run_receipt.json']]+[public,old/'operators_v5_1.py',old/'context_v5_1.py',Path(c['reuse_boundary']['stage5_quarter_contract']['path']),Path(c['quality_acceptance']['path']),Path(c['prior28_acceptance']['path'])]
before=[bind(p)for p in paths]
assert bind(public)==c['public_source']
assert bind(D/'operators.py')==c['operator']
assert bind(D/'flow_context.py')==c['context_reuse']
assert bind(old/'operators_v5_1.py')==c['accepted_operator_reuse']
for k in ['manifest','contract','readback']:assert bind(Path(ready[k]['path']))==ready[k]
# Validate frozen code/metadata file pins; no cache/data-body opening.
m=read(D/'delivery_manifest.json');verified=0
for pin in m['files']:
 p=Path(pin['path'])
 if not p.is_absolute():p=D/p
 if p in paths:assert hashlib.sha256(p.read_bytes()).hexdigest()==pin['sha256'];verified+=1
source_tree=ast.parse(public.read_text());functions={n.name:n for n in source_tree.body if isinstance(n,ast.FunctionDef)}
for name in ['chg_to_exp','chg_to_assets','chg_var1_to_var2','cumulate_4q','quarterize','safe_div']:assert name in functions
# Formula descriptions independently transcribed from current pinned public source.
formula={
'dsale_dinv':('CE(revenue)-CE(inventory)',[0,12,24],24,'CE(x)=2*x0/(x12+x24)-1; strict old sum>0; two annual endpoints, not24-month rolling mean'),
'dsale_drec':('CE(revenue)-CE(receivables)',[0,12,24],24,'Strict expected denominator independently per variable'),
'dgp_dsale':('CE(GP)-CE(revenue)',[0,12,24],24,'GP annual nativeGP then true-sourceNULL fallback revenue-cor; ARQ4Q revenue-cor'),
'dsale_dsga':('CE(revenue)-CE(sgna)',[0,12,24],24,'Source sign is sale minus SG&A, not reverse'),
'sale_nwc':('revenue0/(assetsc0-liabilitiesc0)',[0],0,'NWC denominator>0; no nativeworkingcapital shortcut'),
'profit_cl':('ebitda0/liabilitiesc0',[0],0,'Mode1 nonzero denominator; directnative EBITDA only'),
'rd5_at':('(rnd0+.8*rnd12+.6*rnd24+.4*rnd36+.2*rnd48)/assets0',[0,12,24,36,48],48,'Strict sum, no missingR&D0 and no divide-by3 weight normalization; current assets>0'),
'ocf_at':('ncfo0/assets0',[0],0,'Mode3 assets>0; native CFO direct branch'),
'ocf_cl':('ncfo0/liabilitiesc0',[0],0,'Mode1 CL!=0, not absCL or unconditional positiveCL'),
'ocf_sale':('ncfo0/revenue0',[0],0,'Mode1 sale!=0; source sale preparer nonnegative, negative native sale held'),
'ocf_at_chg1':('ncfo0/assets0-ncfo12/assets12',[0,12],12,'Both ratio assets>0; ratio change, not CF delta/currentassets'),
'cfoa_ch5':('ncfo0/assets0-ncfo60/assets60',[0,60],60,'60 calendar months, both ratio denominators>0'),
'ocf_gr1a':('(ncfo0-ncfo12)/assets0',[0,12],12,'Current assets>0; scaled change, not percentage growth'),
'ocf_gr3a':('(ncfo0-ncfo36)/assets0',[0,36],36,'Current assets>0;36 calendar months, not3 report observations'),
'fincf_at':('ncff0/assets0',[0],0,'Mode1 nonzero assets; negative raw native assets remain HELD helper fallback, not promoted'),
'fincf_gr1a':('(ncff0-ncff12)/assets0',[0,12],12,'Current assets>0, financing sign preserved'),
'fincf_gr3a':('(ncff0-ncff36)/assets0',[0,36],36,'Current assets>0, no abs or growthdenominator')}
assert {s['name']for s in c['sources']}==set(formula)
results=read(D/'raw_values.json');assert len(results)==51
records=[]
for s in c['sources']:
 f,lags,h,note=formula[s['name']];rr=[r for r in results if r['source_id']==s['source_id']]
 if s['name'].startswith(('dsale','dgp')):evidence=[5023,6773,6796]
 elif s['name']=='rd5_at':evidence=[6773]
 elif s['name']=='cfoa_ch5':evidence=[5628,6335]
 elif s['name']=='ocf_at_chg1':evidence=[6808,6820]
 elif '_gr'in s['name']:evidence=[4981]
 else:evidence=[6232,6262,6655,6673,6808]
 needed=set(s['numeric_fields'])-{'workingcapital'}
 flows=sorted(needed&{'revenue','cor','gp','ebitda','rnd','sgna','ncfo','ncff'})
 balances=sorted(needed-set(flows))
 records.append(dict(source_id=s['source_id'],project_definition_version=s['project_definition_version'],source_version=s['source_version'],semantic_conclusion='PASS_EXPLICIT_NATIVE_PROJECT_DEFINITION_NO_AUTHOR_EQUIVALENCE',formula=f,report_calendar_lags_months=lags,count_requirement='count>'+str(h)if h else'no extra horizon count guard',denominator_and_missing=note,annual_role='ARY annual raw flow; report balances unsummed',quarterly_role='ARQ already single-quarter flows -> strict4consecutive fiscal-quarter sum once; no YTDredifference or ART substitution',flow_fields=flows,balance_fields=balances,unused_metadata_fields=['workingcapital']if'workingcapital'in s['numeric_fields']else[],unit='dimensionless ratio/difference; same native entity USDsnapshot money units, annual or4Q flow vs point balance; no newscale/FX/% conversion',source_evidence=[str(public)+':'+str(i)for i in evidence],implementation_evidence=[str(D/'operators.py')+':11',str(D/'flow_context.py')+':15',str(D/'run_formulas.py')+':73'],time_scope=c['calendar_model'],current_case_statuses=[dict(security_id=r['security_id'],status=r['value_status'],finite=r['raw_value']is not None)for r in rr],finite_cases=sum(r['raw_value']is not None for r in rr),minimum_action='Bind source_id+nativeprojectversion and preserve held fallback branches; no production adoption or numeric acceptance by C'))
assert len(records)==17 and len({r['source_id']for r in records})==17
save('per_ID_semantics.json',dict(status='COMPLETE_DEFINITION_SEMANTIC_REVIEW_ONLY',records=records))
findings=[
 dict(id='CF17-CE-001',status='PASS_CURRENT_CODE',evidence=str(public)+':5023;'+str(D/'operators.py')+':15',finding='Expected level is mean of exactly lag12 andlag24; strict oldsum>0,count>24 andNULL propagation. Not rolling mean of every month12..24.',action='Keep exact source twoendpoint definition; no alternative smoother or missing mean fallback.'),
 dict(id='CF17-RD-002',status='PASS_CURRENT_CODE',evidence=str(public)+':6773;'+str(D/'operators.py')+':23',finding='Weights1/.8/.6/.4/.2 at0/12/24/36/48months, strict missing propagation,count>48,currentassets>0. Other sourcehelpers coalesceR&D0 for op_x/cop_x, but rd5_at does not.',action='Do not apply those unrelated helper zero rules to R&Dcapital; no weight normalization.'),
 dict(id='CF17-ARQ-003',status='PASS_NAMED_STRICT4Q_BRANCH',evidence=str(D/'flow_context.py')+':15',finding='ARQ alreadyquarterly; four adjacent fiscalindices same inferredyearend summed once, balances unsummed. Original source quarterize applies to YTDCompustat, not a command to redifference nativeARQ.',action='Keep unknown sourceQ4YTD fallback unbound. Native currency history remains snapshot limitation; no perfect authorpreparer demand for this named branch.'),
 dict(id='CF17-FALLBACK-004',status='EXPLICIT_LOCAL_SCOPE_LIMIT_NOT_BUG',evidence=str(public)+':4928;'+str(D/'flow_context.py')+':35',finding='Native CFO/NCFF direct leaves; source CFO NI/accrual orNI+depreciation-WC, and financing issuance-dividend+other/ taxfallbacks not reproduced. SourceNULLdirect branch HELD; badquality cannot trigger fallback.',action='Continue named nativevariant, originalequivalencefalse. No blankethold of valid direct leaves, no unproven sourceNULL0.'),
 dict(id='CF17-META-005',status='LOW_PRIORITY_METADATA_PATCH_RECOMMENDATION',evidence=str(D/'run_formulas.py')+':1;'+str(D/'run_formulas.py')+':86',finding='Module docstring still says28balance; output unit text saysincome flows strict4Q generically even when annualARY chosen. Actual branch evidence retains dimension and no arithmeticerror shown.',action='New immutable metadata overlay clarify17expected/cashflow and chosenARYannual vsARQ4Q; preserve oldrun bytes/values. Mark workingcapital unused by sale_nwc.'),
 dict(id='CF17-CLOCK-006',status='PASS_FIXED_SNAPSHOT_MODELED_SCOPE_ONLY',evidence=str(D/'run_formulas.py')+':73-86',finding='Reportmonth+4..18 scope, exact calendar lags, max bothbranch model+consumednative assumed clocks, laterthan decision rejected; nativehistorical endpoints selected asofcurrentdecision, not earliest-published vintage.',action='Keep native fixedsnapshot/asof-currentdecision label; strictPITunknown; do not relabel reportperiod aspublication or infer full FXhistory.'),
 dict(id='CF17-CASE-007',status='OPEN_ROOT_NUMERIC_ACCEPTANCE',evidence=str(D/'READY.json'),finding='17 definitions/51 merged cases,16 definitions have finite currentcase,dsale_dinv has no finite currentcase. Onlymetadata counts reviewed; artificial checks and source-definedNULL branch not finite numericacceptance.',action='B/root independently determine numeric correctness; C semantic review doesnot change formalcoverage.')]
save('findings.json',findings)
after=[bind(p)for p in paths];assert before==after
save('input_bindings.json',dict(files=before,after_equal=True,D_manifest_status=m['status'],D_READY_status=ready['status'],frozen_local_records_hash_verified=verified,first_list_observation='READY/manifest absent on first directory listing; appeared before freeze verification. Review binds only the verified final snapshot.',paid_source_or_cache_bodies_opened=0))
save('review_result.json',dict(status='PASS_EXPLICIT_NATIVE17_SEMANTIC_SCOPE_WITH_MINOR_METADATA_RECOMMENDATIONS',definitions=17,merged_status_counts=dict(collections.Counter(r['value_status']for r in results)),finite_definitions=len({r['source_id']for r in results if r['raw_value']is not None}),source_formula_functions_checked=['chg_to_exp','chg_to_assets','chg_var1_to_var2','cumulate_4q','quarterize','safe_div'],numerical_recomputation=0,D_code_execution=0,paid_source_reads=0,cache_decodes=0,effects=0,new_models=0,formal_coverage_modified=False,completed_at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat()))
print(json.dumps(dict(status='COMPLETE_READONLY_SEMANTIC_REVIEW',definitions=17,finite_definitions=16,bindings=len(before),D_READY_verified=True),ensure_ascii=False))
