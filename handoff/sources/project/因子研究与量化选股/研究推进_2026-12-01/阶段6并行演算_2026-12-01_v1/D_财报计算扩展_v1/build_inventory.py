"""Exact effective533 dependency partition. Metadata only, no source data scan."""
import sys,json,hashlib,csv,collections
from pathlib import Path
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent
SPECS=RUN/'阶段6计算正确性验收/A_全533候选分批规格修订_v2';sys.path.insert(0,str(SPECS));from read_specs import effective_specs
ALL=effective_specs();assert len(ALL)==533 and len({r['source_id']for r in ALL})==533
FIN=[r for r in ALL if any(f.startswith('fundamentals.')for f in r['required_fields'])];assert len(FIN)==169
STAGE=RUN/'阶段5顺序数据验收';spec=json.loads((STAGE/'全局公共清洗有界扩展_v2/production/spec.json').read_text());physical={f['name']:f for f in spec['fields']};controls={'date','dimension','fiscalperiod','reportperiod'}
flow={'revenue','cor','depamor','ebit','ebitda','ebt','gp','intexp','ncfcommon','ncfdebt','ncfdiv','ncff','ncfo','opex','opinc','rnd','sgna','taxexp'}
accepted={'OSAP:2026.10:AssetGrowth','JKP153:at_gr1'}
def write(name,x):(P/name).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def digest(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
rows=[];groups=collections.defaultdict(list);fields=collections.defaultdict(list)
for r in FIN:
 sid=r['source_id'];numeric=sorted({f.split('.',1)[1]for f in r['required_fields']if f.startswith('fundamentals.')}-controls)
 missing=[f for f in numeric if f not in physical];freq=str(r['input_frequency']);quarter_or_mix='quarter'in freq.lower();flows=sorted(set(numeric)&flow)
 if missing:disposition='MISSING_DECLARED_CORE_PHYSICAL_FIELD';reason='Declared field absent from112field typed spec:'+','.join(missing)
 elif sid in accepted:disposition='SCOPED_REAL_DIRECT_PROJECT_ACCEPTED_NOT_FULL_SOURCE';reason='3fixednative/202012 real project values accepted; original helper/FX/cohort equivalence remains unaccepted'
 elif sid=='JKP-EXT251:at_gr3':disposition='NEXT_CACHE_ONLY_HORIZON36';reason='All direct assets/control columns already in accepted60row cache; original horizon36/count>36 differs fromat_gr1; preserve missing endpoints'
 elif sid=='OSAP:2026.10:AssetGrowth_q':disposition='SOURCE_CLOCK_AND_NONFINITE_BRANCH_CONTRACT_REQUIRED';reason='Source quarter+3/maxrdqmonth/late>6months exclusion/3monthcarry;12monthlag; rawdivision noexplicit annualzero mask; no rdq alias or guessedruntime'
 elif sid=='JKP153:niq_at_chg1':disposition='CORE_AUTHOR_INPUT_BINDING_GAP';reason='Actualpubliccode requires ni_qtr=ibq then safe_div(ni_qtr,at_x,mode9) and12monthchange; currentrole metadata lists onlyAT. Need NIQ definition mapping; physicalincome fields exist but NI/NIX/ibq equivalence not certified'
 elif flows and quarter_or_mix:disposition='UNIT_PERIOD_AND_GUARD_ADAPTATION_REQUIRED';reason='Fields physically present; exact source annual/quarter/TTM/YTD semantics and per-call guard/missing branches must be bound; optionalhelper alternatives not jointlymandatory'
 else:disposition='DIRECT_NATIVE_OPERATOR_CANDIDATE_AFTER_FIELD_PACKET_AND_SOURCE_REGISTRATION';reason='Declared direct fields present; reuse nativeAR/vintage/model grid, then source-specific arithmetic/guard registration and representative numeric QA; no blanket new ME/helper gate'
 inputs=r['stage6_conditions_preserved'].get('explicit_input_bindings',[])
 shared='FLOW_'if flows else'BALANCE_';shared+= 'ANNUAL_QUARTER_OR_MIXED'if quarter_or_mix else'ANNUAL_MODEL'
 signature=hashlib.sha256(json.dumps(numeric).encode()).hexdigest()
 record={'source_id':sid,'source_version':r['source_version'],'source_batch_metadata':r['batch'],'original_formula':r['exact_formula'],'input_frequency':freq,'window':r['window'],'window_unit':r['window_unit'],'minimum_history_rule':r['minimum_history_source_rule'],'source_missing_zero_branches':r['source_missing_zero_branches'],'source_clock':r['source_clock'],'numeric_financial_fields':numeric,'controls':sorted(controls),'other_required_fields':[f for f in r['required_fields']if not f.startswith('fundamentals.')],'original_author_roles':inputs,'physical_missing_fields':missing,'disposition':disposition,'specific_reason':reason,'shared_input_signature':signature,'shared_calculation_type':shared,'source_local_gates':r['local_gates'],'inherited_holds_preserved':r['inherited_local_holds'],'source_evidence':r['source_evidence'],'operator_reuse_scope':'samebasicoperator/inputpacket only; noalias/sourceequivalence inferred','implementation_not_execution_acceptance':True}
 rows.append(record);groups[shared].append(sid)
 for f in numeric:fields[f].append(sid)
ids=sorted(r['source_id']for r in FIN);write('financial_ids_169.json',{'effective_total':533,'financial_count':169,'selection':'any actual required_fields prefixfundamentals. in effective_specs()','source_ids':ids,'not_financial_count':364,'partition_overlap':0,'partition_uncovered':0,'source_specs_module':str(SPECS/'read_specs.py'),'base_specs_sha256':digest(SPECS.parent/'A_全533候选分批规格_v1/numerical_specs.json'),'overlay_sha256':digest(SPECS/'spec_overlay.json')})
write('financial_coverage_169.json',{'status':'FULL_EXACT_ID_ROUTE_INVENTORY_NOT_ALL_IMPLEMENTED','rows':rows,'disposition_counts':dict(collections.Counter(r['disposition']for r in rows)),'shared_input_packets':{sig:[r['source_id']for r in rows if r['shared_input_signature']==sig]for sig in sorted({r['shared_input_signature']for r in rows})},'calculation_type_groups':dict(groups),'distinct_declared_numeric_fields':len(fields),'physical_declared_fields_missing':sorted({f for r in rows for f in r['physical_missing_fields']}),'core_author_binding_gap_ids':['JKP153:niq_at_chg1'],'no_change_to533_registry_status':True})
write('field_use_matrix.json',{'fields':[{'field':f,'physical_field':physical.get(f),'use_count':len(sids),'source_ids':sids,'source_body_rows_read':0}for f,sids in sorted(fields.items())],'source_spec':str(STAGE/'全局公共清洗有界扩展_v2/production/spec.json')})
with(P/'financial_coverage_169.csv').open('w',newline='')as f:
 w=csv.writer(f);w.writerow(['source_id','disposition','numeric_fields','shared_calculation_type','reason','local_gate_codes'])
 for r in rows:w.writerow([r['source_id'],r['disposition'],'|'.join(r['numeric_financial_fields']),r['shared_calculation_type'],r['specific_reason'],'|'.join(g.get('code','')for g in r['source_local_gates'])])
write('niq_at_chg1_issue.json',{'id':'D6-FIN-NIQ-001','source_id':'JKP153:niq_at_chg1','observed_source_dependency':{'ni_qtr':'ibq alias peractualpublicsource','niq_at':'safe_div(ni_qtr,at_x,niq_at,9)','change':'niq_at minus lag12 niq_at when count>12'},'observed_current_role_binding':'ATonly','classification':'MISSING_CORE_AUTHOR_INPUT_BINDING_EVIDENCE_NOT_PROVEN_ABSENT_DATA','required_action':'A/controller coordinate explicitNIQ/ibq role and NI/NIX/currentquarter vsTTM semantics; do notsilentlyaddkernel fromassets alone','source_evidence':'public_review/claude_native_result.json plus local publiccode linerefs','physical_income_field_candidates_not_equivalence':[f for f in physical if 'netinc'in f],'new_body_read':0,'registry_533_status_modified':False})
print(json.dumps({'financial':len(rows),'disposition_counts':dict(collections.Counter(r['disposition']for r in rows)),'declared_numeric_fields':len(fields),'shared_input_packets':len({r['shared_input_signature']for r in rows}),'physical_declared_missing':sorted({f for r in rows for f in r['physical_missing_fields']})},ensure_ascii=False))
