"""Review declared candidate grid/earliest selection and independently computed chosen case."""
from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;BASE=H.parent
D=BASE/'D_CCC真实有限分支_v13';DIAG=BASE/'D_tax_CCC有限分支缓存诊断_v1'
def load(p):return json.loads(Path(p).read_text())
def ref(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
c=load(D/'batch_contract.json');dc=load(DIAG/'diagnostic_contract.json');dr=load(DIAG/'diagnostic_results.json')
for key in ['declared_search','diagnostic']:
 pin=c['branch_coverage_selection'][key];assert ref(Path(pin['path']))==pin
months=[f'{y:04d}{m:02d}'for y in range(2014,2021)for m in range(1,13)]
expected={(sid,'SHARADAR:'+str(pid),mo)for sid in dc['source_ids']for pid in dc['fixed_native_ids']for mo in months}
checks=dr['checks'];actual={(x['source_id'],x['security_id'],x['period_id'])for x in checks}
assert len(checks)==504 and actual==expected
finite=[x for x in checks if x['finite_branch_predicate']]
assert len(finite)==dr['finite_predicate_hits']==3
assert [(x['source_id'],x['security_id'],x['period_id'])for x in finite]==[('JKP-EXT251:cash_conversion','SHARADAR:108939',m)for m in ['201504','201505','201506']]
first={}
for x in sorted(finite,key=lambda r:r['period_id']):first.setdefault((x['source_id'],x['security_id']),x)
assert len(dr['earliest_cases'])==len(first)==1
for x in dr['earliest_cases']:assert x['period_id']==first[x['source_id'],x['security_id']]['period_id']
fixed=c['branch_coverage_selection']['fixed_case'];assert fixed==dr['earliest_cases'][0]
answer=load(H/'independent_1_answer.json')[0]
assert answer['exact_rational']=='20157696955/7608'and answer['period']=='201504'and answer['selected_dimension']=='ARQ'
assert answer['effective_assumed_at']=='2015-05-01T20:00:00+00:00'
want={(r['ordinal'],r['field'])for r in fixed['input_refs']}
branches=load(H/'independent_2_branches.json');quarter=next(r for r in branches if r['dimension']=='ARQ')
selecteddeps={(r['ordinal'],r['field'])for r in quarter['dependencies']};assert want==selecteddeps
allbranch={(x[0],x[1])for x in answer['dependency_keys']}
cogs=[r for r in load(H/'four_quarter_checks.json')if r['field']=='cor'];assert cogs and all(r['sum']=='-1'for r in cogs)
code=(DIAG/'diagnose.py').read_text();assert 'returns'not in code and 'future_label'not in code
result={'status':'PASS_PROGRAM_COVERAGE_SELECTION_NOT_EFFECT_SAMPLE','bindings':[ref(DIAG/n)for n in ['diagnostic_contract.json','diagnostic_results.json','diagnose.py']],
 'exact_grid_checks':504,'reported_finite_hits':3,'earliest_case':fixed,'selected_case_independently_recalculated':answer,
 'selected_quarter_dependencies_match':True,'additional_NULL_annual_dependency_keys_preserved':sorted(allbranch-selecteddeps),
 'independent_COGS_strict4Q':cogs,'tax_pi_no_finite_hit':True,
 'candidate_arithmetic_504_independently_replayed':False,
 'scope':'B checked grid/order/argmin and code input scope; independent selectedREAL input/quality/4Q/formula/clock. Three hits are same report across periods. No independent chronological preregistration certification from selfreported status.',
 'sampling_use':'PROGRAM_BRANCH_COVERAGE_ONLY; not random/representative/outofsample/effectsample; negativeCOGS gives extreme positiveCCC, not normalpositiveCOGS operations',
 'local_harness_correction':'First metadata assertion compared selectedquarter refs to bothbranch refs; corrected to comparequarter-only and separately preserve3NULLannual dependencykeys. No source re-read/recalculation.',
 'exit':0}
(H/'program_selection_review.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('PASS504grid+earliest+selectedREAL+COGS-1')
