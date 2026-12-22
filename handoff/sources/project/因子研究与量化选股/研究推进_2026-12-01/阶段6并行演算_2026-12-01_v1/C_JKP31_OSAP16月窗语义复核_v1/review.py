"""Read-only code/contract/result-metadata review. No A code execution or data decode."""
from pathlib import Path
import ast,collections,datetime,hashlib,json
H=Path(__file__).resolve().parent;PAR=H.parent;A=PAR/'A_市场66与月窗组件_v8'
J=A/'JKP31_monthly_price_index_components_v1';O=A/'OSAP16_monthly_operator_components_v1'
def read(p):return json.loads(p.read_text())
def bind(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
jc,oc=read(J/'contract.json'),read(O/'contract.json')
src=Path(jc['source']['path']);helper=Path(oc['source_scope'][0]['source']['path']).parent.parent/'utils/stata_replication.py'
paths=[src,helper]+[Path(s['source']['path']) for s in oc['source_scope']]
for folder in [J,O]:
 paths += [p for p in sorted(folder.iterdir()) if p.is_file() and p.suffix in ['.json','.py','.md','.log']]
paths=list(dict.fromkeys(paths));before=[bind(p) for p in paths]
assert bind(src)==jc['source']
for r in oc['source_scope']:assert bind(Path(r['source']['path']))==r['source']
# Validate existing manifest byte pins without reading quoted Parquet/cache bodies.
package_checks=[]
for folder in [J,O]:
 m=read(folder/'delivery_manifest.json')
 # Preserve unknown manifest layouts in report; find explicit local path hashes recursively.
 count=0
 def walk(x):
  global count
  if isinstance(x,dict):
   if 'path'in x and 'sha256'in x:
    p=Path(x['path'])
    if not p.is_absolute():p=folder/p
    if p.parent==folder and p.is_file():assert hashlib.sha256(p.read_bytes()).hexdigest()==x['sha256'];count+=1
   for v in x.values():walk(v)
  elif isinstance(x,list):
   for v in x:walk(v)
 walk(m);package_checks.append(dict(package=str(folder),local_hash_records_verified=count))
# Independent explicit source lag lists; formulas reviewed from actual source text.
expected={'Mom12m':list(range(1,12)),'Mom6m':list(range(1,6)),'IntMom':list(range(7,13)),'LRreversal':list(range(13,37)),'MRreversal':list(range(13,19)), 'Mom12mOffSeason':list(range(1,11)), 'MomOffSeason':[i for i in range(12,60)if(i+1)%12], 'MomOffSeason06YrPlus':[i for i in range(60,120)if(i+1)%12], 'MomOffSeason11YrPlus':[i for i in range(120,180)if(i+1)%12], 'MomOffSeason16YrPlus':[i for i in range(180,240)if(i+1)%12], 'MomSeason':[23,35,47,59], 'MomSeason06YrPlus':list(range(71,120,12)), 'MomSeason11YrPlus':list(range(131,180,12)), 'MomSeason16YrPlus':list(range(191,240,12)), 'STreversal':[0],'MomSeasonShort':[11]}
fn=next(n for n in ast.parse(src.read_text()).body if isinstance(n,ast.FunctionDef) and n.name=='market_chars_monthly')
pairs=next(ast.literal_eval(n.value) for n in ast.walk(fn) if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name)and t.id=='mom_rev_lags' for t in n.targets))
rows=[];summary=[]
def month_lag(lag):n=2020*12+11-lag;return f'{n//12:04d}-{n%12+1:02d}'
for folder,c in [(J,jc),(O,oc)]:
 results=read(folder/'raw_results.json');assert len({(r['source_id'],r['native_security_id'])for r in results})==len(results)
 counts=collections.Counter(r['status']for r in results)
 finiteIDs={r['source_id']for r in results if r['status']=='VALID'}
 summary.append(dict(package=str(folder),definitions=len(c['source_scope']),outputs=len(results),finite_endpoints=counts['VALID'],distinct_definitions_with_finite_case=len(finiteIDs),NULL_only_definitions=[s['source_id']for s in c['source_scope']if s['source_id']not in finiteIDs],counts=dict(counts),numeric_review='B independent task; C did not recalculate market values'))
 for sp in c['source_scope']:
  rr=[r for r in results if r['source_id']==sp['source_id']]
  out=dict(source_id=sp['source_id'],source_version=sp['source_version'],project_version=c['version'],semantic_verdict='PASS_NAMED_PROJECT_COMPONENT_SCOPE_ONLY',original_author_input_equivalence='NOT_CLAIMED_NOT_ACCEPTED',rights_wealth='NOT_CERTIFIED',current_t='2020-12',score_at=c['score_at'],input_basis='vendor fixedsnapshot cash-distribution-adjusted closeadj monthly endpoint price-index',current_cases=[dict(native_security_id=r['native_security_id'],status=r['status'],finite=r['raw']is not None,comparison_pass=r['comparison_pass'])for r in rr],finite_cases=sum(r['raw']is not None for r in rr),numeric_acceptance='NOT_DECIDED_BY_THIS_SEMANTIC_REVIEW',minimal_action='Preserve explicit project version/quality scope; no original-author or full-wealth promotion')
  if folder==J:
   p=sp['parameters'];out['source_evidence']=[str(src)+':6901',str(src)+':6941',str(src)+':7084'];out['implementation_evidence']=[str(J/'monthly.py')+':5',str(J/'run.py')+':31']
   if p['kind']=='RET_RI_RATIO':
    i,j=p['i'],p['j'];assert[i,j]in pairs and p['minimum_count']==j+1
    lags=list(range(i,j));out.update(kind='RI_RATIO_PROJECT_PRICE_INDEX_COMPONENT',return_lags=lags,return_months=[month_lag(k)for k in lags],price_endpoint_months=[month_lag(j),month_lag(i)],minimum_calendar_slots=j+1,includes_current_month_return=i==0,excludes_recent_return_lags=list(range(i)),source_terminal_ret_check_lag=i,null_policy='Project requires all interval endpoint-derived returns valid; source RI coalescesNULL before ret_miss mask. Conservative project difference retained, unknown not sourceNULL.')
   else:
    s,e,part=p['s'],p['e'],p['part'];all_lags=list(range((s-1)*12,e*12));ann=list(range(s*12-1,e*12,12));assert p['all_lags']==all_lags and p['annual_lags']==ann and p['minimum_count']==e*12
    req=ann if part=='an'else all_lags;used=ann if part=='an'else[k for k in all_lags if k not in ann]
    out.update(kind='SEASONAL_FIXED_DENOMINATOR',return_lags=used,dependency_lags=req,return_months=[month_lag(k)for k in used],minimum_calendar_slots=e*12,fixed_denominator=len(used),null_policy='Annual requires all annual terms. Nonannual all-minusannual source arithmetic requires all terms including cancelling annual terms nonNULL; no skipmean. count includes full project monthly grid, not finite observation count.',includes_current_month_return=0 in req)
  else:
   name=sp['name'];assert sp['lags']==expected[name];lags=sp['lags'];out.update(kind=sp['kind'],return_lags=lags,return_months=[month_lag(k)for k in lags],includes_current_month_return=0 in lags,source_evidence=[str(sp['source']['path'])],implementation_evidence=[str(O/'operators.py')+':4',str(O/'run.py')+':33'],null_policy='Proved existing sourceNULL ->0 BEFORE calendar expansion/lag; absent project-boundary months stayNULL; unknown observed return holds, not zero. Compound requires every lag; mean skips structuralNULL only. MR all original missing ->NULL.',fixed_denominator=None if sp['kind']=='MEAN_SKIP_STRUCTURAL_MISSING'else'not applicable',source_null_proofs_registered=False)
  if out['finite_cases']==0:out['minimal_action']='Current real metadata only exercises NULL/held branches; finite validation remains needed if root requests such coverage, not a blocker of independent definitions.'
  rows.append(out)
assert len(rows)==47 and len({r['source_id']for r in rows})==47
save('per_ID_semantics.json',dict(status='COMPLETE_READ_ONLY_PROJECT_SCOPE_REVIEW',records=rows))
save('case_scope_summary.json',dict(packages=summary,total_definitions=47,total_configurations=sum(s['outputs']for s in summary),total_finite_endpoints=sum(s['finite_endpoints']for s in summary),distinct_finite_definitions=sum(s['distinct_definitions_with_finite_case']for s in summary),no_formal_coverage_change=True))
issues=[dict(id='MONTHLY-SCOPE-001',status='OPEN_USAGE_LIMIT_NOT_NUMERIC_BUG',scope='all47',evidence=[str(J/'contract.json'),str(O/'contract.json')],finding='Current project closeadj price-index components explicitly differ from author raw return/RI and complete equity wealth. Valid as named project components, no need perfect original equivalence for this scope.',minimal_action='Downstream bind (source_id,project_version,input_basis); retain author original and wealth statuses held, do not route by sourceID alone.'),dict(id='MONTHLY-SCOPE-002',status='OPEN_ACCEPTANCE_ACCOUNTING',scope='47 definitions/141 endpoint configurations',evidence=[str(J/'run_result.json'),str(O/'run_result.json')],finding='Only36 distinct definitions have at least1 finite case;11 have onlyNULL/held real cases. 40finite endpoints are not47finite definitions.',minimal_action='Separate finite-case acceptance, missing-branch validation, artificial checks and source-equivalence; B/root decide numerical acceptance.'),dict(id='MONTHLY-DIAG-003',status='METADATA_IMPROVEMENT_RECOMMENDED',scope='JKP66 insufficient configurations',evidence=[str(J/'monthly.py')+':7',str(J/'run.py')+':54'],finding='Insufficient-count early return has no return_months; run derives dependency_months=[] and max_dependency_clock=NULL. It describes no actual evaluated numeric component, but does not enumerate missing expected dependencies.',minimal_action='Append expected dependency lags/months and observed-vs-missing separately for held records; leave original run/values/statuses unchanged. Do not interpret empty recorded evaluated dependencies as formula requiring none.'),dict(id='MONTHLY-NULL-004',status='ALREADY_CORRECT_IN_CURRENT_NAMED_SCOPE',scope='OSAP16 and JKP31',evidence=[str(O/'operators.py')+':16',str(src)+':7087',str(J/'monthly.py')+':15'],finding='OSAP distinguishes proved sourceNULL from inserted/unknown; JKP fixed seasonal sums propagateNULL. Project conservative RI interval gate is declared. No unknown0 or skipmean substitution found.',minimal_action='Preserve these policies; do not add blanket fill0 or share OSAP skipmean with JKP seasonal.'),dict(id='MONTHLY-CLOCK-005',status='PASS_FIXED_CASE_SCOPE_ONLY',scope='all47 fixed202012 endpoint',evidence=[str(J/'consumer.py')+':10',str(J/'run.py')+':40',str(O/'run.py')+':16'],finding='Frozen endpoint20201231,score20210104T21Z; source endpoint assumed clocks checked upstream and pinned monthly lineage reused. actual published/available remainNULL.',minimal_action='Maintain fixed case/projectclock; generalized new dates need their own calendar/clock contract, not automatic multi-frequency expansion. No public-market/RF gate required for the31 raw monthly expressions.')]
save('findings.json',issues)
after=[bind(p)for p in paths];assert before==after
save('input_bindings.json',dict(files=before,after_equal=True,package_manifest_checks=package_checks,quote_cache_and_paid_source_bodies_read=0,source_return_recalculation=0))
save('review_result.json',dict(status='PASS_NAMED_PROJECT_SEMANTIC_SCOPE_WITH_LOCAL_METADATA_RECOMMENDATION',exact_IDs=47,finite_definitions=36,NULL_only_definitions=11,total_finite_endpoints=40,independent_numeric_recalculation=0,source_body_scans=0,cache_decodes=0,effects=0,new_models=0,old_files_unchanged=True,completed_at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat()))
print(json.dumps(dict(status='COMPLETE_READONLY_SEMANTIC_REVIEW',IDs=47,finite_definitions=36,NULL_only=11,finite_endpoints=40,bindings=len(before)),ensure_ascii=False))
