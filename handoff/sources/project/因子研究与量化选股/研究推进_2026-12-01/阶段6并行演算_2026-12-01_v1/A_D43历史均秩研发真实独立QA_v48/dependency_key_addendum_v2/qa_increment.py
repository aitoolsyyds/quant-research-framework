"""Independent perkey RD state/reason + exactmaxclock addendum; no prior OLS rerun."""
from pathlib import Path
from collections import defaultdict,Counter
from decimal import Decimal as D,localcontext
from datetime import date
import json,gzip,pickle,hashlib,sys,importlib.util,ast,bisect,re,os,resource,time
import pandas as pd
A=Path(__file__).resolve().parent;Q=A.parent;P=Q.parent;sys.path.insert(0,str(Q));from oracle import gamma_history,mi,terciles
D43=P/'D_REAL历史均秩研发恢复_v43';RUN=D43/'runs/real_historical_finance_202012_v43_run1';begin=time.monotonic();ledger=[];pins={e['path']:e for e in json.loads((D43/'delivery_manifest.json').read_text())['files']}
def dump(n,x):(A/n).write_text(json.dumps(x,indent=2,default=str,ensure_ascii=False)+'\n')
plan=dict(prepared_prior=36786255,additional_owned_checkpoint=7357251,prepared_total=44143506,prepared_cap=50331648,current_output_known_prior=38726127,additional_output_public_read_upper=16777216,output_public_cap=67108864,D22_source_new_read=0,no_rerun_prior24OLS=True)
assert plan['prepared_total']<plan['prepared_cap'];assert plan['current_output_known_prior']+plan['additional_output_public_read_upper']<plan['output_public_cap'];dump('read_plan.json',plan)
s=importlib.util.spec_from_file_location('A48_add_safe_loader',D43/'input_loader.py');lm=importlib.util.module_from_spec(s);sys.modules[s.name]=lm;s.loader.exec_module(lm);lm.old.load_index_module();b=(Q/'trusted_input_checkpoint.pkl.gz').read_bytes();assert hashlib.sha256(b).hexdigest()=='b922a6ef7d28dcd68ba70f17dd72cca2e24ecc15087268eb42b430283d5b395c';st=pickle.loads(gzip.decompress(b));ledger.append(dict(path=str(Q/'trusted_input_checkpoint.pkl.gz'),bytes=len(b),kind='OWNED_PREPARED'));idx=st['index'];snap=st['snapshots'];coverage=st['coverage'];targets=st['target'];checks=Counter();mismatches=[]
def read_owned(source):
 source=str(source);p=Q/'owned_outputs'/(hashlib.sha256(source.encode()).hexdigest()+Path(source).suffix);pin=pins[source];raw=p.read_bytes();assert len(raw)==pin['bytes']and hashlib.sha256(raw).hexdigest()==pin['sha256'];ledger.append(dict(path=str(p),bytes=len(raw),kind='OWNED_CURRENT_OUTPUT'));return json.loads(raw)
observed=read_owned(RUN/'features_REAL.json');cohorts={2020*12+i:read_owned(RUN/'cohorts'/f'RD_2020{i+1:02}.json')for i in range(12)};prior=json.loads((Q/'RD_Decimal110_OLS_answers.json').read_text());approved={(x['sid'],x['cohort']):D(x['answer'])for x in prior};assert len(approved)==24
# Reuse our independently written selection functions only, not D43/D38 methods.
days=idx.sessions.session_date.astype(str).tolist();closes=pd.to_datetime(idx.sessions.close_at,utc=True).tolist();notes=defaultdict(list)
for rr in idx.notices.to_dict('records'):
 i=bisect.bisect_right(days,str(rr['filing_date']));rr['_at']=closes[i]if i<len(days)else None;notes['SHARADAR:'+str(rr['permaticker'])].append(rr)
code=ast.parse((Q/'qa_real_v2.py').read_text());defs=[n for n in code.body if isinstance(n,ast.FunctionDef)and n.name in ['ts','selected','val','rd_reference']];exec(compile(ast.Module(body=defs,type_ignores=[]),str(Q/'qa_real_v2.py'),'exec'),globals())
# Expose a precise independent carrier state/reason rather than flattening unknown into genericHELD.
def structure(r):
 if not str(r['fiscalperiod']).endswith('-FY'):return 'HELD_INVALID_FISCAL_LABEL'
 for c in r['cells'].values():
  if c['assumed_available_at']is None:return 'HELD_SOURCE_TIMING_UNRESOLVED'
  status=c['status']
  if status.startswith(('rejected_control','ambiguous_latest','unresolved_source_timing')):return 'HELD_NATIVE_CONTROL_OR_VINTAGE_'+status
  if status not in ['valid_native_fact','missing_source','dependent_nonreliance_scope_review']and not status.startswith(('rejected_field_quality_','rejected_field_domain_')):return 'HELD_INPUT_CONTEXT_'+status
 return 'VALID'
def carrier_full(sid,m):
 rows,error=selected(sid,m)
 if error:return None,'HELD_UNRESOLVED_NATIVE_FINANCIAL_COVERAGE'if error=='HELD_COVERAGE'else'HELD_UNRESOLVED_REPORT_KEY'
 active=[r for r in rows if mi(r['reportperiod'])+6<=m<=mi(r['reportperiod'])+17]
 if not active:return None,'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17'
 r=max(active,key=lambda r:r['reportperiod']);state=structure(r);return r,'VALID_CARRIER'if state=='VALID'else state
# Need rd_reference structural VALID predicate, which now returns precise rejected reasons.
# Valid remains stringVALID; rejected states consistently differ and are independently mapped.
refmap={};selected_cache={};inverse=defaultdict(list)
for sid,rows in idx.data.items():
 for c in rows:inverse[c['source_ref']['parquet_physical_ordinal'],c['field']].append(c)
reference_checks=[]
for m,current in cohorts.items():
 ref=rd_reference(m);refmap[m]=ref
 if ref['bad']:
  why=ref['bad'][0]['reason'];ref['error_reason']='HELD_UNKNOWN_RD_QUANTILE_POOL'if why=='UNKNOWN_CURRENT_INTENSITY'else'HELD_AMBIGUOUS_RD_COHORT'if why=='MULTIPLE_CURRENT'else'HELD_UNKNOWN_RD_COHORT'
 else:ref['error_reason']=None
 for r in current['input_references']:
  key=(r['source_ref']['parquet_physical_ordinal'],r['field']);matches=inverse[key];assert matches
  candidates=[c for c in matches if c['reportperiod']==r['reportperiod']and c['source_ref']==r['source_ref']and c['quality_enum']==r['quality_enum']and c['quality_domain']==r['domain']];assert candidates
  c=candidates[0];sid=c['security_id'];assert sid in snap[m]['pool']['members'];assert r['field']in ['revenue','revenueusd','rnd'];assert ts(r['clock'])==ts(c['assumed_available_at']);assert r['typed_locator']==f"D22:part{r['source_ref']['cache_source_part_index']}:ordinal{r['source_ref']['parquet_physical_ordinal']}:{r['field']}"
  assert ts(r['clock'])is None or ts(r['clock'])<=ts(snap[m]['asof_at']);assert r['currency_basis']==('USD'if r['field']=='revenueusd'else'NATIVE_REPORTING_CURRENCY')
  # Actual selected vintage asofthiscohort, not merely any old rawcandidate withsamekey.
  cachekey=(sid,m)
  if cachekey not in selected_cache:selected_cache[cachekey]=selected(sid,m)[0]
  chosen=[x for row in selected_cache[cachekey]for x in row['cells'].values()if x['source_ref']==r['source_ref']and x['field']==r['field']];assert chosen and chosen[0]['status']==r['status'];checks['cohort_ref_locator_field_vintage_clock']+=1
 reference_checks.append(dict(period=snap[m]['period_id'],references=len(current['input_references']),asof=snap[m]['asof_at'],error=ref['error_reason']))
 selected_cache.clear()
print('REFERENCE_BINDINGS_DONE',checks['cohort_ref_locator_field_vintage_clock'],flush=True)

def gamma_classify(sid,m,report):
 label=snap[m]['period_id']
 if(sid,label)in approved:return 'FINITE',None,[],'REUSED_OWN_PRIOR_INDEPENDENT_OLS'
 rows,error=selected(sid,m)
 if error:return 'HELD','HELD_REQUIRED_GAMMA_NOT_CERTIFIED',[],'UNKNOWN_HISTORY'
 for row in rows:
  if not re.fullmatch(r'\d{4}-FY',str(row['fiscalperiod'])):return 'HELD','HELD_INVALID_FISCAL_YEAR_LABEL',[],'FY_INVALID'
 if len({r['fiscalperiod']for r in rows})!=len(rows):return 'HELD','HELD_DUPLICATE_FISCAL_YEAR_AFTER_VINTAGE_SELECTION',[],'FY_DUPLICATE'
 rows=sorted(rows,key=lambda r:int(r['fiscalperiod'][:4]))
 if any(a['reportperiod']>=b['reportperiod']for a,b in zip(rows,rows[1:])):return 'HELD','HELD_FY_REPORT_ORDER_CONFLICT',[],'FY_ORDER'
 positions=[i for i,r in enumerate(rows)if r['reportperiod']==report]
 if len(positions)!=1:return 'HELD','HELD_ANNUAL_TARGET_AMBIGUOUS',[],'TARGET_AMBIGUOUS'
 rows=rows[:positions[0]+1];rows=rows[-13:];annual=[];bad=False
 for i,a in enumerate(rows):
  fs={f:val(a,f)for f in ['revenue','revenueusd','rnd']}
  if any(s=='HELD'for f,(v,s)in fs.items()if(f=='revenueusd'and i>=max(0,len(rows)-9))or(f!='revenueusd'and i<len(rows)-1)):bad=True
  annual.append(dict(year=int(a['fiscalperiod'][:4]),**{f:v for f,(v,s)in fs.items()}))
 if bad:return 'HELD','HELD_REQUIRED_GAMMA_NOT_CERTIFIED',rows,'RAW_WINDOW_UNKNOWN'
 value,gs=gamma_history(annual)
 if value is not None:return 'FINITE',None,rows,'NEW_NONFINAL_GAMMA_STATUS_ONLY'
 if any(x['status'].startswith('HELD')for x in gs):return 'HELD','HELD_REQUIRED_GAMMA_NOT_CERTIFIED',rows,'SINGULAR_OR_NEAR_SINGULAR'
 return 'SOURCE_NULL','SOURCE_NULL_ALL_GAMMAS',rows,'LT6_OR_LOW_RD_FREQUENCY'

out=[];routes=Counter();future=Counter();m=2020*12+11;globalclock=max(ts(snap[m][k])for k in ['asof_at','model_at']);globalclock=max(globalclock,ts(snap[m]['pool']['known_at']))
for r in observed:
 sid=r['security_id'];car,cs=carrier_full(sid,m)
 if r['source_id'].endswith('MeanRankRevGrowth'):
  assert r['value_status']=='HELD'and r['reason']=='HELD_UNKNOWN_RANK_DISTRIBUTION';state,reason='HELD','HELD_UNKNOWN_RANK_DISTRIBUTION'
 else:
  state='HELD'if cs.startswith('HELD')else'SOURCE_NULL';reason=cs;route='CARRIER_'+cs
  if cs=='VALID_CARRIER':
   base=mi(car['reportperiod'])+6;ref=refmap[base];label=snap[base]['period_id'];items={x['security_id']:x for x in ref['items']};item=items.get(sid)
   if ref['error']:state,reason='HELD',ref['error_reason'];route='COHORT_UNKNOWN'
   elif item is None:reason='ANNUAL_ROW_NOT_USABLE_IN_ORIGINAL_MODEL_COHORT_NO_LATE_RECOHORT';route='NO_LATE_RECOHORT'
   elif item['reportperiod']!=car['reportperiod']:state,reason='HELD','COHORT_REPORT_CARRIER_MISMATCH';route='CARRIER_MISMATCH'
   elif item['ratio']is None:state,reason='SOURCE_NULL','SOURCE_NULL_NONPOSITIVE_OR_MISSING_CURRENT_RD_INTENSITY';route='RDI_SOURCE_NULL_OR_NONPOSITIVE'
   elif ref['bins'][sid]!=3:state,reason='SOURCE_NULL','NOT_TOP_ANNUAL_COHORT_TERCILE';route='NOT_TOP_BIN'
   else:
    state,reason,used,route=gamma_classify(sid,base,car['reportperiod'])
    if state=='FINITE':
     # Required carried-input filing clocks are tested against currentlyknownnotice.
     hist=used or selected(sid,base)[0];usedrows=sorted([x for x in hist if x['reportperiod']<=car['reportperiod']],key=lambda row:(int(row['fiscalperiod'][:4]),row['reportperiod']))[-13:];filings=[c['filing_date']for row in usedrows for c in row['cells'].values()]
     if any(n['_at']is not None and n['_at']<=globalclock and any(d<n['filing_date']for d in filings)for n in notes[sid]):state,reason='HELD','HELD_CURRENT_NONRELIANCE_SCOPE_OF_CARRIED_INPUT';route='CARRY_NOTICE_UNKNOWN'
   assert r.get('annual_cohort')==label
  routes[route]+=1
  if(state,reason)!=(r['value_status'],r['reason']):mismatches.append(dict(security_id=sid,expected=[state,reason],actual=[r['value_status'],r['reason']],route=route))
  out.append(dict(security_id=sid,state=state,reason=reason,route=route))
 # Current asof/model + qualification are required even forNULL/HELD; all historical
 # selected sources are bounded bytheirownasof<=this clock. Hence maxisproven,
 # ratherthan merely checkingreportedclock<=signal.
 expectedclock=globalclock
 if car is not None:
  for c in car['cells'].values():
   assert c['published_at']is None and c['actual_available_at']is None
   if ts(c['assumed_available_at'])is not None:expectedclock=max(expectedclock,ts(c['assumed_available_at']))
 for sn in snap.values():assert max(ts(sn['asof_at']),ts(sn['model_at']),ts(sn['pool']['known_at']))<=globalclock
 if ts(r['latest_input_available_at'])!=expectedclock:mismatches.append(dict(security_id=sid,source=r['source_id'],issue='MAXCLOCK_NOT_EQUAL',expected=str(expectedclock),actual=r['latest_input_available_at']))
 checks['all_output_exact_maxclock']+=1
checks['RD_perkey_state_reason']=len(out);assert len(out)==2590
dump('RD_perkey_status_reason.json',out);dump('cohort_ref_binding_summary.json',reference_checks);dump('read_ledger.json',ledger)
result=dict(status='PASS_INCREMENTAL_EXACT_KEY_AND_CLOCK'if not mismatches else'ISSUES_INCREMENTAL_KEY_OR_CLOCK',PID=os.getpid(),checks=dict(checks),routes=dict(routes),mismatches=mismatches,prior24OLS_reused=24,prior24OLS_reruns=0,current_output_read_bytes=sum(x['bytes']for x in ledger if x['kind']=='OWNED_CURRENT_OUTPUT'),additional_prepared_own_bytes=len(b),prepared_owned_cumulative=44143506,prepared_original_source_once=7357251,prepared_combined_total=51500757,D22_source_new_bytes=0,original_checkpoint_new_opens=0,RSS=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,seconds=time.monotonic()-begin,clock_proof='required currentasof/model/qualification dominatesallownhistoricalcohorts; exactequality all5180, allRDusedrefs field/locator/vintage verified',scope='increment to frozenA48, not effects/allhistory/sourceequivalence')
dump('result.json',result);print(json.dumps(result,default=str),flush=True);assert not mismatches
