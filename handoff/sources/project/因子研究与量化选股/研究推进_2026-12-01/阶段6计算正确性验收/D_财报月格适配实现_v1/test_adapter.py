"""Artificial NativeFinancialReader fixtures and actual C dataclasses; no real data route."""
import sys,json,importlib.util,calendar
from pathlib import Path
from dataclasses import replace
from types import SimpleNamespace
from decimal import Decimal
import pandas as pd
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
sp=importlib.util.spec_from_file_location('D_financial_monthgrid_v1',P/'adapter.py');a=importlib.util.module_from_spec(sp);sys.modules[sp.name]=a;sp.loader.exec_module(a)
C=a.C;K=a.K
s5=P.parents[1]/'阶段5顺序数据验收'
sp=importlib.util.spec_from_file_location('D6_month_native_reader',s5/'D_财报持仓/reader_increment_v1/reader.py');n=importlib.util.module_from_spec(sp);sys.modules[sp.name]=n;sp.loader.exec_module(n)
binding=json.loads((P/'interface_binding.json').read_text());checks=[];outputs=[];evidence=[]
def ck(name,ok,detail=None):
    checks.append({'name':name,'pass':bool(ok),'detail':detail})
    if not ok:raise AssertionError(name)
def fact(end,fy,filing,value,dim='ARY',ticker='SYN'):
    return dict(ticker=ticker,dimension=dim,date=filing,reportperiod=end,fiscalperiod=fy,lastupdated=filing,assets=value)
base=[fact('2019-09-30','2019-FY','2020-01-29','100'),fact('2020-09-30','2020-FY','2021-01-29','120')]
quarter=[fact('2019-12-31','2019-Q4','2020-03-02','90','ARQ'),fact('2020-12-31','2020-Q4','2021-02-01','117','ARQ')]
days=pd.bdate_range('2017-01-01','2024-12-31');sessions=pd.DataFrame({'session_date':days.strftime('%Y-%m-%d'),'close_at':(days.tz_localize('UTC')+pd.Timedelta(hours=21)).strftime('%Y-%m-%dT%H:%M:%SZ')})
class Guard:
    def __init__(self,deny=False):self.calls=[];self.deny=deny
    def read_for_use(self,*args,**kwargs):
        self.calls.append((args,kwargs))
        if self.deny:raise PermissionError('ARTIFICIAL_GUARD_DENIED')
        return SimpleNamespace(code='ARTIFICIAL_STAGE5_GUARD_ALLOW_NOT_REAL_ADOPTION')
def adapter(frame,currency='USD'):
    native=n.NativeFinancialReader(source_frame=pd.DataFrame(frame),master=pd.DataFrame([{'ticker':'SYN','security_id':'SHARADAR:1','currency':currency}]),sessions=sessions,notices=pd.DataFrame(columns=['permaticker','filing_date']),overlay={},index=pd.DataFrame(),source_path=P/'ARTIFICIAL_NOT_READ.parquet')
    return a.FinancialAdapter(native)
def req(source=K.OSAP_ID,period='202103',signal='2021-03-01T00:00:00Z',frame=base,catalog=None):
    dims=('ARY',)if source==K.OSAP_ID else('ARY','ARQ')
    if catalog is None:catalog={dim:sorted({x['reportperiod']for x in frame if x['dimension']==dim})for dim in dims}
    clocks={}
    for ends in catalog.values():
        for end in ends:
            mi=a.report_month(end)+(6 if source==K.OSAP_ID else 4);y,m=divmod(mi,12);m+=1
            clocks[a.label(mi)]=f'{y:04d}-{m:02d}-01T00:00:00Z'if source==K.OSAP_ID else f'{y:04d}-{m:02d}-{calendar.monthrange(y,m)[1]:02d}T21:00:00Z'
    params={'mode':'ARTIFICIAL_ONLY','reportperiod_catalog':catalog,'expected_currency':'USD','model_clocks':clocks,'model_clock_id':'ARTIFICIAL_EXPLICIT_AUTHOR_MONTH_CLOCK','author_clock_policy':'MAX_DECLARED_MODEL_AND_NATIVE','native_vintage_policy':'CURRENT_DECISION_ASOF_BOTH_ENDPOINTS','helper_mode':'NATIVE_ASSETS_DIRECT_ONLY_NO_FX','universe':'HISTORICAL_NASDAQ_COMMON_INJECTED_QUALIFICATION'}
    role=C.RoleBinding('AT_NATIVE_PROJECT',a.FIELDS,'ARTIFICIAL_SNAPSHOT',binding['asset_unit_contract']['sha256'],'approved_assumed_clock','D5_FINANCIAL_NEXT_SESSION_CLOSE_1_1')
    return C.CalculationRequest(source,a.SOURCES[source],a.PROJECTS[source],'native_assets_monthgrid',a.VERSION,json.dumps(params,sort_keys=True),'a'*64,binding['registry']['sha256'],binding['registry_version'],binding['stage5_approval']['path'],binding['stage5_approval']['sha256'],(role,),'financial_reports','monthly','YYYYMM',period,signal,C.Window(12,'calendar_months',0,13 if source==K.JKP_ID else 2,'NO_IMPUTATION_EXACT_LAG_MONTH'),('SHARADAR:1',),('asset_growth',),'b'*64,1,(262144,32768))
def run(name,request,frame=base,currency='USD'):
    calc=adapter(frame,currency);request=replace(request,input_manifest_hash=a.artificial_manifest_hash(calc.native,request));guard=Guard();rows=list(calc.calculate(request,reader=guard));ck(name+'_one_C_row',len(rows)==1 and isinstance(rows[0],C.FeatureRow));ck(name+'_guard_called',len(guard.calls)==1)
    row=rows[0];ck(name+'_key_preserved',(row.source_id,row.security_id,row.period_id)==(request.source_id,'SHARADAR:1',request.period_id))
    out=dict(row.__dict__);out['raw_value']=str(row.raw_value)if row.raw_value is not None else None;outputs.append({'name':name,'row':out});evidence.append({'name':name,'evidence':calc.evidence[row.evidence_ref.split(':',1)[1]]})
    return row
r=run('osap_normal',req());ck('osap_20percent',r.raw_value==Decimal('.2'))
ck('explicit_model_native_relation',a.V.aware(r.latest_input_available_at)<a.V.aware(r.signal_available_at))
carry=a.carry_monthly(r,period_id='2021-03-02',score_frequency='daily',signal_available_at='2021-03-02T21:00:00Z')
ck('carry_no_reader_or_new_info',carry.raw_value==r.raw_value and carry.latest_input_available_at==r.latest_input_available_at and 'EXPLICIT_CARRY_NO_NEW_FINANCIAL_INFORMATION'in carry.reason_codes)
week=a.carry_monthly(r,period_id='2021-W09',score_frequency='weekly',signal_available_at='2021-03-05T21:00:00Z');ck('explicit_weekcarry',week.raw_value==r.raw_value)
for name,clock,expected in [('revision_before','2021-03-02T21:00:00Z',Decimal('.2')),('revision_at','2021-03-03T21:00:00Z',Decimal('.32'))]:
    frame=base+[fact('2020-09-30','2020-FY','2021-03-02','132')];row=run(name,req(signal=clock,frame=frame),frame);ck(name+'_value',row.raw_value==expected)
badframe=base+[fact('2020-09-30','2020-FY','2021-03-02','')]
bad=run('latestbad',req(signal='2021-03-03T21:00:00Z',frame=badframe),badframe);ck('latestbad_no_old120fallback',bad.raw_value is None and any('missing_source'in x for x in bad.reason_codes))
conflict=base+[fact('2020-09-30','2020-FY','2021-03-02','132'),fact('2020-09-30','2020-FY','2021-03-02','133')]
cf=run('latestconflict',req(signal='2021-03-03T21:00:00Z',frame=conflict),conflict);ck('conflict_no_fallback',cf.raw_value is None and any('ambiguous_latest_vintage'in x for x in cf.reason_codes))
missing=run('absent_lag',req(frame=base[1:]),base[1:]);ck('missing_month_not_compress',missing.raw_value is None)
transition=[base[0],fact('2020-12-31','2020-FY','2021-03-01','120')]
tr=run('FY_transition_OSAP',req(period='202107',signal='2021-07-01T21:00:00Z',frame=transition),transition);ck('FY_transition_not_force_365days',tr.raw_value==Decimal('.2'))
jtr=run('FY_transition_JKP',req(K.JKP_ID,'202104','2021-04-30T21:00:00Z',transition),transition);ck('JKP_exact_fiscal_month_lag_missing',jtr.raw_value is None)
j=run('JKP_native_late_model_before',req(K.JKP_ID,'202101','2021-01-31T21:00:00Z'));ck('native_late_blocks_original_model',j.raw_value is None)
j=run('JKP_native_late_model_at',req(K.JKP_ID,'202101','2021-02-01T21:00:00Z'));ck('project_explicit_delayed_valid',j.raw_value==Decimal('.2')and j.latest_input_available_at=='2021-02-01T21:00:00+00:00')
combined=base+quarter
j=run('JKP_annquarter',req(K.JKP_ID,'202104','2021-04-30T21:00:00Z',combined),combined);ck('JKP_fresher_quarterly_merge',j.raw_value==Decimal('.3'))
qbad=combined+[fact('2020-12-31','2020-Q4','2021-04-01','','ARQ')]
j=run('JKP_bad_quarter_independent_annual',req(K.JKP_ID,'202104','2021-04-30T21:00:00Z',qbad),qbad);ck('JKP_branch_merge_not_vintagefallback',j.raw_value==Decimal('.2')and any('LATEST_SELECTED_FACT_INVALID'in x for x in j.reason_codes))
for value,expected in [('0',Decimal('-1')),('-20',None)]:
    fr=[base[0],fact('2020-09-30','2020-FY','2021-01-29',value)];v=run('current_'+value,req(frame=fr),fr);ck('native_'+value+'_policy',v.raw_value==expected)
fr=[fact('2019-09-30','2019-FY','2020-01-29','0'),base[1]];z=run('zero_lag',req(frame=fr),fr);ck('zero_denom_not_epsilon',z.raw_value is None and 'zero_lag12'in z.reason_codes)
wrong=run('wrong_currency',req(),currency='EUR');ck('wrong_currency_nojoin',wrong.raw_value is None)
foreign=[{**x,'ticker':'OTHER'}for x in base];w=run('wrong_entity_nojoin',req(frame=foreign),foreign);ck('foreignnative_not_joined',w.raw_value is None)
original=run('original_equivalence_unsupported',replace(req(),project_definition_version='ORIGINAL_EQUIVALENCE_REQUESTED'));ck('no_sourcealias',original.raw_value is None and original.equivalence_claim=='SOURCE_RECIPE_TARGET_NOT_YET_PROVED')
p=json.loads(req().parameter_json);p['helper_mode']='FULL_AT_X_OR_FX';unsupported=run('helper_fx_unsupported',replace(req(),parameter_json=json.dumps(p)));ck('helper_no_guess',unsupported.raw_value is None and unsupported.value_status=='UNSUPPORTED_HELPER_OR_FX_BRANCH')
def reject(name,request=None,call=None):
    try:
        if call is not None:call()
        else:
            calc=adapter(base);request=replace(request,input_manifest_hash=a.artificial_manifest_hash(calc.native,request));list(calc.calculate(request,reader=Guard()))
    except (ValueError,PermissionError):ck(name,True)
    else:ck(name,False)
reject('bad_month_format',replace(req(),period_id='202103.0'))
reject('unit_contract_mismatch',replace(req(),role_bindings=(replace(req().role_bindings[0],unit_contract_hash='x'*64),)))
reject('native_leadingzero_id_reject',replace(req(),security_ids=('SHARADAR:01',)))
reject('naive_clock_reject',replace(req(),signal_available_at='2021-03-01T00:00:00'))
p=json.loads(req().parameter_json);p['model_clocks']={};reject('no_automatic_modelclock',replace(req(),parameter_json=json.dumps(p)))
reject('source_specific_window_policy',replace(req(),window=replace(req().window,minimum_history=13)))
pp=json.loads(req().parameter_json);pp['reportperiod_catalog']['ARY']=pp['reportperiod_catalog']['ARY'][:1]
reject('catalog_cannot_hide_latest_period',replace(req(),parameter_json=json.dumps(pp)))
reject('daily_not_redefined',replace(req(),score_frequency='daily',period_convention='ISO_DAY',period_id='2021-03-01'))
reject('outputbudget',replace(req(),resource_budget=(262144,1)))
reject('guard_deny',call=lambda:list(adapter(base).calculate(req(),reader=Guard(True))))
reject('stale_input_manifest',call=lambda:list(adapter(base).calculate(req(),reader=Guard())))
reject('real_source_disabled',call=lambda:a.FinancialAdapter(SimpleNamespace(fixture=False)))
reject('carry_cannot_earlier',call=lambda:a.carry_monthly(r,period_id='2021-02-28',score_frequency='daily',signal_available_at='2021-02-28T21:00:00Z'))
ck('no_generic_adapter_module_collision','adapter'not in sys.modules)
result={'status':'PASS_ARTIFICIAL_FINANCIAL_MONTHGRID_ADAPTER_PENDING_PROJECT_ADOPTION','checks':checks,'check_count':len(checks),'outputs':outputs,'evidence':evidence,'real_source_body_RG_reads':0,'actual_stage5_guard_executed':False,'guard':'INJECTED_ARTIFICIAL_CONTRACT_PROBE_ONLY;Cownsguardactualruntime','native_reader':n.VERSION,'C_request_class':C.CalculationRequest.__name__,'C_output_class':C.FeatureRow.__name__,'python':sys.executable,'python_version':sys.version,'no_C_directory_writes':True}
(P/'fixture_results.json').write_text(json.dumps(result,ensure_ascii=False,indent=2,default=str)+'\n');print(json.dumps({k:result[k]for k in ['status','check_count','real_source_body_RG_reads']}))
