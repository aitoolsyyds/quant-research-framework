"""Independent bounded text/metadata review, never import producers or read data bodies."""
import ast,csv,json,hashlib,sys
from pathlib import Path
from datetime import datetime,timezone
from fractions import Fraction
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;S=P.parent
B=S/'B_阶段5价格与单位绑定复核_v1'
reads={}
def read(p):
    p=Path(p).resolve()
    if p.suffix not in {'.json','.py','.csv','.md'}:raise ValueError('Text/metadata only')
    data=p.read_bytes();reads[p]={'path':str(p),'bytes':len(data),'sha256':hashlib.sha256(data).hexdigest()}
    return data.decode('utf-8-sig')
def load(p):return json.loads(read(p))
def save(name,x):(P/name).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def excerpt(path,a,b):
    lines=read(path).splitlines();return {'path':str(path),'start_line':a,'end_line':b,'lines':[{'line':i,'text':lines[i-1]}for i in range(a,min(b,len(lines))+1)]}
def source_name(name):return Path(byname[name]['source_code']['path'])
def snippet(name,a,b):return excerpt(source_name(name),a,b)

manifest=load(B/'manifest.json')
for b in manifest['files']:
    data=Path(b['path']).read_bytes();assert len(data)==b['bytes'] and hashlib.sha256(data).hexdigest()==b['sha256']
for name in ['README.md','scope.json','summary.json','price_use_binding_overlay_draft.json','role_patch_application_draft.json','rolling_price_input_contract_draft.json','money_handoff_contract_draft.json','daily_money_use_index.json','field_basis_evidence.json','five_ready_review.json','issues.json','contract_checks.json','verify_draft.py','review.py']:
    read(B/name)
overlay=load(B/'price_use_binding_overlay_draft.json');entries=overlay['entries'];byname={e['source_id'].split(':')[-1]:e for e in entries}
assert len(entries)==23 and len(byname)==23 and overlay['status']=='DRAFT_NOT_EFFECTIVE'
patch=load(B/'role_patch_application_draft.json');assert {e['source_id']for e in patch['entries']}=={e['source_id']for e in entries}
source_versions=set();rows=[]
for e in entries:
    p=Path(e['source_code']['path']);text=read(p);assert reads[p.resolve()]['sha256']==e['source_code']['sha256']
    tree=ast.parse(text);symbols={}
    for node in ast.walk(tree):
        if isinstance(node,ast.Constant)and isinstance(node.value,str)and node.value in ['prc','price','P','cfacpr','vol','shrout','mve_c','MarketCapitalization','usdval','actual','meanest','medest','divamt','ret','xad']:
            symbols.setdefault(node.value,set()).add(node.lineno)
    # Inspect source text, never run its top-level data reads/calculations.
    source_versions.add(e['original_source_version'])
    rows.append({'source_id':e['source_id'],'source_code_binding':reads[p.resolve()],
                 'active_AST_literal_lines':{k:sorted(v)for k,v in sorted(symbols.items())},
                 'B_disposition_reviewed':e['disposition'],'D_conclusion':'AGREE_SCOPED_DRAFT_KEEP_UNRELATED_GATES',
                 'candidate_fields_only_not_factor_readiness':e['proposed_price_fields']})
assert source_versions=={'9f053398c4995651d822e90d81526d0644c6f3e5'}
# Read all referenced code/metadata, but not panels/checkpoints/raw data. Pin advisory original input drift separately.
prior=load(B/'input_bindings_before.json');baseline_drift=[]
for b in prior:
    read(b['path']);now=reads[Path(b['path']).resolve()]
    if any(now[k]!=b[k]for k in ['bytes','sha256']):baseline_drift.append({'B_binding':b,'current':now})
index=load(B/'daily_money_use_index.json');registry=load(index['source_registry']['path'])
market={r['source_id']for r in registry if 'daily.marketcap'in r['original_fields']}
ev={r['source_id']for r in registry if 'daily.ev'in r['original_fields']}
assert len(registry)==1153 and len(market)==125 and len(ev)==0 and market==set(index['source_ids'])
beta={'OSAP:2026.10:'+x for x in ['betaCC','betaCR','betaRC','betaRR','betaNet']};assert beta<=market
fields=load(B/'field_basis_evidence.json');dictionary=list(csv.DictReader(read(fields['dictionary']['path']).splitlines()))
lookup={(r['table'],r['indicator']):r for r in dictionary}
for f in fields['stock_fields']+fields['daily_fields']:assert f==lookup[f['table'],f['indicator']]
new_spec=load(fields['new_daily_spec']['path']);money={f['name']:f for f in new_spec['fields']if f['name']in ['ev','marketcap']}
assert set(money)=={'ev','marketcap'} and all(f['source_unit']=='USD millions'and f['normalized_unit']=='USD'and f['scale_power10']==6 for f in money.values())
oldmonthly=next(Path(b['path'])for b in prior if Path(b['path']).name=='CRSPMonthly.py')
old_daily=next(Path(b['path'])for b in prior if Path(b['path']).name=='CRSPDaily.py')
old_adapter=next(Path(b['path'])for b in prior if 'size_adapter_v1/adapter.py'in b['path'])
delayed=next(Path(b['path'])for b in prior if 'delayed_size_v1/build_panel.py'in b['path'])
evidence={
 'Price':snippet('Price',25,41),
 'Monthly_nominal_and_millions':excerpt(oldmonthly,184,215),
 'High52':snippet('High52',37,75),
 'Trend_estimation':snippet('TrendFactor',1447,1479),
 'Trend_coefficient_time':snippet('TrendFactor',1491,1544),
 'DolVol':snippet('DolVol',26,42),
 'Illiquidity':snippet('Illiquidity',33,78),
 'Market_not_single_ME':snippet('betaCC',58,72),
 'Market_role_nonlinearity':snippet('betaCC',81,96),
 'IBES_price':snippet('EarningsStreak',23,48),
 'GrAdExp_no_prc':snippet('GrAdExp',73,96),
 'Legacy_size_scale':excerpt(old_adapter,54,69),
 'Delayed_size_scale':excerpt(delayed,7,23),
 'Daily_no_monthly_scale':excerpt(old_daily,40,68)}
# Independent artificial unit algebra, not factor computation or stage6 numerical acceptance.
checks=[]
def ck(name,value,why):
    assert value,name;checks.append({'name':name,'pass':True,'evidence':why})
ck('Price_nominal_role',byname['Price']['proposed_price_fields']==['stocks.closeunadj'],'Price.py35 logabs(prc);official closeunadj nominal')
ck('High52_candidate_not_total_return',byname['High52']['proposed_price_fields']==['stocks.close'],'High52.py44 abs(prc)/cfacpr;closeadj contains cash/spinoff')
ck('High52_common_scale_cancels',Fraction(7,10)==Fraction(7*3,10*3),'Artificial commonpositive factor algebra only')
ck('absolute_level_does_not_cancel',Fraction(7)!=Fraction(7*3),'An absoluteprice gate changes under common scale')
ck('same_day_reciprocal_product',Fraction(20)*100==Fraction(10)*200,'Artificial reciprocal pair;not actualvendorunitproof')
# Monthly endpoint-price x totalquantity is not invariant when within-month factors differ.
ck('monthly_aggregate_endpoint_noncommutes',Fraction(10)*(100+200)!=Fraction(20)*(100+100),'Artificial before/after2for1split quantities; old shares rebased changesendpointproduct')
ck('legacy_million_once',Fraction('1.25')*10**6==1250000,'Old moneybuilder contracts andcode')
ck('new_USD_additional_zero',Fraction('1250000')*10**0==1250000,'Newdaily spec alreadyappliedscale6')
ck('double_million_rejected_by_units',Fraction('1250000')*10**6!=1250000,'No productionadapter imported')
ck('125syntactic_reference_ids',len(market)==125 and market==set(index['source_ids']),'Independent registry scan exactoriginal_fields')
ck('EV_no_invented_consumers',not ev,'Unitprotocol maycoverEV withoutinventedcurrentconsumer')
for r in rows:
    n=r['source_id'].split(':')[-1]
    if n=='GrAdExp':ck('GrAdExp_has_no_active_prc_AST','prc'not in r['active_AST_literal_lines'],'Comments/docstrings notcounted as exactactiveprc literal')
    if n=='EarningsStreak':ck('EarningsStreak_IBES_notprc','price'in r['active_AST_literal_lines']and'prc'not in r['active_AST_literal_lines'],'IBES_EPS_Adj read thenprice denominator')
ck('local_Held3_not_blanket_price',all(byname[n]['disposition'].startswith('HELD_')for n in ['TrendFactor','DolVol','Illiquidity'])and byname['Price']['disposition']=='DIRECT_INPUT_WITH_ENDPOINT_TIME_CONDITION'and byname['High52']['disposition']=='CONDITIONAL_ADJUSTED_WINDOW_CONTRACT','Preservesfield/conditionalroutesandlocalmissingdependencies')
findings=[
 {'id':'D-BIND-01','severity':'ADOPTION_CLARIFICATION_NOT_A_CURRENT_DRAFT_DEFECT','topic':'125引用索引不是语义路由白名单','observed':'独立确认125个marketcap引用、0个EV引用；beta五项全部仍在125索引内，而原公式MarketCapitalization来自normalized monthlyMarket.usdval。B角色覆盖已对此局部held。','adoption_requirement':'125索引只施加单位版本护栏；不得据此给beta市场指数接入单股ME。先应用source_id+role覆盖，再核实体/分母/时间用途。','evidence_keys':['Market_not_single_ME','Market_role_nonlinearity'],'disposition':'KEEP_B_ROLE_PATCH_PRECEDENCE_NO_NEW_GLOBAL_HOLD'},
 {'id':'D-BIND-02','severity':'ADOPTION_CLARIFICATION_NOT_A_CURRENT_DRAFT_DEFECT','topic':'High52部分窗与Price月端点不可混用统一完整窗','observed':'High52按月last-nonmissing/max再取lag0..11的rowmax；原源码没有要求12个max全部存在。Illiquidity则明确all12有效。B草案已要求保留source partialwindow。Price月prc来源mthprc且保留mthprcdt，不据此强制每只股票在最后日历会话必须成交。','adoption_requirement':'实现时逐用途保留作者端点和观测格；High52不借用Mom或Illiquidity完整12月政策。Price不可在目标端点不可用时悄悄改前日；但也不能把source本身合法的月价日期笼统当成非法fallback。','evidence_keys':['High52','Price','Monthly_nominal_and_millions','Illiquidity'],'disposition':'KEEP_CONDITIONAL_HIGH52_AND_NOMINAL_PRICE'},
 {'id':'D-BIND-03','severity':'SCOPED_HOLD_JUSTIFIED','topic':'TrendFactor/DolVol/Illiquidity局部held依据成立','observed':'TrendFactor先NYSE10%ME阈值、三所筛选再估计系数；DolVol用lag2月vol/prc且monthly下载已将vol除1e6；Illiquidity为逐日ret/量价后月均，要求12月全部有效。字段选对不能替代这些联合语义。','adoption_requirement':'只保留相应训练样本/联合单位/历史窗口待核，不扩大到全部价格用途。不要求无关未来标签或终止尾资料来放行已正确的过去窗口。已有assumed时钟在其签收范围内继续适用。','evidence_keys':['Trend_estimation','Trend_coefficient_time','DolVol','Illiquidity','Daily_no_monthly_scale'],'disposition':'AGREE_LOCAL_HELD_NOT_GLOBALBLOCK'},
 {'id':'D-BIND-04','severity':'PROTOCOL_AND_SOURCE_ROLE_AGREE','topic':'IBES分母与新旧货币scale必须独立绑定','observed':'EarningsStreak读取IBES_EPS_Adj.price，不能换CRSP prc；旧millionbuilder乘1e6本身正确，新dailyUSD额外scale0，既有USD面板不重复乘。B未实现生产新adapter，也未把vendor ME升级为精确class/companyME。','adoption_requirement':'采用前固定basehash、版本+单位+price/volume/share/entity/clock元组，错误版本拒绝。旧正确wrapper不改；新USD不可投给million参数。','evidence_keys':['IBES_price','Legacy_size_scale','Delayed_size_scale'],'disposition':'AGREE_DRAFT_CONTRACT_NOT_PRODUCTION_ADOPTION'}]
# Add concise independent notes for all23; do not copy/replace original formulas.
for row in rows:
    n=row['source_id'].split(':')[-1]
    if n.startswith('beta'):note='MarketCapitalization is marketaggregate index;daily price/vol andnominalfilters are separateroles.'
    elif n=='EarningsStreak':note='IBESprice denominator withIBESactual/meanest;noCRSPautomaticreplacement.'
    elif n=='GrAdExp':note='Noactiveprc;retainfinancial/auxiliaryMEgateonly.'
    elif n in ('Price','High52','TrendFactor','DolVol','Illiquidity'):note='Independentprimary-code evidence andendpoint/windowclarification in findings.'
    elif n in ('DivYield','DivYieldAnn','DivYieldST'):note='Dividendpershare/eventbasis + nominalprice role;existingeventknowledge/frequency/sourcegatesremain.'
    elif n in ('sfe','REV6'):note='UnadjustedIBESforecast pluslaggednominaldenominator;forecast/target/sharecurrency gatesremain.'
    elif n.startswith('Earnings'):note='Nominalprice*shares ME andfinancialnumerators;future2month regressiondependencies remainheld.'
    elif n=='FailureProbability':note='Absolutepriceclip15 andnominalMEjointunits;financialandMEgatesremain.'
    else:note='SameclassME/shareorvolume/endpointjointunits;notreleasedbypricefieldalone.'
    row['D_independent_role_note']=note
initial=list(reads.values());save('before_bindings.json',initial)
save('review_23.json',rows);save('source_evidence.json',evidence);save('findings.json',findings)
save('money_125_recheck.json',{'registry_rows':1153,'marketcap_reference_count':125,'EV_reference_count':0,'exact_index_match':True,'beta5_in_reference_index':sorted(beta),'all_source_ids':sorted(market),'interpretation':'Referencesonly,notsemanticconsumeracceptance;rolepatchfirst','money_contract_status':load(B/'money_handoff_contract_draft.json')['status'],'new_monetary_spec':money,'existing_outputs_fault_observed':False})
save('self_checks.json',{'checks':checks,'count':len(checks),'status':'PASS_TEXT_METADATA_AND_ARTIFICIAL_ALGEBRA_ONLY','no_stage6_acceptance':True})
# Include any additional reads performed while writing evidence.
initial=list(reads.values());save('before_bindings.json',initial)
after=[]
for p,b in reads.items():
    data=p.read_bytes();current={'path':str(p),'bytes':len(data),'sha256':hashlib.sha256(data).hexdigest()};assert current==b,'Reviewinputchanged';after.append(current)
save('after_bindings.json',after)
save('summary.json',{'status':'PASS_SCOPED_DRAFT_REVIEW_PENDING_CONTROLLER','reviewed_price_roles':23,'monetary_reference_ids':125,'material_draft_defects_found':0,'adoption_clarifications':2,'local_held_3_supported':True,'reasonable_conditional_price_high52_routes_preserved':True,'B_original_baseline_drift':baseline_drift,'our_input_drift':False,'raw_or_cleaned_data_body_RG_reads':0,'new_factor_values_or_effects':0,'production_imports':0,'B_A_writes':0,'external_model_dispatch':0,'provider_choice':'Directprimarycode+frozencontracts sufficient;no concreteunresolvedsemanticdispute needingadditionalprovider;do notrouteforceremonialreview','python':sys.executable,'python_version':sys.version,'created_at_utc':datetime.now(timezone.utc).isoformat(),'limits':['Staticmetadata/rolesonly;noactualvendorvolume/priceunits numericalproof','Notfactorformula/windows/stage6/PIT/efficacyacceptance','Draftsremainnot_effectiveuntilcontrolleradoption']})
print(json.dumps({'status':'PASS_SCOPED_DRAFT_REVIEW_PENDING_CONTROLLER','entries':23,'money_ids':125,'checks':len(checks),'bound_inputs':len(after),'B_baseline_drift':len(baseline_drift)},ensure_ascii=False))
