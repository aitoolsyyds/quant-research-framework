"""Bounded artificial native-fact -> monthly adapter. No storage or real-data route."""
import sys,json,hashlib,importlib.util,re,calendar
from pathlib import Path
from dataclasses import replace
from datetime import date
from decimal import Decimal
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent.parent;S=P.parents[1]/'阶段6计算正确性验收'

def load(name,path):
    spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);sys.modules[name]=m;spec.loader.exec_module(m);return m
C=load('D6_C_types',S/'C_计算接口复用审查_v1/interface_sketch.py')
V=load('D6_C_clock',S/'C_薄计算调度实现_v1/dispatcher.py')
K=load('D6_financial_oracles',S/'D_财报代表数值基准_v1/oracles.py')
CalculationRequest=C.CalculationRequest;FeatureRow=C.FeatureRow
VERSION='D.financial-monthgrid-real-guard.2'
PROJECTS={K.OSAP_ID:'SHARADAR_NASDAQ_OSAP_STYLE_ANNUAL_MONTHGRID_DIRECT_v2_SESSION_MAPPED_PROPOSED',K.JKP_ID:'SHARADAR_NASDAQ_JKP_STYLE_MONTHGRID_DIRECT_ANNQTR_v2_SESSION_MAPPED_PROPOSED'}
SOURCES={K.OSAP_ID:'9f053398c4995651d822e90d81526d0644c6f3e5',K.JKP_ID:'8477adf3071e5e79bcae18d0c11e2cf2fd1f84be'}
FIELDS=('fundamentals.assets','fundamentals.date','fundamentals.dimension','fundamentals.reportperiod','fundamentals.fiscalperiod')

class ContractError(ValueError):pass

def index(period):
    V.period(period,'monthly');return int(period[:4])*12+int(period[4:])-1

def label(i):
    y,m=divmod(i,12);return f'{y:04d}{m+1:02d}'

def report_month(day):return index(V.day(day).strftime('%Y%m'))
def sha(obj):return hashlib.sha256(json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':'),default=str).encode()).hexdigest()

def artificial_manifest_hash(native_reader,request):
    return sha({'origin':'REAL_BOUNDED_TYPED_CACHE','source_id':request.source_id,'source_version':request.original_definition_version,'project_version':request.project_definition_version,'period':request.period_id,'clock':request.signal_available_at,'security_ids':request.security_ids,'parameters':json.loads(request.parameter_json),'roles':[x.__dict__ for x in request.role_bindings],'facts':native_reader.frame.to_dict('records'),'native_metadata':native_reader.master.to_dict('records'),'calendar_sha256':sha(native_reader.sessions.to_dict('records'))})

class FinancialAdapter:
    def __init__(self,native_reader):
        # Deliberate implementation-stage limit; no default NativeFinancialReader constructor.
        if getattr(native_reader,'origin',None)!='REAL_BOUNDED_TYPED_CACHE' or not getattr(native_reader,'authorization_verified',False):raise ContractError('APPROVED_REAL_PACKET_REQUIRED')
        if len(native_reader.frame)>10000:raise ContractError('APPROVED_SELECTED_ROW_BUDGET')
        self.binding=json.loads((P/'interface_binding.json').read_text())
        for ref in self.binding['bound_code']+[self.binding['asset_unit_contract']]:
            data=Path(ref['path']).read_bytes()
            if len(data)!=ref['bytes'] or hashlib.sha256(data).hexdigest()!=ref['sha256']:raise ContractError('BOUND_DEPENDENCY_CHANGED')
        self.native=native_reader;self.evidence={};self.metrics={} 

    def calculate(self,request,*,reader):
        yield self._calculate_one(request,reader=reader)

    def _calculate_one(self,request,*,reader):
        r=request
        if r.source_id not in SOURCES or r.original_definition_version!=SOURCES.get(r.source_id):raise ContractError('FIXED_SOURCE_VERSION_REQUIRED')
        if len(r.security_ids)!=1 or re.fullmatch(r'SHARADAR:[1-9][0-9]*',r.security_ids[0]or'') is None or not 0<int(r.security_ids[0][9:])<2**63:raise ContractError('ONE_EXACT_NATIVE_CLASS_REQUIRED')
        if r.input_frequency!='financial_reports' or r.score_frequency!='monthly' or r.period_convention!='YYYYMM':raise ContractError('MONTHLY_DEFINITION_ONLY_USE_EXPLICIT_CARRY_FOR_OTHER_SAMPLING')
        target=index(r.period_id);clock=V.aware(r.signal_available_at)
        if target>clock.year*12+clock.month-1:raise ContractError('FUTURE_CALCULATION_MONTH')
        if r.window.unit!='calendar_months' or r.window.length!=12 or r.window.lag!=0:raise ContractError('AUTHOR_CALENDAR12_WINDOW_REQUIRED')
        if r.window.minimum_history!=(2 if r.source_id==K.OSAP_ID else 13) or r.window.missing_reset_policy!='NO_IMPUTATION_EXACT_LAG_MONTH':raise ContractError('SOURCE_SPECIFIC_HISTORY_POLICY_REQUIRED')
        if not r.role_bindings or len(r.role_bindings)!=1 or tuple(r.role_bindings[0].fields)!=FIELDS or r.role_bindings[0].role!=('at' if r.source_id==K.OSAP_ID else 'AT'):raise ContractError('EXPLICIT_ASSET_CONTROL_ROLE_REQUIRED')
        role=r.role_bindings[0]
        if role.unit_contract_hash!=self.binding['asset_unit_contract']['sha256']:raise ContractError('UNIT_CONTRACT_HASH_MISMATCH')
        if r.registry_sha256!=self.binding['registry']['sha256'] or r.registry_version!=self.binding['registry_version']:raise ContractError('REGISTRY_NOT_BOUND')
        if r.stage5_approval_path!=self.binding['stage5_approval']['path'] or r.stage5_approval_sha256!=self.binding['stage5_approval']['sha256']:raise ContractError('STAGE5_APPROVAL_NOT_BOUND')
        if not r.cohort_manifest_hash or len(r.cohort_manifest_hash)!=64:raise ContractError('INJECTED_NASDAQ_QUALIFICATION_MANIFEST_REQUIRED')
        if role.availability_basis!='approved_assumed_clock' or not role.availability_model_id or not role.source_snapshot or not role.unit_contract_hash:raise ContractError('EXPLICIT_NATIVE_CLOCK_UNIT_SNAPSHOT_REQUIRED')
        if len(r.input_manifest_hash)!=64:raise ContractError('INPUT_MANIFEST_SHA_REQUIRED')
        if len(r.output_components)!=1 or r.output_components[0]!='asset_growth':raise ContractError('ONE_RAW_COMPONENT_ONLY')
        if len(r.resource_budget)!=2 or any(type(v)is not int or v<=0 for v in r.resource_budget):raise ContractError('FINITE_BYTE_BUDGET_REQUIRED')
        if len(r.parameter_json.encode())>r.resource_budget[0]:raise ContractError('INPUT_BYTE_BUDGET')
        p=json.loads(r.parameter_json)
        allowed={'mode','reportperiod_catalog','expected_currency','model_clocks','model_clock_id','author_clock_policy','native_vintage_policy','helper_mode','universe'}
        if set(p)!=allowed:raise ContractError('PARAMETER_POSITIVE_WHITELIST')
        if p['mode']!='REAL_BOUNDED_TYPED_CACHE' or p['universe']!='HISTORICAL_NASDAQ_COMMON_FIXED_FIRST3_202012':raise ContractError('FIXED_FIRST3_REAL_SCOPE_ONLY')
        if p['author_clock_policy']!='MAX_DECLARED_MODEL_AND_NATIVE' or p['native_vintage_policy']!='CURRENT_DECISION_ASOF_BOTH_ENDPOINTS':raise ContractError('PROJECT_CLOCK_VINTAGE_POLICY_NOT_BOUND')
        if not isinstance(p['expected_currency'],str)or not p['expected_currency']:raise ContractError('EXPLICIT_SAME_NATIVE_CURRENCY_REQUIRED')
        if not isinstance(p['model_clock_id'],str)or not p['model_clock_id'] or not isinstance(p['model_clocks'],dict):raise ContractError('MODEL_CLOCK_MAP_REQUIRED_NO_MIDNIGHT_INVENTION')
        model_clocks={index(k):V.aware(v)for k,v in p['model_clocks'].items()}
        for m,v in model_clocks.items():
            y,mo=m//12,m%12+1
            anchor=date(y,mo,1 if r.source_id==K.OSAP_ID else calendar.monthrange(y,mo)[1])
            if v!=V.aware(self.native.model_clock(anchor.isoformat())):raise ContractError('DECLARED_SOURCE_MODEL_DATE_NEXT_SESSION_CLOSE_REQUIRED')
        # Use the actual Stage5Reader role guard; an injected allow token is not adoption.
        guard=reader.read_for_use(r.source_id,role.role,purpose='stage6_numeric_validation',registry_sha256=r.registry_sha256,registry_version=r.registry_version,binding={'fields':list(role.fields)},stage5_approval={'path':r.stage5_approval_path,'sha256':r.stage5_approval_sha256})
        evidence={'source_id':r.source_id,'guard_code':getattr(guard,'code',None),'project_version':r.project_definition_version,'origin':'REAL_BOUNDED_TYPED_CACHE','limitations':['Nativecurrencyissnapshotqualified','NativeentitynotissuerorPERMNObridge','NoCompustatcohort/helperFXequivalence','ActualStage5GuardMetadataOnlyBodyRouteStillPlanGated','Projectversionpendingcontrolleradoption'],'native_requests':[],'branches':{}}
        def row(value,status,reasons,used=(),model_at=None):
            native_at=[V.aware(x['available_at'])for x in used if x.get('available_at')]
            latest=max(native_at)if native_at else None
            effective=max([x for x in [latest,model_at]if x is not None],default=None)
            if value is not None and effective is not None and effective>clock:value=None;status='INPUT_OR_MODEL_NOT_YET_AVAILABLE';reasons=tuple(reasons)+('NO_EARLY_SIGNAL',)
            evidence['effective_available_at']=effective.isoformat()if effective else None
            evidence['selected_facts']=[{k:x.get(k)for k in ['security_id','currency','currency_status','entity_scope','reportperiod','fiscalperiod','filing_date','available_at','status','source_ref']}for x in used]
            ref=sha(evidence);self.evidence[ref]=evidence
            out=FeatureRow(source_id=r.source_id,project_definition_version=r.project_definition_version,original_definition_version=r.original_definition_version,kernel_version=VERSION,equivalence_claim='NATIVE_PROJECT_VARIANT'if r.project_definition_version==PROJECTS[r.source_id]else'SOURCE_RECIPE_TARGET_NOT_YET_PROVED',parameter_hash=sha(p),input_manifest_hash=r.input_manifest_hash,component_id='asset_growth',security_id=r.security_ids[0],period_id=r.period_id,period_convention='YYYYMM',signal_available_at=clock.isoformat(),latest_input_available_at=latest.isoformat()if latest else None,availability_basis='MAX_DECLARED_AUTHOR_MODEL_AND_APPROVED_NATIVE_AR',availability_model_id=p['model_clock_id']+'|'+role.availability_model_id,raw_value=Decimal(K.decimal_text(value))if value is not None else None,value_kind='decimal',unit_basis='dimensionless;NATIVE_SNAPSHOT_CURRENCY_QUALIFIED;historicalcurrency_unverified;noFX',value_status=status,reason_codes=tuple(reasons),evidence_ref='financial-monthgrid:'+ref,direction=None)
            if len(json.dumps(out.__dict__,default=str).encode())>r.resource_budget[1]:raise ContractError('OUTPUT_BYTE_BUDGET')
            return out
        if r.project_definition_version!=PROJECTS[r.source_id]:return row(None,'UNSUPPORTED_ORIGINAL_EQUIVALENCE',('COMPUSTAT_PREPARATION_OR_HELPER_MAPPING_NOT_PROVED',))
        if p['helper_mode']!='NATIVE_ASSETS_DIRECT_ONLY_NO_FX':return row(None,'UNSUPPORTED_HELPER_OR_FX_BRANCH',('NO_INVENTED_AT_X_FALLBACK_OR_FX',))
        catalog=p['reportperiod_catalog'];dimensions=('ARY',)if r.source_id==K.OSAP_ID else('ARY','ARQ')
        if not isinstance(catalog,dict)or set(catalog)!=set(dimensions):raise ContractError('EXPLICIT_BRANCH_PERIOD_CATALOG_REQUIRED')
        for dim,periods in catalog.items():
            if not isinstance(periods,list)or len(periods)>256 or periods!=sorted(set(periods)):raise ContractError('FINITE_UNIQUE_SORTED_REPORT_PERIODS_REQUIRED')
            for end in periods:V.day(end)
            if len({report_month(end)for end in periods})!=len(periods):raise ContractError('REPORT_MONTH_BUCKET_COLLISION_NO_GUESSED_WINNER')
        if len(json.dumps({'parameters':p,'artificial_facts':self.native.frame.to_dict('records')},default=str).encode())>r.resource_budget[0]:raise ContractError('INPUT_BYTE_BUDGET')
        if r.input_manifest_hash!=artificial_manifest_hash(self.native,r):raise ContractError('REAL_SELECTED_PACKET_MANIFEST_MISMATCH')
        queries=[]
        for dim,periods in catalog.items():
            for end in periods:
                queries.append({'request_id':dim+':'+end,'security_id':r.security_ids[0],'dimension':dim,'decision_at':clock.isoformat(),'fields':['assets'],'history_count':1,'expected_reportperiod':end,'expected_currency':p['expected_currency']})
        if not queries:return row(None,'MISSING_REPORT_CATALOG',('NO_SYNTHETIC_REPORTS',))
        native=self.native.read(queries);assert native['query_receipt']['origin']=='REAL_BOUNDED_TYPED_CACHE'
        returned_inventory={(str(row.dimension),str(row.reportperiod))for row in self.native.last_projection.itertuples()}
        declared_inventory={(dim,end)for dim,ends in catalog.items()for end in ends}
        if not returned_inventory<=declared_inventory:raise ContractError('PERIOD_CATALOG_INCOMPLETE_FOR_RETURNED_NATIVE_HISTORY')
        evidence['native_requests']=[{'request_id':x['request_id'],'status':x['status'],'reason':x['reason']}for x in native['results']]
        results={x['request_id']:x for x in native['results']}
        facts={}
        for dim in dimensions:
            for end in catalog[dim]:
                response=results[dim+':'+end]
                rec=response['records'][0]if len(response['records'])==1 else None
                if rec is not None:
                    if rec['security_id']!=r.security_ids[0] or rec['currency']!=p['expected_currency']:raise ContractError('WRONG_NATIVE_ENTITY_OR_CURRENCY')
                    if rec['reportperiod']!=end or rec['dimension']!=dim or rec['field']!='assets':raise ContractError('WRONG_PERIOD_DIMENSION_FIELD')
                    if rec.get('available_at')and V.aware(rec['available_at'])>clock:raise ContractError('NATIVE_READER_LEAKED_FUTURE')
                facts[dim,end]=(rec,response['reason'])
        def model(month):
            if month not in model_clocks:raise ContractError('EXPLICIT_MODEL_CLOCK_MISSING:'+label(month))
            return model_clocks[month]
        def select(dim,month,kind):
            # Model inventory includes invalid/unavailable expected facts; never pick an older good report to curelatestbad.
            candidates=[]
            for end in catalog[dim]:
                rm=report_month(end);start=rm+(6 if kind=='OSAP'else 4);last=rm+(17 if kind=='OSAP'else 18)
                if start<=month<=last:candidates.append((rm,end,start))
            if not candidates:return None,None,'NO_ACTIVE_AUTHOR_MODEL_REPORT',None
            rm,end,start=max(candidates);rec,why=facts[dim,end]
            at=model(start)
            if rec is None:return None,None,'NATIVE_PERIOD_NOT_AVAILABLE:'+why,at
            if rec['status']!='valid_native_fact':return None,rec,'LATEST_SELECTED_FACT_INVALID:'+rec['status'],at
            return rec['value'],rec,'VALUE',at
        if r.source_id==K.OSAP_ID:
            a,ra,sa,ma=select('ARY',target,'OSAP');b,rb,sb,mb=select('ARY',target-12,'OSAP')
            used=[x for x in [ra,rb]if x is not None];model_at=max([x for x in [ma,mb]if x is not None],default=None)
            evidence['branches']['ARY']={'current':sa,'lag':sb,'model_at':model_at.isoformat()if model_at else None}
            if sa!='VALUE'or sb!='VALUE':return row(None,'MISSING_OR_INVALID_DEPENDENCY',(sa,sb),used,model_at)
            value,reason=K.osap_growth(a,b)
            return row(value,'VALID_DRAFT_PROJECT_VARIANT'if value is not None else'FORMULA_MISSING',(reason,),used,model_at)
        branches={}
        for dim in dimensions:
            a,ra,why,at=select(dim,target,'JKP');used=[ra]if ra else[];value=None;count=None;report=None
            if ra is not None:report=ra['reportperiod']
            if why=='VALUE':
                cur=report_month(report);lag=cur-12
                grid_start=min(report_month(end) for end in catalog[dim])
                count=cur-grid_start+1 # Complete calendar grid, including invalid/missing fact months.
                lag_end=next((end for end in catalog[dim]if report_month(end)==lag),None)
                rb,lagwhy=facts[dim,lag_end]if lag_end else(None,'EXACT_FISCAL_MONTH12_ABSENT')
                if rb:used.append(rb)
                if rb is None or rb['status']!='valid_native_fact':why='MISSING_OR_INVALID_EXACT_LAG:'+lagwhy
                else:value,why=K.jkp_growth(a,rb['value'],count)
            branches[dim]={'value':value,'datadate':report,'reason':why,'count':count,'used':used,'model_at':at}
        ann,qtr=branches['ARY'],branches['ARQ']
        # Exact original cross-branch merge rule, applied ONLY tothisproject's direct-native feature branches.
        a={'value':ann['value'],'datadate':ann['datadate']}if ann['datadate']else None
        q={'value':qtr['value'],'datadate':qtr['datadate']}if qtr['datadate']else None
        value,merge=K.combine_jkp(a,q)
        chosen=qtr if merge in ('fresher_quarterly','annual_NULL_take_quarterly','quarterly_only_or_bothmissing')else ann
        evidence['branches']={dim:{k:K.decimal_text(v)if k=='value'else v.isoformat()if k=='model_at'and v else v for k,v in x.items()if k!='used'}for dim,x in branches.items()}
        # Theselectiondecision depends onbothbranchstates; bound everyavailable branchfact clock,not justselected rawvalue.
        used=[x for b in branches.values()for x in b['used']]
        at=max([b['model_at']for b in branches.values()if b['model_at']is not None],default=None)
        return row(value,'VALID_DRAFT_PROJECT_VARIANT'if value is not None else'MISSING_OR_UNSUPPORTED_DIRECT_BRANCH',(merge,ann['reason'],qtr['reason'],'AT_X_FALLBACK_NOT_IMPLEMENTED'),used,at)

def carry_monthly(row,*,period_id,score_frequency,signal_available_at):
    """Explicit downstreamsampling only; no reader/math call andno new financial information."""
    V.period(period_id,score_frequency);clock=V.aware(signal_available_at)
    if score_frequency not in ('daily','weekly'):raise ContractError('CARRY_ONLY_DAILY_OR_WEEKLY')
    if clock<V.aware(row.signal_available_at):raise ContractError('CARRY_CANNOT_MOVE_SIGNAL_EARLIER')
    if score_frequency=='daily'and V.day(period_id)>clock.date():raise ContractError('FUTURE_CARRY_PERIOD')
    if score_frequency=='weekly':
        year,week=map(int,period_id.split('-W'))
        if date.fromisocalendar(year,week,1)>clock.date():raise ContractError('FUTURE_CARRY_PERIOD')
    return replace(row,period_id=period_id,period_convention='ISO_DAY'if score_frequency=='daily'else'ISO_WEEK',signal_available_at=clock.isoformat(),reason_codes=row.reason_codes+('EXPLICIT_CARRY_NO_NEW_FINANCIAL_INFORMATION',))
