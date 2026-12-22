"""Supplied artificial fiscal facts; existing D selector policy/contexts/pure operators.
No formula definitions copied and no native source or master table read.
"""
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
from fractions import Fraction
import calendar,json,hashlib,sys,time,os,resource
from api import H,FROZEN,checked,canonical,types
from prepared_adapter import SCOPE_KEYS,CALL_KEYS,aware,put_atomic,sha
AMOUNT_FIELDS=set('assets assetsc cashneq cor depamor ebit ebitda ebt gp intangibles intexp inventory investmentsc investmentsnc liabilities liabilitiesc ncfcommon ncfdebt ncfdiv ncff ncfo payables ppnenet receivables revenue rnd sgna taxexp workingcapital'.split())
FIELDS=['security_id','dimension','reportperiod','fiscalperiod','public_date','assumed_available_at','actual_published_at','currency','values','quality','source_ordinal','snapshot_id']
def month(v):d=date.fromisoformat(v);return d.year*12+d.month-1
def model_clock(reportperiod):
 y,m=divmod(month(reportperiod)+4,12);d=date(y,m+1,calendar.monthrange(y,m+1)[1])+timedelta(days=1)
 while d.weekday()>=5:d+=timedelta(days=1)
 return datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc)
def validate(calls,scope,binding,execution,registry):
 from approved_roots import authorization,require_path
 roots=authorization(execution);require_path(binding['path'],roots,'input')
 if set(scope)!=SCOPE_KEYS or scope['origin']!='ARTIFICIAL'or scope['version']!='ARTIFICIAL_FINANCIAL_CONTEXT_V2':raise ValueError('ARTIFICIAL_EXACT_FINANCIAL_SCOPE_REQUIRED')
 ids=scope['security_ids']
 if not ids or len(ids)!=len(set(ids))or any(not x.startswith('ARTIFICIAL:')for x in ids):raise ValueError('ARTIFICIAL_ID_SET')
 if scope['input_frequency']!='fiscalreport'or scope['score_frequency']!='monthly'or scope['price_basis']!='NOT_PRICE'or scope['unit']!='USD_ISSUER_AMOUNTS_NO_FX'or scope['pool_binding']is not None:raise ValueError('FINANCIAL_FIELD_UNIT_SCOPE')
 if scope['clock_model_id']!='ARTIFICIAL_AR_DATE_ONLY_PLUS4_MONTH_MODEL'or scope['warmup']!={'mode':'FISCAL_MONTHGRID','window_units':'calendar_months','seed_start':None,'missing_policy':'LATEST_ASOF_THEN_QUALITY_STRICT4Q'}:raise ValueError('FINANCIAL_SELECTION_POLICY')
 routes=[];seen=set();groups=set()
 for c in calls:
  if set(c)!=CALL_KEYS:raise ValueError('EXACT_CALL_FIELDS_REQUIRED')
  clean=registry.call(**{k:c[k]for k in CALL_KEYS-{'route_id'}})
  if clean!=c or c['route_id']in seen:raise ValueError('EXACT_UNIQUE_CALL_REQUIRED')
  seen.add(c['route_id']);rt=registry.resolve(**{k:c[k]for k in CALL_KEYS-{'route_id','purpose'}})
  if rt['kind']!='finance'or rt.get('guard_kind'):raise NotImplementedError('SCOPED_FINANCE_GROUP_OR_SIGNED_DELTA_NOT_ADAPTED')
  groups.add(rt['group']);routes.append(dict(rt,_sid=c['source_id'],_source_version=c['source_version'],_input_manifest_sha256=binding['sha256']))
 if len(groups)!=1:raise ValueError('SCOPED_SINGLE_ISOLATED_COMPONENT_GROUP_REQUIRED')
 if set(binding)!={'path','bytes','sha256'}or binding['bytes']>65536:raise ValueError('FINANCIAL_METADATA_BUDGET')
 m=json.loads(checked(binding).read_text());fields=sorted({f for rt in routes for f in rt['source_entry']['numeric_fields']})
 if set(m)!={'schema','origin','snapshot_id','scope','columns','rows','payload','field_units','report_grid','flow_basis'}or m['schema']!='SUPPLIED_PREPARED_FINANCE_V2'or m['origin']!='ARTIFICIAL'or m['scope']!=scope or m['columns']!=FIELDS:raise ValueError('EXACT_FINANCE_MANIFEST')
 if not set(fields)<=set(m['field_units'])or not set(m['field_units'])<=AMOUNT_FIELDS or m['field_units']!={f:{'unit':'USD_NATIVE_ISSUER','scale_power10':0,'currency':'USD'}for f in m['field_units']}:raise ValueError('EXACT_FIELD_UNITS_NO_DOUBLE_SCALING')
 if type(m['rows'])is not int or not 0<m['rows']<=4096 or set(m['payload'])!={'path','bytes','sha256'}or not 0<m['payload']['bytes']<=1048576:raise ValueError('ARTIFICIAL_INPUT_BUDGET')
 require_path(m['payload']['path'],roots,'input')
 if m['flow_basis']!={'ARY':'ANNUAL_FLOW_AND_PERIOD_END_BALANCES','ARQ':'DISCRETE_QUARTER_FLOW_AND_PERIOD_END_BALANCES'}:raise ValueError('EXPLICIT_ANNUAL_DISCRETE_QUARTER_BASIS')
 if not m['report_grid']or len({(x['dimension'],x['reportperiod'])for x in m['report_grid']})!=len(m['report_grid']):raise ValueError('EXPLICIT_UNIQUE_REPORT_GRID')
 schedules=scope['signal_schedule'];periods=[];clocks=[]
 for s in schedules:
  if set(s)!={'period_id','observation_cutoff','signal_at'}:raise ValueError('EXACT_SIGNAL_SCHEMA')
  p=s['period_id'];assert len(p)==6 and p.isascii()and p.isdecimal();y=int(p[:4]);mo=int(p[4:]);end=date(y,mo,calendar.monthrange(y,mo)[1]);clock=aware(s['signal_at'])
  # Explicit logical next-session after score month end, with no real exchange-calendar claim.
  day=end+timedelta(days=1)
  while day.weekday()>=5:day+=timedelta(days=1)
  if clock!=datetime(day.year,day.month,day.day,21,tzinfo=timezone.utc)or date.fromisoformat(s['observation_cutoff'])!=end:raise ValueError('FINANCIAL_SCORE_MONTH_END_MODEL')
  periods.append(p);clocks.append(clock)
 if not periods or len(periods)!=len(set(periods))or clocks!=sorted(set(clocks)):raise ValueError('UNIQUE_ORDERED_FINANCIAL_CLOCKS')
 if set(execution)-{'artifact_root','resume','run_id','artificial_interrupt_after_commits','root_authorization'}:raise ValueError('EXECUTION_OPTIONS')
 out=Path(execution['artifact_root']).resolve()
 require_path(out,roots,'output')
 return routes,m,out,fields

def calculate_financial(calls,scope,binding,execution,*,registry):
 start=time.monotonic();routes,m,out,fields=validate(calls,scope,binding,execution,registry)
 import worker
 entry=worker.RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py';sys.path.insert(0,str(entry.parent));rd=worker.module('_scoped_financial_stage5',entry).Stage5Reader();worker.GUARDS.clear()
 for rt in routes:worker.guards(rt,rd)
 events=[dict(phase='ALL_SCOPE_ROLE_VERSION_UNIT_CLOCK_GUARDS_PASSED',guards=list(worker.GUARDS))]
 g=registry.data['groups'][routes[0]['group']];deps=json.loads(checked(g['input_manifest_binding']).read_text())['dependencies']
 # Numeric cache and old expected answers are not opened. Only pinned public implementation dependencies.
 runtime=json.loads((H/'technical_runtime_pins.json').read_text())
 for pin in runtime['groups'][g['group']]:checked(pin)
 folder=Path(g['folder']);sys.path.insert(0,str(folder));sys.path.append(str(worker.NUM/'D_JKP共享余额算子_v5'))
 if g.get('context_style')=='statistics':worker.module('flow_context',folder/'flow_context.py');context=worker.module('_scoped_statistics',checked(g['context']))
 else:context=worker.module('flow_context',checked(g['context']))
 op=sys.modules['operators_v5_1']if Path(g['operator']['path']).stem=='operators_v5_1'else worker.module('_scoped_finance_pure_operator',checked(g['operator']))
 graph=dict(root_authorization=__import__('approved_roots').authorization(execution)['binding'],calls=calls,scope=scope,input_manifest=binding,component_binding=g['input_manifest_binding'],coverage=registry.data['coverage_pin'],stage5_identity=rd.guard_identity(),code={str(H/n):sha(H/n)for n in ['api.py','worker.py','prepared_adapter.py','prepared_finance.py','scoped_parts.py','approved_roots.py']})
 payload=None;selection_proofs=[]
 def evaluate(s):
  nonlocal payload
  if payload is None:
   if Path(m['payload']['path']).stat().st_size>1048576:raise ValueError('ACTUAL_PAYLOAD_BYTE_BUDGET')
   events.append(dict(phase='PAYLOAD_HASH_AND_DECODE_START'));data=Path(m['payload']['path']).read_bytes();assert len(data)==m['payload']['bytes']and hashlib.sha256(data).hexdigest()==m['payload']['sha256'];payload=json.loads(data)
   if len(payload)!=m['rows']:raise ValueError('INPUT_ROW_COUNT')
   ordinals=[];seen=set()
   for row in payload:
    if set(row)!=set(FIELDS)or row['security_id']not in scope['security_ids']or row['dimension']not in ['ARY','ARQ']:raise ValueError('EXACT_FINANCIAL_ROW_SCHEMA')
    if row['currency']!='USD'or row['snapshot_id']!=m['snapshot_id']or row['actual_published_at']is not None:raise ValueError('CURRENCY_SNAPSHOT_OR_ACTUAL_TIMESTAMP')
    rp=date.fromisoformat(row['reportperiod']);pub=date.fromisoformat(row['public_date']);at=aware(row['assumed_available_at']);assert rp<=pub<at.date()
    if not date.fromisoformat(scope['observation_start'])<=rp<=date.fromisoformat(scope['observation_end']):raise ValueError('REPORT_OUTSIDE_DECLARED_SCOPE')
    if set(row['values'])!=set(m['field_units'])or set(row['quality'])!=set(m['field_units']):raise ValueError('EXACT_FIELD_UNION')
    for f in m['field_units']:
     q=row['quality'][f]
     if q not in ['VALID','SOURCE_MISSING','CACHE_GAP','REJECTED_QUALITY']:raise ValueError('EXPLICIT_FIELD_QUALITY')
     if q=='VALID':
      value=row['values'][f]
      if type(value)is not str or len(value)>160:raise ValueError('EXACT_BOUNDED_DECIMAL_STRING')
      number=Decimal(value)
      if not number.is_finite()or len(number.as_tuple().digits)>76 or abs(number.as_tuple().exponent)>76:raise ValueError('EXACT_DECIMAL256_DOMAIN')
     if q in ['SOURCE_MISSING','CACHE_GAP']and row['values'][f]is not None:raise ValueError('NULL_VALUE_QUALITY')
    if type(row['source_ordinal'])is not int or row['source_ordinal']<0:raise ValueError('ARTIFICIAL_PHYSICAL_LOCATOR')
    k=(row['security_id'],row['dimension'],row['reportperiod'],at)
    if k in seen:raise ValueError('AMBIGUOUS_REVISION_SAME_CLOCK')
    seen.add(k);ordinals.append(row['source_ordinal'])
   if len(set(ordinals))!=len(ordinals):raise ValueError('SOURCE_ORDINAL_NAMESPACE_DUPLICATE')
   expected={(sid,x['dimension'],x['reportperiod'])for sid in scope['security_ids']for x in m['report_grid']}
   if {(x['security_id'],x['dimension'],x['reportperiod'])for x in payload}!=expected:raise ValueError('COMPLETE_DECLARED_FISCAL_GRID_NO_IMPLICIT_ABSENCE')
   for x in m['report_grid']:
    rp=date.fromisoformat(x['reportperiod']);tag=rp.strftime('%Y')+('-FY'if x['dimension']=='ARY'else'-Q'+str((rp.month+2)//3))
    if x['fiscalperiod']!=tag or any(row['fiscalperiod']!=tag for row in payload if row['dimension']==x['dimension']and row['reportperiod']==x['reportperiod']):raise ValueError('EXACT_ARTIFICIAL_FISCAL_LABEL')
   events.append(dict(phase='PAYLOAD_VERIFIED_DECODED',rows=len(payload)))
  signal=aware(s['signal_at']);target=int(s['period_id'][:4])*12+int(s['period_id'][4:])-1;answers=[]
  for rt in routes:
   source=rt['source_entry']
   for sid in scope['security_ids']:
    branches={};ats=[];proof={}
    for dim in ['ARY','ARQ']:
     selected={}
     for row in payload:
      if row['security_id']!=sid or row['dimension']!=dim or aware(row['assumed_available_at'])>signal:continue
      key=month(row['reportperiod']);old=selected.get(key)
      if old is None or aware(row['assumed_available_at'])>aware(old['assumed_available_at']):selected[key]=row
     records={};labels={}
     for key,row in selected.items():
      labels[key]=row['fiscalperiod'];records[key]={f:dict(value=Fraction(Decimal(row['values'][f]))if row['quality'][f]=='VALID'else None,state=row['quality'][f],refs=(dict(source_ref=dict(namespace='ARTIFICIAL_RECORD',source_ordinal=row['source_ordinal'],snapshot_id=row['snapshot_id']),native_assumed_available_at=row['assumed_available_at'],field=f),))for f in fields}
     raw=records
     if dim=='ARQ'and g.get('context_style')!='balance':records,_=context.strict_four_quarters(records,labels)
     active=[key for key in selected if key+4<=target<=key+18];value=None;state='MISSING_CACHE_DEPENDENCY';reason='NO_ACTIVE_CACHED_REPORT';report=None;used=[]
     if active:
      key=max(active);report=selected[key]['reportperiod'];at=model_clock(report);assert at<=signal;ats.append(at);ats.append(aware(selected[key]['assumed_available_at']))
      ctx=context.PurposeContext(records,key)if g.get('context_style')=='balance'else context.PurposeContext(raw if source.get('single_quarter')else records,key,dim)
      try:value=op.calculate(source['name'],ctx,key-min(selected)+1);state='VALID_PROJECT_DIRECT_BRANCH';reason=None
      except context.InputIssue as exc:
       reason=exc.code;state='HELD_HELPER_BRANCH'if reason.startswith('HELD_')else'REJECTED_INPUT'if reason.startswith('REJECTED_')else'MISSING_CACHE_DEPENDENCY'if reason.startswith(('CACHE_','UNBOUND_'))else'SOURCE_DEFINED_NULL'
      used=ctx.used;ats +=[aware(x['native_assumed_available_at'])for x in used if x.get('native_assumed_available_at')]
     branches[dim]=dict(value=value,dimension=dim,reportperiod=report,state=state,reason=reason);proof[dim]=dict(selected_ordinals={selected[key]['reportperiod']:selected[key]['source_ordinal']for key in sorted(selected)},active_report=report,used=used,raw_exact=str(value)if value is not None else None,state=state,reason=reason)
    chosen,merge_reason=context.merge(branches['ARY'],branches['ARQ']);value=chosen['value'];state='VALID_PROJECT_VARIANT'if value is not None else chosen['state'];reasons=[merge_reason]+[d+':'+str(b['reason'])for d,b in branches.items()if b['reason']]
    unit='days; original365day coefficient; nativeissuer snapshot, noFX'if source['name']in ['cash_conversion','inv_days','rec_days','ap_days']else'dimensionless sameissuer snapshot units; bound native project'
    answers.append(worker.row(rt,dict(version='ARTIFICIAL_FINANCIAL_CONTEXT_V2',period=s['period_id'],score_at=s['signal_at'],availability_basis=scope['clock_model_id'],availability_model_id=scope['clock_model_id']),sid,value,state,reasons,max(ats)if ats else None,source['name'],unit))
    selection_proofs.append(dict(source_id=rt['_sid'],security_id=sid,period=s['period_id'],branches=proof,merge_reason=merge_reason,selected_dimension=chosen['dimension'],max_dependency=max(ats).isoformat()if ats else None))
  return answers
 from scoped_parts import execute_parts,binding_graph
 graph=binding_graph(graph,registry=registry,routes=routes,group=g,guard=dict(root_authorization=__import__('approved_roots').authorization(execution)['binding'],stage5_identity=rd.guard_identity()),H=H)
 graph['financial_loaded_modules']={str(H/n):sha(H/n)for n in ['financial_batch.py','finance_worker.py','prepared_finance.py','prepared_adapter.py','approved_roots.py']}
 output,receipt=execute_parts(graph,scope,out,execution,evaluate,routes,components={rt['route_id']:[rt['source_entry']['name']]for rt in routes},evidence=lambda period:[p for p in selection_proofs if p['period']==period])
 receipt.update(events=events,selection_proofs=[p for commit in receipt['commits']for p in commit['evidence']],payload_decodes=int(payload is not None),new_real_body_reads=0,seconds=time.monotonic()-start,PID=os.getpid(),peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,scope_family_support='prepared ordinary D finance; signed role deltas and OSAP not adapted')
 put_atomic(out/'receipt.json',receipt);return output,[receipt]
