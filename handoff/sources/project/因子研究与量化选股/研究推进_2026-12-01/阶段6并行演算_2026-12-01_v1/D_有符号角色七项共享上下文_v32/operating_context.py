"""ARTIFICIAL seven-role bridge. No reader, REAL gate impersonation or B registry writes."""
from pathlib import Path
import hashlib,importlib.util,json,sys
sys.dont_write_bytecode=True
R=Path(__file__).resolve().parent
S=json.loads((R/'specs.json').read_text());SPECS=S['records'];VERSION=S['version']
UNIT={'unit':'USD_NATIVE_ISSUER','scale_power10':0,'currency':'USD','entity_scope':'ISSUER'}
ACCOUNTING={'ARY':'ANNUAL_FLOW_AND_PERIOD_END_BALANCES','ARQ':'DISCRETE_QUARTER_FLOW_AND_PERIOD_END_BALANCES'}
_BASE=None

def pincheck(p):
 b=Path(p['path']).read_bytes()
 if len(b)!=p['bytes']or hashlib.sha256(b).hexdigest()!=p['sha256']:raise ValueError('PUBLIC_CODE_METADATA_PIN_DRIFT:'+p['path'])

def public_preflight():
 global _BASE
 for p in json.loads((R/'input_manifest.json').read_text())['files']:pincheck(p)
 pincheck(S['base_entry']);pincheck(S['source_contract']);pincheck(S['adoption'])
 contract=json.loads(Path(S['source_contract']['path']).read_text());adopted=json.loads(Path(S['adoption']['path']).read_text())
 if adopted['status']!='CONTROLLER_AUTHORIZED_SEVEN_NATIVE_OPERATING_ROLE_CORRECTIONS_EXISTING_CACHE'or set(SPECS)!=set(adopted['source_ids']):raise ValueError('SIGNED_SEVEN_ADOPTION_MISMATCH')
 for entry in contract['sources']:
  spec=SPECS[entry['source_id']];delta=next(x for x in adopted['exact_deltas']if x['source_id']==entry['source_id'])
  if spec['source_entry']!=entry or spec['role_bindings']!=entry['role_bindings']or spec['source_delta']!=delta or spec['source_version']!=delta['source_version']or spec['project_version']!=delta['native_project_definition_version']:raise ValueError('EXACT_ADOPTED_ROLE_SEMANTICS_REQUIRED')
 if _BASE is None:
  sp=importlib.util.spec_from_file_location('_D32_accepted_D31_context',S['base_entry']['path']);_BASE=importlib.util.module_from_spec(sp);sys.modules[sp.name]=_BASE;sp.loader.exec_module(_BASE)
 return _BASE

def request(request_id,source_id,security_id,period_id,signal_at):
 s=SPECS[source_id]
 return dict(request_id=request_id,source_id=source_id,source_version=s['source_version'],project_version=s['project_version'],security_id=security_id,period_id=period_id,signal_at=signal_at,purpose='stage6_artificial_numeric_validation',roles={x['input']:x['effective_fields']for x in s['role_bindings']})

def preflight_call(call,meta,base):
 if set(call)!={'request_id','source_id','source_version','project_version','security_id','period_id','signal_at','purpose','roles'}:raise ValueError('EXACT_CALL_SCHEMA')
 if meta.get('origin')!='ARTIFICIAL'or call['purpose']!='stage6_artificial_numeric_validation':raise ValueError('ARTIFICIAL_PURPOSE_ONLY')
 if call['source_id']not in SPECS:raise ValueError('OUTSIDE_EXACT_SIGNED_SEVEN')
 s=SPECS[call['source_id']]
 if call['source_version']!=s['source_version']or call['project_version']!=s['project_version']:raise ValueError('SOURCE_OR_NATIVE_PROJECT_VERSION_MISMATCH')
 if call['roles']!={x['input']:x['effective_fields']for x in s['role_bindings']}:raise ValueError('EXACT_SIGNED_EFFECTIVE_FIELD_ROLE_REQUIRED')
 sid=call['security_id'];ident=meta.get('identities',{}).get(sid)
 if not isinstance(sid,str)or not sid.startswith('ARTIFICIAL:')or not ident:raise ValueError('UNKNOWN_ARTIFICIAL_ENTITY')
 if not isinstance(ident.get('issuer_id'),str)or not ident['issuer_id'].startswith('ARTIFICIAL:')or ident.get('currency')!='USD'or ident.get('entity_scope')!='ISSUER':raise ValueError('EXPLICIT_SAME_ISSUER_CURRENCY_REQUIRED')
 if meta.get('accounting_basis')!=ACCOUNTING:raise ValueError('ANNUAL_DISCRETE_QUARTER_BASIS_REQUIRED_NO_ART')
 for f in s['source_entry']['numeric_fields']:
  if meta.get('field_units',{}).get(f)!=UNIT:raise ValueError('FIELD_UNIT_SCALE_ENTITY_SCOPE:'+f)
 base.target_month(call['period_id']);clock=base.aware(call['signal_at'])
 if clock.year*12+clock.month-1<base.target_month(call['period_id']):raise ValueError('FUTURE_TARGET_PERIOD')
 return s

def rejected(call,reason):
 return dict(request_id=call.get('request_id'),source_id=call.get('source_id'),security_id=call.get('security_id'),period_id=call.get('period_id'),raw_exact=None,state='REJECTED',reason=reason,context_version=VERSION,latest_input_available_at=None,used=[],origin='ARTIFICIAL')

def calculate_batch(calls,meta,load_facts):
 """Check role/unit/entity metadata before invoking a caller-supplied artificial loader once.
 Rejected calls retain keys. Only valid call fields/identities enter the shared D31 context.
 """
 base=public_preflight();decisions=[];good=[];answers={};seen=set()
 for i,call in enumerate(calls):
  if not isinstance(call.get('request_id'),str)or not call['request_id']or call['request_id']in seen:raise ValueError('UNIQUE_REQUEST_ID_REQUIRED')
  seen.add(call['request_id'])
  try:spec=preflight_call(call,meta,base)
  except (ValueError,TypeError,KeyError)as exc:
   answers[i]=rejected(call,str(exc));decisions.append(dict(request_id=call['request_id'],allowed=False,reason=str(exc),before_loader=True));continue
  good.append((i,call,spec));decisions.append(dict(request_id=call['request_id'],allowed=True,exact_effective_roles=call['roles'],before_loader=True,adopted_role_map_sha256=S['adoption']['sha256']))
 receipt=dict(status='ARTIFICIAL_EXACT_ROLE_PORT_NOT_REAL_STAGE5_EXTENSION',preflight=decisions,payload_loader_calls=0,real_Stage5_called=False,original_REAL_scope_extended=False,paid_body_reads=0)
 if not good:return [answers[i]for i in range(len(calls))],receipt
 facts=load_facts();receipt['payload_loader_calls']=1
 if not isinstance(facts,list):raise ValueError('ARTIFICIAL_FACT_LIST_REQUIRED')
 # One shared fiscal instance per declared valid class/issuer; one asof cache per signal.
 grouped={}
 for item in good:grouped.setdefault(item[1]['security_id'],[]).append(item)
 prepared={}
 for sid,items in grouped.items():
  fields=sorted({f for _,_,spec in items for f in spec['source_entry']['numeric_fields']})
  local=[]
  try:
   for row in facts:
    if row['security_id']!=sid:continue
    projected=dict(row,values={f:row['values'][f]for f in fields},quality={f:row['quality'][f]for f in fields});local.append(projected)
   ident=meta['identities'][sid]
   shared=base.FiscalContext(local,identities={sid:ident},report_catalog=meta['report_catalog'],field_units={f:meta['field_units'][f]for f in fields},model_clocks=meta['model_clocks'])
   prepared[sid]=dict(rows=len(local),numeric_fields=fields)
  except (ValueError,TypeError,KeyError)as exc:
   for i,call,_ in items:answers[i]=rejected(call,'LOCAL_ARTIFICIAL_PAYLOAD_REJECTED:'+str(exc))
   continue
  for i,call,spec in items:
   period=call['period_id'];signal=base.aware(call['signal_at']);selected=shared.asof(sid,call['signal_at']);ctx,op=base.components(spec)
   value,state,reason,used,details=shared._jkp(spec,ctx,op,spec['source_entry'],selected,sid,base.target_month(period),signal)
   row=base.output(spec,sid,period,value,state,reason,used,details)
   row.update(request_id=call['request_id'],context_version=VERSION,shared_context_version=base.VERSION,role_delta_evidence=dict(adoption_sha256=S['adoption']['sha256'],role=spec['source_delta']['role'],effective_fields=spec['source_delta']['requested_actual_fields'],scope='ARTIFICIAL_OPERAND_SEMANTICS_ONLY'),entity_scope='EXPLICIT_ARTIFICIAL_ISSUER_AMOUNTS_NOT_PER_SHARE',issuer_id=meta['identities'][sid]['issuer_id'],unit_basis='DIMENSIONLESS_SAME_ISSUER_USD_NATIVE_SCALE0_NO_FX',input_field_units={f:meta['field_units'][f]for f in spec['source_entry']['numeric_fields']},accounting_basis=ACCOUNTING,actual_published_at=None,actual_available_at=None,real_Stage5_called=False)
   answers[i]=row
  prepared[sid]['asof_selections']=len(shared.selections)
 receipt.update(prepared=prepared,outputs=len(answers),all_request_keys_preserved=len(answers)==len(calls),dimension_policy=ACCOUNTING,role_semantics='OP=EBITDA+prepared_sourceNULL_RD0; OPEX=COR+OPEX; OPE=EBITDA-INTEXP; unchanged V20 pure operators')
 return [answers[i]for i in range(len(calls))],receipt
