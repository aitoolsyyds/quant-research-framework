"""Reuse D's accepted REAL adapter and its declared growth36 function only."""
from pathlib import Path
from datetime import date,datetime
from decimal import Decimal
from fractions import Fraction
import ast,calendar,json,sys,pandas as pd

def native_cache(frame,refs,*,NUM,BOARD,RUN,module):
 root=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(root/'security_master_native.csv',dtype=str,keep_default_na=False);sessions=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').rename(columns={'close':'close_at'});notices=pd.read_csv(root/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);overlay=json.loads((root/'KHC_Assets_original_correction_overlay.json').read_text());index=pd.read_csv(RUN/'阶段5顺序数据验收/D_财报持仓/financial_ticker_coverage.csv',dtype=str,keep_default_na=False)
 native=module('_asset_native_cache',NUM/'D_财报真实适配_v2/real_run_v1/native_cache.py').NativeCache(frame,master,sessions,notices,overlay,index,refs);return native,master

def calculate(g,c,routes,*,module,read_parquet,read_json,row,checked,NUM,BOARD,RUN,PROOFS):
 frame=read_parquet(g['packet']).to_pandas()
 for f in ['date','reportperiod','lastupdated']:frame[f]=frame[f].map(lambda v:pd.Timestamp(v).date().isoformat()if pd.notna(v)else'')
 frame['assets']=frame.assets.map(lambda v:str(v)if v is not None else'');refs={int(x['parquet_physical_ordinal']):x for x in read_json(g['source_refs'])};native,master=native_cache(frame,refs,NUM=NUM,BOARD=BOARD,RUN=RUN,module=module);out=[]
 if g['asset_style']=='first2':
  op=module('_existing_D_REAL_asset',checked(g['operator']));requests=read_json(g['requests']);reader=module('_asset_current_S5',RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py').Stage5Reader()
  for rt in routes:
   selected=[x for x in requests if x['source_id']==rt['_sid']];assert len(selected)==3
   for args in selected:
    args=dict(args);args['window']=op.C.Window(**args['window']);args['role_bindings']=tuple(op.C.RoleBinding(**{**x,'fields':tuple(x['fields'])})for x in args['role_bindings'])
    for k in ['security_ids','output_components','resource_budget']:args[k]=tuple(args[k])
    request=op.C.CalculationRequest(**args);calc=op.FinancialAdapter(native);answer=list(calc.calculate(request,reader=reader));assert len(answer)==1;x=answer[0]
    ev=calc.evidence[x.evidence_ref.split(':',1)[1]];PROOFS.append(dict(source_id=rt['_sid'],security_id=x.security_id,period_id=x.period_id,route_id=rt['route_id'],clock_semantics='legacy latest_input is native max; source author model is separately guarded',max_native_available_at=x.latest_input_available_at,effective_native_and_model_available_at=ev['effective_available_at'],signal_available_at=x.signal_available_at))
    cfg=dict(version='D_REAL_ASSET_REGISTERED_ADAPTER',period=x.period_id,score_at=x.signal_available_at,availability_basis='LEGACY_NATIVE_MAX_WITH_SEPARATE_APPROVED_MODEL_GUARD',availability_model_id=x.availability_model_id);out.append(row(rt,cfg,x.security_id,x.raw_value,x.value_status,x.reason_codes,x.latest_input_available_at,component=x.component_id,unit=x.unit_basis))
  return out
 # Load exactly D's pure function declaration, not its top-level writer/runner.
 path=checked(g['operator']);tree=ast.parse(path.read_text());node=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='growth');ns={};exec(compile(ast.Module(body=[node],type_ignores=[]),str(path),'exec'),ns);growth=ns['growth']
 month=lambda day:date.fromisoformat(day).year*12+date.fromisoformat(day).month-1;target=month(c['fixed_period'][:4]+'-'+c['fixed_period'][4:]+'-01');clock=datetime.fromisoformat(c['decision_at'])
 for pid in c['fixed_ids']:
  security='SHARADAR:'+str(pid);ident=master.loc[master.security_id.eq(security)];assert len(ident)==1;local=frame.loc[frame.ticker.eq(ident.ticker.iloc[0])];catalog={dim:sorted(set(local.loc[local.dimension.eq(dim),'reportperiod']))for dim in ['ARY','ARQ']};queries=[dict(request_id=dim+':'+end,security_id=security,dimension=dim,decision_at=clock.isoformat(),fields=['assets'],history_count=1,expected_reportperiod=end,expected_currency=ident.currency.iloc[0])for dim,ends in catalog.items()for end in ends];responses={x['request_id']:x for x in native.read(queries)['results']};branches={};used=[];models=[]
  for dim,ends in catalog.items():
   active=[end for end in ends if month(end)+4<=target<=month(end)+18]
   if not active:branches[dim]=dict(value=None,end=None);continue
   end=max(active);rm=month(end);current=responses[dim+':'+end]['records'];cur=current[0]if len(current)==1 else None;lagend=next((t for t in ends if month(t)==rm-36),None);old=responses[dim+':'+lagend]['records']if lagend else[];lag=old[0]if len(old)==1 else None
   used.extend(x for x in [cur,lag]if x);y,m=divmod(rm+4,12);models.append(datetime.fromisoformat(native.model_clock(date(y,m+1,calendar.monthrange(y,m+1)[1]).isoformat())));a=Fraction(Decimal(cur['value']))if cur and cur['status']=='valid_native_fact'else None;b=Fraction(Decimal(lag['value']))if lag and lag['status']=='valid_native_fact'else None;value,why=growth(a,b,rm-min(month(t)for t in ends)+1);branches[dim]=dict(value=value,end=end,reason=why)
  a,q=branches['ARY'],branches['ARQ'];chosen=q if a['value']is None or(q['value']is not None and q['end']is not None and a['end']is not None and q['end']>a['end'])else a;value=chosen['value'];native_times=[datetime.fromisoformat(x['available_at'])for x in used if x.get('available_at')];effective=max(native_times+models)if native_times or models else None
  if effective and effective>clock:value=None
  for rt in routes:
   PROOFS.append(dict(source_id=rt['_sid'],security_id=security,period_id=c['fixed_period'],route_id=rt['route_id'],clock_semantics='legacy latest_input is native max; source model max retained separately',max_native_available_at=max(native_times).isoformat()if native_times else None,max_source_model_available_at=max(models).isoformat()if models else None,effective_native_and_model_available_at=effective.isoformat()if effective else None,signal_available_at=c['decision_at']))
   out.append(row(rt,dict(version=c['version'],period=c['fixed_period'],score_at=c['decision_at'],availability_basis='LEGACY_NATIVE_MAX_WITH_SEPARATE_APPROVED_MODEL_GUARD'),security,value,'VALID_PROJECT_DIRECT_VALUE'if value is not None else'MISSING_OR_UNSUPPORTED_DIRECT_BRANCH',('AUTHOR_MODEL_MAX='+str(effective),'AT_X_FALLBACK_FX_ORIGINAL_PREPARATION_NOT_PROVED'),max(native_times)if native_times else None,component='asset_growth36',unit='dimensionless nativecurrency snapshot qualified; noFX'))
 return out
