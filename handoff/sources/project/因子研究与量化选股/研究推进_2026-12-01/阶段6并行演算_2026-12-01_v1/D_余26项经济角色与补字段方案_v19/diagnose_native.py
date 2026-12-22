"""Authorized raw-field identities, not OP/OPEX/COP proxy features."""
import collections,hashlib,json,os,resource,sys
from pathlib import Path
from fractions import Fraction as F
from dataclasses import asdict
from datetime import datetime,timezone
sys.dont_write_bytecode=True
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;BASE=P.parent;RUN=BASE.parent;STAGE=RUN/'阶段5顺序数据验收';EVENT=[]
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def event(name,**kw):EVENT.append({'order':len(EVENT)+1,'at_utc':datetime.now(timezone.utc).isoformat(),'event':name,**kw});write('guard_first_trace.json',EVENT)
def pin(f):
 f=Path(f);b=f.read_bytes();return {'path':str(f),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
if(P/'native_identity_results.json').exists():raise FileExistsError('no replay')
event('SCOPE_RAW_FINANCIAL_DATA_QA_NOT_FACTOR_OR_PROXY_VALUE')
sys.path.insert(0,str(STAGE/'A_阶段5统一入口收尾_v1'));from reader import Stage5Reader
reader=Stage5Reader();decision=reader.use_guard().facts_readonly()
if not decision.allowed:raise PermissionError('RAW_FACTS_QA_NOT_ALLOWED:'+decision.code)
event('ACTUAL_STAGE5_FACTS_READONLY_GUARD_ALLOWED',actual_guard=asdict(decision))
# Gate precedes both first paidcachehash and first decode; knownsource-rolechanges are notbypassed.
c=json.loads((BASE/'D_JKP流量比率算子_v10/batch_contract.json').read_text());event('CACHE_BINDING_HASH_START');assert pin(c['input_cache']['path'])['sha256']==c['input_cache']['sha256'];assert pin(c['quality_cache']['path'])['sha256']==c['quality_cache']['sha256'];fields=['ebitda','ebit','depamor','opinc','gp','opex','revenue','cor'];controls=['ticker','dimension','date','reportperiod','fiscalperiod'];qfields=fields+controls
contracts=reader.field_contracts('fundamentals',fields);event('FIRST_CACHE_DECODE_START',input_rows=108)
facts=pq.read_table(c['input_cache']['path'],columns=['parquet_physical_ordinal']+controls+fields).to_pylist();quality={r['parquet_physical_ordinal']:r for r in pq.read_table(c['quality_cache']['path'],columns=['parquet_physical_ordinal']+[n for f in qfields for n in [f,'domain__'+f]]).to_pylist()};assert len(facts)==108;event('CACHE_DECODE_COMPLETE',rows=108,original_source_reads=0)
identities={'GP_REVENUE_MINUS_COR':(['gp','revenue','cor'],lambda r:r['gp']-r['revenue']+r['cor']),'OPINC_GP_MINUS_OPEX':(['opinc','gp','opex'],lambda r:r['opinc']-r['gp']+r['opex']),'EBITDA_EBIT_PLUS_DA':(['ebitda','ebit','depamor'],lambda r:r['ebitda']-r['ebit']-r['depamor']),'EBITDA_VS_OPERATING_INCOME_PLUS_DA':(['ebitda','opinc','depamor'],lambda r:r['ebitda']-r['opinc']-r['depamor'])};detail=[];summary=[]
for name,(needed,fn)in identities.items():
 group=collections.defaultdict(collections.Counter)
 for r in facts:
  q=quality[r['parquet_physical_ordinal']];bad=[f for f in needed+controls if q[f]!=0 or q['domain__'+f]!=0 or r[f]is None];dim=r['dimension'];group[dim]['rows']+=1
  if bad:group[dim]['not_evaluable']+=1;detail.append({'identity':name,'ordinal':r['parquet_physical_ordinal'],'dimension':dim,'state':'NOT_EVALUABLE_RETAINED','bad_or_null_fields':bad});continue
  values={f:F(r[f])for f in needed};residual=fn(values);group[dim]['evaluable']+=1;group[dim]['exact_zero'if residual==0 else'nonzero']+=1;detail.append({'identity':name,'ordinal':r['parquet_physical_ordinal'],'ticker':r['ticker'],'dimension':dim,'date':str(r['date']),'reportperiod':str(r['reportperiod']),'state':'EXACT_ARITHMETIC_QA','residual_rational':str(residual),'raw_values_rational':{f:str(v)for f,v in values.items()}})
 for dim,counts in group.items():summary.append({'identity':name,'dimension':dim,**counts})
rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;rss=rss if sys.platform=='darwin'else rss*1024;event('QA_COMPLETE_NO_FACTOR_VALUES',RSS_bytes=rss)
write('native_identity_results.json',{'status':'COMPLETE_NATIVE_COLUMN_RECONCILIATION_NOT_AUTHOR_EQUIVALENCE','summary':summary,'details':detail,'guard_before_hash_decode':True,'PID':os.getpid(),'RSS_bytes':rss,'cache_rows':108,'original_source_reads':0,'feature_values_computed':0,'proxy_feature_values_computed':0,'statements':['NativeproviderEBITDA/operatingincomecomparison israwidentityQA; notOP_xorOPEX_xmappingadoption.','NonzeroEBITDA-(OPINC+DA)showscolumnsnotinterchangeable; entirecausedecompositionnotcertified.','Rowswithmissingorqualityissue retainednotimputed; ARY/ARQ/ARTseparate, noconsecutiveTTMnewcalculation.']})
write('native_QA_bindings.json',{'cache':c['input_cache'],'quality':c['quality_cache'],'field_contracts':contracts,'active_guardfirst_policy':pin(BASE/'D_JKP长变化单季统计算子_v18/active_entry.json'),'guard_scope':'rawfinancialidentityQAauthorized; nooriginalfactor-rolepermissionupgrade','future_feature_role_adoption':'PENDING_ORIGINAL_MAPPING_DECISION','actual_guard':asdict(decision)})
print(json.dumps({'status':'RAW_QA_COMPLETE','PID':os.getpid(),'rows':108,'RSS':rss,'summary':summary,'new_factor_values':0},ensure_ascii=False))
