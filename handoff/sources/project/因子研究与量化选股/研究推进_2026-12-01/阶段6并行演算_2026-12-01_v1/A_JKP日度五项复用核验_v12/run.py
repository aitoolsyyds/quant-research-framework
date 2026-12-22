"""Validate existing project results through frozen source expressions + independent math.
No new quote decode; price-high role remains blocked pending a specific adopted delta.
"""
import sys,os
sys.dont_write_bytecode=True
os.environ['POLARS_MAX_THREADS']='2'
from pathlib import Path
import json,hashlib,ast,importlib.util,time,resource,itertools
from fractions import Fraction as F
from decimal import Decimal,localcontext
from dataclasses import asdict
from datetime import datetime,timezone
H=Path(__file__).resolve().parent;P=H.parent;R=P.parents[1]
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def module(name,p):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def main():
 c=json.loads((H/'contract.json').read_text());rd=json.loads((H/'READY.json').read_text())
 for b in c['input_pins']+rd['core_files']:assert Path(b['path']).stat().st_size==b['bytes']and sha(b['path'])==b['sha256']
 assert not(H/'started.json').exists();t0=time.monotonic();log=(H/'run.log').open('x',buffering=1)
 def say(x):s=json.dumps(x,default=str);print(s,flush=True);log.write(s+'\n')
 put('started.json',{'pid':os.getpid(),'command':[sys.executable,str(H/'run.py')],'at_utc':datetime.now(timezone.utc)});say({'stage':'START','PID':os.getpid()})
 # Reuse installed/extracted benchmark runtime, no installation and no source/body scan.
 sys.path.insert(0,c['polars_runtime']);import polars as pl
 env={'pl':pl,'col':pl.col,'fl_none':lambda:pl.lit(None,dtype=pl.Float64),'RET_MIN_STD':1e-6,'CONSTANT_MAX_ZERO_FRAC':.9};tree=ast.parse(Path(c['source_aux']['path']).read_text());names=['_guard_constant','rvol','rmax','ami','prc_to_high','apply_group_filter']
 for n in tree.body:
  if isinstance(n,ast.FunctionDef)and n.name in names:exec(compile(ast.Module(body=[n],type_ignores=[]),c['source_aux']['path'],'exec'),env)
 put('source_runtime.json',{'polars_version':pl.__version__,'runtime':c['polars_runtime'],'source_functions':names,'source_AST_extraction_not_source_rewrite':True})
 sd=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(sd));reader=module('v12_stage5_reader',sd/'reader.py').Stage5Reader();ident=reader.guard_identity();guards=[]
 for sid,role,fields in c['stage5_uses']:
  d=reader.read_for_use(sid,role,purpose='stage6_numeric_validation',**ident,binding={'fields':fields},stage5_approval=c['stage5_approval']);assert d.allowed;guards.append(asdict(d))
 blocked=reader.check_use('JKP153:prc_highprc_252d','P_adj',purpose='stage6_numeric_validation',**ident,binding={'fields':['stocks.close']},stage5_approval=c['stage5_approval']);assert not blocked.allowed
 put('runtime_guards.json',{'before_derived_price_payload_decode':True,'allowed':guards,'prc_high_explicit_field_rejection':asdict(blocked)});say({'stage':'GUARDS_COMPLETE','four_IDs_allowed':True,'price_high_held':blocked.code})
 # Existing accepted wrappers keep exact FF family/purpose/clock; no numeric market substitution.
 mask=module('v12_ff_date',Path(c['old_contract']['bindings']['FF3_mask_wrapper']['path'])).FF3DateValidity();oldmask=json.loads(Path(c['FF3_mask_result']['path']).read_text());dates=[r['observation_date']for r in oldmask['rows']];mc=c['old_contract'];newmask=mask.lookup(dates,mc['score_at'],purpose=mc['mask_purpose'],route_id=mc['mask_route'],source_family='FF3');assert newmask['rows']==oldmask['rows'];put('FF3_mask_recheck.json',newmask)
 tg=module('v12_rf_time',Path(mc['bindings']['RF_time_gate']['path']));gt=tg.evaluate_time(dates,mc['score_at'],purpose=mc['RF_time_purpose'],route_id=mc['RF_time_route']);assert gt['status']=='ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY';put('RF_time_recheck.json',gt)
 lineage=json.loads(Path(c['lineage']['path']).read_text());old=json.loads(Path(c['old_results']['path']).read_text());rf=json.loads(Path(c['RF_values']['path']).read_text());out=[];checks=[]
 def var_pairwise(xs):
  n=len(xs);return sum(((a-b)**2 for a,b in itertools.combinations(xs,2)),F(0))/(n*(n-1))if n>=2 else None
 def dec(q):return Decimal(q.numerator)/Decimal(q.denominator)
 def good(rows):
  v=[F(r['ret'])for r in rows];return len(v)>1 and var_pairwise(v)>F(1e-6)**2 and sum(x==0 for x in v)*10<len(v)*9
 for security in lineage['securities']:
  pid=security['native_security_id'];deps={str(r['session_date'])[:10]:r for r in security['price_dependencies']};base=security['selected_base']
  for r in base:
   dep=deps[r['date']];assert dep['close']*dep['volume']==r['dolvol'] if r['dolvol']is not None else True
   assert r['price_splitadj']==dep['close'] and r['volume_splitadj']==dep['volume'];assert dep['published_at']is None and dep['available_at']is None
   assert r['ret_exc']==r['ret']-rf[r['date']]['rf_decimal'];rr=rf[r['date']];assert rr['source_month']==r['date'][:7].replace('-','');assert float(Decimal(rr['monthly_source_percent'])/100/21)==rr['rf_decimal']
   assert datetime.fromisoformat(dep['assumed_available_at'])<=datetime.fromisoformat(mc['score_at'])
  frames={key:[r for r in base if lo<=r['date'][:7]<=hi]for key,lo,hi in [('month','2020-12','2020-12'),('year','2020-01','2020-12'),('six','2020-07','2020-12')]}
  source={};ref={}
  for key,stat,sfx,minobs in [('month','rmax','_21d',15),('year','rvol','_252d',120),('six','ami','_126d',60)]:
   rows=frames[key];data=[{'id_int':pid,'group_number':0,'ret':r['ret'],'ret_exc':r['ret_exc'],'dolvol_d':r['dolvol']}for r in rows];df=pl.DataFrame(data,schema={'id_int':pl.Int64,'group_number':pl.Int64,'ret':pl.Float64,'ret_exc':pl.Float64,'dolvol_d':pl.Float64}).lazy();df=env['apply_group_filter'](df,stat,minobs);result=env[stat](df,sfx,minobs).collect().to_dicts();source.update({k:v for r in result for k,v in r.items()if k not in ['id_int','group_number']})
  source['rmax5_rvol_21d']=source.get('rmax5_21d')/source['rvol_252d']if source.get('rmax5_21d')is not None and source.get('rvol_252d')else None
  with localcontext()as ctx:
   ctx.prec=120;month=frames['month'];year=frames['year'];six=frames['six'];ref['rmax1_21d']=dec(max(F(r['ret'])for r in month))if len(month)>=15 and good(month)else None;ref['rmax5_21d']=dec(sum(sorted((F(r['ret'])for r in month),reverse=True)[:5],F(0))/5)if len(month)>=15 and good(month)else None
   vol=dec(var_pairwise([F(r['ret_exc'])for r in year])).sqrt()if len(year)>=120 and good(year)else None;ref['rmax5_rvol_21d']=ref['rmax5_21d']/vol if ref['rmax5_21d']is not None and vol else None
   d=[r for r in six if r['dolvol']is not None];nz=[r for r in d if r['dolvol']!=0];ref['ami_126d']=dec(sum((abs(F(r['ret']))/F(r['dolvol'])*1000000 for r in nz),F(0))/len(nz))if len(six)>=60 and len(d)>=60 and nz and good(six)else None
   for name in ['rmax1_21d','rmax5_21d','rmax5_rvol_21d','ami_126d']:
    prior=next(r for r in old if r['native_security_id']==pid and r['source_id']=='JKP153:'+name);sv=source.get(name);answer=ref[name];oldval=prior['raw'];assert (sv is None)==(answer is None)==(oldval is None)
    if sv is not None:assert abs(Decimal(sv)-answer)<=Decimal('1e-12')+Decimal('1e-10')*abs(answer);assert abs(Decimal(oldval)-answer)<=Decimal('1e-12')+Decimal('1e-10')*abs(answer)
    out.append({'source_id':'JKP153:'+name,'project_version':mc['version'],'native_security_id':pid,'old_frozen_raw':oldval,'fixed_source_expression_raw':sv,'independent_pairwise_Fraction_Decimal120':str(answer)if answer is not None else None,'status':'VALIDATED_PROJECT_CASE'if sv is not None else'RETAINED_INSUFFICIENT_OR_CONSTANT_NULL','source_equivalence':False,'score_at':mc['score_at'],'input_basis':'same_snapshot_splitclose_volume_and_closeadj_index'})
  checks.append({'native_security_id':pid,'selected_base_rows':len(base),'source_windows':{k:len(v)for k,v in frames.items()},'same_split_basis_volume_identity_rows':len(base)});say({'stage':'ID_COMPLETE','id':pid,'windows':checks[-1]['source_windows']})
 put('four_IDs_source_and_independent_recheck.json',out);put('lineage_checks.json',checks)
 # prc_to_high artificial-only: no held real field is consumed for this formula.
 artificial=[]
 for name,prices,n in [('increasing',[float(i+1)for i in range(120)],120),('constant',[10.]*120,120),('below_min',[float(i+1)for i in range(119)],120)]:
  df=pl.DataFrame({'id_int':[1]*len(prices),'group_number':[0]*len(prices),'date':list(range(len(prices))),'prc_adj':prices}).lazy();res=env['prc_to_high'](df,'_252d',n).collect().to_dicts();got=res[0]['prc_highprc_252d']if res else None;expected=float(F(prices[-1])/max(map(F,prices)))if len(prices)>=n and min(prices)!=max(prices)else None;assert got==expected;artificial.append({'fixture':name,'source_result':got,'independent_exact':expected,'real_price_payload_used':False})
 # A split transforms price and volume inversely; nominal*splitvolume is a different unit.
 price=F(100);volume=F(1000);factor=F(4);assert(price/factor)*(volume*factor)==price*volume;assert price*(volume*factor)!=price*volume
 put('prc_high_artificial_and_split_unit_tests.json',{'price_high':artificial,'matched_split_basis_dollarvolume':str((price/factor)*(volume*factor)),'mismatched_nominal_times_splitvolume_rejected_by_contract':True})
 result={'actual_exit':0,'pid':os.getpid(),'four_ID_configurations':len(out),'finite':sum(r['status']=='VALIDATED_PROJECT_CASE'for r in out),'null_retained':sum(r['status']!='VALIDATED_PROJECT_CASE'for r in out),'prc_high_state':'HELD_ROLE_DELTA_NOT_ADOPTED_NO_REAL_COMPUTATION','source_price_cache_decodes':0,'original_table_reads':0,'small_lineage_payload_reads':1,'polars_version':pl.__version__,'elapsed_seconds':time.monotonic()-t0,'RSS_Darwin_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'controller_signoff':None};put('run_result.json',result);say({'stage':'COMPLETE',**result});log.close()
if __name__=='__main__':main()
