import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from decimal import Decimal as D,localcontext
from dataclasses import asdict
import json,hashlib,importlib.util,time,resource,os
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def request(sid,version,basis,unit,clock,purpose='stage6_numeric_validation'):
    if sid!=C['source_id']or version!=C['version']:raise ValueError('SOURCE_VERSION_REJECT')
    if basis!=C['input_basis']or unit!=C['unit']:raise ValueError('BASIS_UNIT_REJECT')
    if clock!=C['score_at']or purpose!='stage6_numeric_validation':raise ValueError('TIME_PURPOSE_REJECT')
def count_mean(values):return sum(values,D(0))/len(values)if len(values)>=12 else None

def main():
    assert not(H/'started.json').exists(),'NO_BLIND_REPLAY'
    for n,b in json.loads((H/'READY.json').read_text())['core_files'].items():assert sha(H/n)==b['sha256']
    for p in C['sources']+list(C['parent_bindings'].values())+[C['parent_acceptance']]:assert sha(p['path'])==p['sha256']
    start=time.monotonic();put('started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')]});log=open(H/'run.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    request(C['source_id'],C['version'],C['input_basis'],C['unit'],C['score_at'])
    R=H.parents[3];e=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(e));s=importlib.util.spec_from_file_location('bidAskAliasS5',e/'reader.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);rd=m.Stage5Reader();assert rd.guard_identity()==C['stage5_identity'];g=rd.read_for_use(C['source_id'],C['source_role'],purpose='stage6_numeric_validation',**C['stage5_identity'],binding=C['binding'],stage5_approval=C['stage5_approval']);assert g.allowed;put('runtime_guard.json',{'before_real_parent_input_read':True,'actual':asdict(g),'does_not_clear_original_SAS_helper_hold':True})
    rows=json.loads(Path(C['parent_bindings']['raw_results.json']['path']).read_text());history=json.loads(Path(C['parent_bindings']['CS_history_comparisons.json']['path']).read_text());out=[];daily_proof=[]
    with localcontext()as ctx:
        ctx.prec=100
        root2=D(2).sqrt();const=D(3)-2*root2
        for pid in C['IDs']:
            old=next(r for r in rows if r['native_security_id']==pid and r['source_id']=='JKP153:bidaskhl_21d');hh=next(r['daily']for r in history if r['native_security_id']==pid);spreads=[]
            for r in hh:
                if not r['date'].startswith('2020-12'):continue
                B=r['beta'];G=r['gamma']
                if B is None or G is None:continue
                # Independent source-SAS mathematical expression over explicit projectHLstates.
                conv=lambda x:D.from_float(float(x))
                Ht,Lt,Hl,Ll,H2,L2=map(conv,[r['high_t'],r['low_t'],r['high_lag'],r['low_lag'],r['high_2d'],r['low_2d']])
                beta=(Ht/Lt).ln()**2+(Hl/Ll).ln()**2;gamma=(H2/L2).ln()**2
                alpha=((2*beta).sqrt()-beta.sqrt())/const-(gamma/const).sqrt();ex=alpha.exp();spread=max(2*(ex-1)/(1+ex),D(0));spreads.append(spread)
                assert abs(D.from_float(r['spread'])-spread)<=D('1e-12')+D('1e-10')*abs(spread)
                daily_proof.append({'native_security_id':pid,'date':r['date'],'parent_project_spread':r['spread'],'source_SAS_math100_on_project_HL':str(spread)})
            oracle=count_mean(spreads);assert len(spreads)==old['spread_count']==22 and oracle is not None;raw=old['raw'];assert abs(D.from_float(raw)-oracle)<=D('1e-12')+D('1e-10')*abs(oracle)
            out.append({'source_id':C['source_id'],'source_version':C['source_version'],'input_project_version':C['version'],'native_security_id':pid,'status':'VALID_SHARED_PROJECT_ALIAS','raw':raw,'source_SAS_math100_on_project_HL':str(oracle),'N1_nonnull_source_expression':len(spreads),'alias_of_source_id':'JKP153:bidaskhl_21d','alias_of_project_version':C['parent_project'],'original_source_pipeline_equal':False,'original_SAS_CIZ_and_precomputed_input_hold_retained':True,'score_at':C['score_at'],'published_at':None,'available_at':None,'direction':None,'score':None,'future_label':None});say({'stage':'ALIAS_CASE','id':pid,'raw':raw,'N1':len(spreads)})
    put('raw_results.json',out);put('daily_SAS_expression_math_proof.json',daily_proof);u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1024**3
    r={'status':'SCOPED_SHARED_PROJECT_ALIAS_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'cases':3,'valid':3,'new_quote_cache_decodes':0,'new_production_HL_calculations':0,'RSS_Darwin_bytes':u.ru_maxrss,'elapsed_seconds':time.monotonic()-start,'original_source_body_reads':0,'effects':0,'controller_signoff':None};put('run_result.json',r);say(r);log.close()
if __name__=='__main__':main()
