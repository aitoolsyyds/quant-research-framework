"""Bounded historical dependency lookup for pre-quote observations. Do not run any factors."""
import csv,gzip
from collections import Counter
from pathlib import Path
from center import M,V,guard,sha,read,check,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from session_replay import CAL
from normalize import connect
from listing_opening_check import OUT as DATA
from transfer_trial_check import OUT as TEST,states,POLICY as BASE
from transfer_trial import OUT as TRIAL
from transfer_evidence import OUT as PRE
SCRIPT=Path(__file__)
OUT=WORK/'新增证券旧试算影响'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='核实没有转板登记也有上市早期外部观察的证券。先按交易所产品说明和代码冲突隔离，再查旧试算同号同日。',
    范围='全部上市早期同码的正量有效日线的原始引用。单独检查单元证券、重码线索和已在转场证据中的重复日期。',
    业务边界='报价缺失和交易所实际新增可构成线索。实际活跃、复权、股票连续性、当日是否允许入池仍需复核。日表输入缺失不得倒推财报错误。',
    判断规则='读回旧端点和记录状态。分开直接当日、前十日、月末窗口、递归上界和财报资格。历史之外留为独立问题。交易报送另行复核。',
    独立验收='使用逐证券原始资格矩阵、逐日输出、既有转场交集和历史日历互核，可通过证据定位到原始试算行。')
def verify(root,receipt,script,digest):
    f=root/receipt
    doc=read(f)
    check(sha(f)==digest and all(sha(root/n)==h for n,h in doc['files'].items()),'来源')
    cfg=doc
    if 'binding' in doc:
        cfg=read(root/'范围.json')
        check(sha(root/'范围.json')==doc['binding'],'范围')
    check(cfg['program']==sha(SCRIPT.with_name(script+'.py')) and cfg['version']==RULE and cfg['plan']==sha(PLAN) and cfg['snapshot']==V,'版本')
    return sha(f)
def run():
    guard(OUT,4<<30)
    inputs={}
    inputs['product']=verify(DATA,'独立复核.json','listing_opening_check','7343b9b1a2813552fb26ac299816dd435e2b6671e4d0dc0365ad752941c07de8')
    inputs['historical']=verify(TEST/'2','独立核对.json','transfer_trial_check','18509f170993195a557c01318446e297436bce8a5df36f5a523d4b40c085ab65')
    inputs['index']=verify(TRIAL/'2','原试算影响.json','transfer_trial','c121ef59f3cc028b2b15fbc30e2af22a941d92105954ba4766e5ae7b30733cd6')
    inputs['previous']=verify(PRE/'2','逐日回查.json','transfer_evidence','395a893d94bcd3158f31ee7e19bb25ab95db3ee6527857c3c0dc87fa3606e6fe')
    old={(r['security_id'],r['day']) for r in read(PRE/'2/三方线索.json')}
    choices=[r for r in read(DATA/'实际行情对照.json') if r[5]]
    daily={(r[5],r[1]):r[0] for r in choices}
    check(len(choices)==len(daily) and old<=daily.keys(),'不重复')
    path=TRIAL/'2/原试算定位.json'
    check(sha(path)==read(TRIAL/'2/范围.json')['index'],'任务')
    files=read(path)
    with gzip.open(CAL,'rt') as f:days=[r['session_date'] for r in csv.DictReader(f)]
    matrix,elig=states(files,days,daily)
    items={(r[0],r[1]):r for r in elig}
    selected={(s,d) for s,d,_,flag,*_ in elig if flag==1}
    endpoints={v['month']:v['output']['endpoint_dates'] for v in files.values() if v['lane']=='month56'}
    last=set({d[:7]:d for d in days}.values())
    results=[];stats=Counter();signals=Counter()
    with connect() as db:
        for lane,table in [('price188','roc'),('price77','natr'),('month56','mom'),('fiscal','gp')]:
            paths=[]
            for v in files.values():
                if v['lane']!=lane:continue
                f=Path(v['output']['path'])
                check(sha(f)==v['output']['sha256'],'历史版本')
                paths.append(str(f))
            check(len(paths)==132,'历史月份')
            db.read_parquet(paths,hive_partitioning=False).create_view(table)
        for t,d,ref,kind,flags,s,requests in choices:
            key=s,d
            tag='COVERED_BY_TRANSFER' if key in old else 'ADDITIONAL_REVIEW'
            target=dict(ticker=t,day=d,event=ref,candidate=s,kind=kind,prior_scope=tag,eligible=False)
            if key not in items:
                check(d>='2026-01-01','历史未覆盖')
                target.update(result='OUTSIDE_TRIAL')
                stats['outside']+=1
                results.append(target)
                continue
            stats['inside']+=1
            stats[tag]+=1
            target.update(result='TRIAL_CHECKED',qualification=items[key])
            q=db.execute
            roc=q("""select observation_date,lag_day,numerical_status,current_close is null,lag_close is null,modeled_roc_pct is null
                  from roc where security_id=? and ? in (observation_date,lag_day) order by 1""",[s,d]).fetchall()
            check(any(z[0]==d for z in roc)==(key in selected),'候选资格')
            for obs,lag,reason,nc,nl,blank in roc:
                check(days[days.index(obs)-10]==lag and (nc if obs==d else nl) and blank and reason=='MISSING_REQUIRED_ENDPOINT','旧 ROC 端点')
                signals['roc_'+tag]+=1
            natr=q("""select numerical_status,count(*),countif(first_missing_day<?),countif(modeled_natr_pct is not null)
                from natr where security_id=? and ? between seed_date and observation_date group by 1 order by 1""",[d,s,d]).fetchall()
            signals['natr_window_pairs']+=sum(v[1] for v in natr)
            signals['natr_nonblank_pairs']+=sum(v[3] for v in natr)
            mo=q("""select observation_date,numerical_status,closeadj,modeled_return is null from mom
                 where security_id=? order by 1""",[s]).fetchall()
            affected=[]
            for obs,status,cl,blank in mo:
                dates=endpoints[obs[:7]]
                if d not in dates:continue
                check(d in last and cl[dates.index(d)] is None and blank,'月末输入')
                affected.append([obs,status,blank])
                signals['momentum_'+tag]+=1
            gp=q('select count(*) from gp where security_id=? and observation_date=?',[s,d]).fetchall()[0][0]
            signals['gp_same_day']+=gp
            target.update(roc=[list(v) for v in roc],natr_window=[list(v) for v in natr],momentum=affected,gp_roster=gp)
            results.append(target)
    check(signals['roc_COVERED_BY_TRANSFER']==len(read(TRIAL/'2/price188-三方依赖.json')) and
           len(results)==len(choices),'交集核验')
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),policy=POLICY,inputs=inputs,
        archive=sha(path),calendar=sha(CAL),matrix=matrix['source'])
    binding=save_new(OUT/'范围.json',cfg)
    digest=save_new(OUT/'逐日线索.json',results)
    f=OUT/'用途复核.json'
    print(f,save_new(f,dict(binding=binding,source=digest,stats=dict(stats),counts=dict(signals),eligible=False)),stats,signals)
if __name__=='__main__':
    with external_output_lock(M/'新增历史影响.lock'):run()
