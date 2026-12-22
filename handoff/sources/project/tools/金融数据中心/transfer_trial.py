"""Read historical input/output keys only. Never compute, release or replace a factor."""
import argparse,csv,gzip
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,read,guard,check,sha,external_output_lock
from governance import RULE,WORK,PLAN
from normalize import connect
from evidence import save_new
from transfer_evidence import OUT as TRACE,POLICY as BASE
from session_replay import CAL
from usage import collect,PURPOSES,TASKS,Q,LIB
from catalog import check_eligibility
SCRIPT=Path(__file__)
OUT=WORK/'转板历史输入影响'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='将转板领先的全部参考日期对照首批四项 528 份旧试算与旧候选范围。逐个检查已出数、已留空和未进入候选。',
    业务边界='只读。价格缺少不能据此断言因子值错误。没有候选也不等于不符合资格。不恢复计算。',
    输入='逐日转板证据、试算表及逐月自带摘要、四组候选键、真实窗口与递推种子。历史代码新旧变更另核。',
    判断规则='同号同一日精确匹配。ROC 只追溯实际当天与第十个先前交易日，动量只看旧表指定的十二个前置月末，NATR 分开上界和实际首缺，财报仅看资格同日，不由价格推断财报。收益标签未固定，单列。',
    范围='2015 至 2025 共 132 个月四项全部任务与全部历史证券。已登记转场可疑日期和三方线索独立统计。',
    输出='逐任务及原文件绑定、四组资格交集、价格窗口触及的状态与是否实际留空、后续收益未验。',
    核验依据='任务和试算逐份哈希。所有关键字段、行数与去重按全表验证，旧公式版本标签与重建资格键有差异时单列。',
    独立验收='独立从旧试算原表按日期反向复核。禁止从未确认的覆盖推算已受损数值。')
def version(lane,month):
    p={'fiscal':'JKP153%3Agp_at','month56':'JKP153%3Aret_12_1','price188':'TALIB%3A%3AROC','price77':'TALIB%3A%3ANATR'}[lane]
    folder={'fiscal':'月末v1','month56':'月末v1','price188':'模型时钟-v1','price77':'RESEARCH_SEED20140102_DAILY_v1' if month<'2018' else 'PROJECT_STATE_SEED20180102_DAILY_v1'}[lane]
    return LIB/'指标'/p/'研究试算'/folder
def freeze():
    groups,inputs=collect()
    check(sha(CAL)==inputs['calendar'] and groups==read(Q/'Q21_usage.json')['keys'],'候选范围变化')
    files={}
    for lane,items in groups.items():
        records={}
        for item in items:
            month=item['month']
            folder=version(lane,month)
            if folder not in records:
                report=read(folder/'汇总.json')
                check(report['strict_known_at_proven'] is False,'时点变化')
                records[folder]=(report['months'],sha(folder/'输入.json'),sha(folder/'汇总.json'))
            months,h,summary=records[folder]
            f=folder/(month+'.json')
            row=read(f)
            path=f.with_suffix('.parquet')
            check(row['binding']==h and row in months and Path(row['path'])==path and sha(path)==row['sha256']
                 and sum(row['counts'].values())==item['rows'],'旧试算绑定 '+lane+month)
            files[item['batch']]=dict(lane=lane,month=month,scope=item,output=row,receipt=sha(f),summary=summary)
        check(sum(len(v[0]) for v in records.values())==132,'旧回执月份')
    check(len(files)==528,'批次分母')
    return files
def run(batches):
    guard(OUT,6<<30)
    source=TRACE/str(batches)
    p=source/'逐日回查.json'
    doc=read(p)
    cfg=read(source/'范围.json')
    check(sha(source/'范围.json')==doc['binding'] and cfg['program']==sha(SCRIPT.with_name('transfer_evidence.py')) and
         cfg['snapshot']==V and cfg['version']==RULE and cfg['plan']==sha(PLAN) and all(sha(source/k)==h for k,h in doc['files'].items()),'线索')
    facts=read(source/'逐日.json')
    rows=[(x['security_id'],x['day'],x['state'],x['destination'],x['ticker']) for x in facts]
    files=freeze()
    print('冻结',len(files),len(rows),flush=True)
    area=OUT/str(batches);area.mkdir(parents=True,exist_ok=True)
    source_hash=save_new(area/'原试算定位.json',files)
    settings=dict(policy=POLICY,program=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),source=sha(p),calendar=sha(CAL),
        index=source_hash,tasks=sha(TASKS),scope=sha(Q/'Q21_usage.json'),matching=sha(SCRIPT.with_name('usage.py')))
    binding=save_new(area/'范围.json',settings)
    stats={};refs={}
    with connect() as db:
        q=db.execute
        db.execute('create temp table suspect(security_id varchar,day_ varchar,kind varchar,venue varchar,ticker varchar)')
        db.executemany('insert into suspect values(?,?,?,?,?)',rows)
        q("""create temp table cal as select session_date as d,lag(session_date,10) over(order by session_date) lag10,
             max(session_date) over (partition by session_date[:7]) last_d from read_csv(?,all_varchar=true)""",[str(CAL)])
        check(q('select count(*)=count(distinct (security_id,day_)) from suspect').fetchall()[0][0],'来源重合')
        for lane,purpose in PURPOSES.items():
            entries=[v for v in files.values() if v['lane']==lane]
            n=sum(e['scope']['rows'] for e in entries)
            for name,paths in [('legacy',[e['output']['path'] for e in entries]),('roster',[e['scope']['path'] for e in entries])]:
                db.read_parquet(paths,hive_partitioning=False).create_view(name,replace=True)
            core='security_id,observation_date,source_id,component,cutoff_utc'
            for name in ('legacy','roster'):
                cnt,distinct=q(f'select count(*),count(distinct(security_id,observation_date)) from {name}').fetchall()[0]
                check(cnt==distinct==n,'唯一范围 '+name)
            overlap,mismatch=q(f"""select count(*),countif(l.formula_version is distinct from r.formula_version)
                    from legacy l join roster r using({core})""").fetchall()[0]
            check(overlap==n,'键差异 '+lane+' '+str(n-overlap))
            versions=[list(v) for v in q(f"""select l.formula_version,r.formula_version,min(l.observation_date),max(l.observation_date),count(*)
               from legacy l join roster r using({core}) group by 1,2 order by 1,2""").fetchall()]
            check(sum(x[4] for x in versions if x[0]!=x[1])==mismatch,'公式范围')
            differences=[x for x in versions if x[0]!=x[1]]
            check(differences==([['RESEARCH_SEED20140102_DAILY_v1','PROJECT_STATE_SEED20180102_DAILY_v1',
                '2015-01-02','2017-12-29',1784230]] if lane=='price77' else []),'未识别的版本差异')
            if lane=='price77':
                check(q("""select count(*) from legacy where seed_date is distinct from if(observation_date<'2018-01-01','2014-01-02','2018-01-02')""").fetchall()[0][0]==0,'真实预热日')
            status='reason' if lane=='fiscal' else 'numerical_status'
            total=dict(q(f'select {status},count(*) from legacy group by 1').fetchall())
            expected=Counter()
            for e in entries:expected.update(e['output']['counts'])
            check(total==dict(expected),'状态数量 '+lane)
            roster=q(f"""select s.security_id,s.day_,s.ticker,s.kind,s.venue,l.{status},l.release_state
                        from suspect s join legacy l on s.security_id=l.security_id and s.day_=l.observation_date order by all""").fetchall()
            refs[lane+'-资格同日.json']=save_new(area/(lane+'-资格同日.json'),[list(a) for a in roster])
            result=dict(rows=n,counts=total,versions=versions,formula_differences=mismatch,eligibility_hits=len(roster),
                with_three_sources=sum(1 for a in roster if a[3]=='NASDAQ_REPORT_AND_BAR'),eligibility=check_eligibility(purpose))
            if lane=='price188':
                check(q("""select count(*) from legacy l left join cal on d=observation_date where d is null or lag10 is distinct from lag_day""").fetchall()[0][0]==0,'第十日')
                q("""create or replace temp table hits as select s.security_id,s.day_,s.ticker,s.kind,s.venue,l.observation_date,
                  l.numerical_status,if(s.day_=l.lag_day,'LAG','CURRENT') dep,
                  if(s.day_=l.lag_day,l.lag_close is null,l.current_close is null) blank,l.modeled_roc_pct is null output_blank
                  from suspect s join legacy l using(security_id) where s.day_ in (l.lag_day,l.observation_date)""")
            elif lane=='price77':
                q("""create or replace temp table hits as select s.security_id,s.day_,s.ticker,s.kind,s.venue,l.observation_date,
                   l.numerical_status,case when first_missing_day=s.day_ then 'FIRST_GAP' when first_missing_day<s.day_ then 'EARLIER_GAP'
                   else 'POSSIBLE_WINDOW' end dep,first_missing_day=s.day_ blank,l.modeled_natr_pct is null output_blank
                   from suspect s join legacy l using(security_id) where s.day_ between seed_date and observation_date""")
            elif lane=='month56':
                dates=[(e['month'],day,i+1) for e in entries for i,day in enumerate(e['output']['endpoint_dates'])]
                check(len(dates)==132*12 and all(len(set(e['output']['endpoint_dates']))==12 for e in entries),'窗口')
                q('create temp table ends(m varchar,dt varchar,i integer)')
                db.executemany('insert into ends values (?,?,?)',dates)
                check(q("""select count(*) from ends left join cal on d=dt where d is null or last_d<>dt or
                    datediff('month',dt::date,(m||'-01')::date)<>13-i""").fetchall()[0][0]==0,'端点')
                q("""create or replace temp table hits as select s.security_id,s.day_,s.ticker,s.kind,s.venue,l.observation_date,
                   l.numerical_status,'ENDPOINT' dep,l.closeadj[e.i] is null blank,l.modeled_return is null output_blank
                   from suspect s join ends e on e.dt=s.day_ join legacy l on l.security_id=s.security_id and l.observation_date[:7]=e.m""")
            if lane!='fiscal':
                metrics={}
                for label,where in [('all','true'),('three',"kind='NASDAQ_REPORT_AND_BAR'")]:
                    a,b,c,d,e=q(f"""select count(*),count(distinct (security_id,observation_date)),count(distinct security_id),
                        countif(blank),countif(not output_blank) from hits where {where}""").fetchall()[0]
                    metrics[label]=dict(pairs=a,observations=b,ids=c,first_gap_or_missing_endpoint=d or 0,nonblank_outputs=e or 0,
                        types=[list(v) for v in q(f'select dep,numerical_status,count(*) from hits where {where} group by 1,2 order by all').fetchall()])
                detail=q("""select * from hits where kind='NASDAQ_REPORT_AND_BAR' order by all""").fetchall()
                refs[lane+'-三方依赖.json']=save_new(area/(lane+'-三方依赖.json'),[list(r) for r in detail])
                result['dependencies']=metrics
            stats[purpose]=result
            print(purpose,n,mismatch,len(roster),result.get('dependencies',{}).get('three'),flush=True)
    stats['RETURN_LABELS']=dict(eligibility=check_eligibility('RETURN_LABELS'),dependency='NOT_ESTABLISHED')
    check(sha(SCRIPT)==settings['program'] and not any(z['eligibility']['eligible'] for z in stats.values()),'发布变化')
    f=area/'原试算影响.json'
    print(f,save_new(f,dict(binding=binding,stats=stats,files=refs,eligible=False)))
if __name__=='__main__':
    a=argparse.ArgumentParser()
    a.add_argument('batches',type=int,choices=(2,4))
    with external_output_lock(M/'转板试算影响.lock'):run(a.parse_args().batches)
