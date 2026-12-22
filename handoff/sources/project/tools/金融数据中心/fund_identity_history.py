"""Historical identity changes and a latest-directory negative control. Never chain issuers by ticker."""
from pathlib import Path
from collections import Counter,defaultdict
from tempfile import TemporaryDirectory
from center import M,V,check,guard,read,sha,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from fund_holdings import BATCH,REPORT,OUT as LINK,inputs,POLICY as BASE
from fund_holdings_replay import RESULT as REPLAY
SCRIPT=Path(__file__)
OUT=WORK/'基金身份变动与反例'/sha(SCRIPT)[:16]/REPLAY.parent.parent.name
FINAL=OUT/'历史线索'
RESULT=FINAL/'差异.json'
POLICY=dict(BASE,目标='比较历史观察与只使用最后版本的错误风险，检测同码异份额、同份额异码、缺期后重现及证券类别不一致。',
 判断规则='按日期单向累积当时及以前资料。多解时不选一条。向后观察、全期多份额和只看最后版本的反例独立保存。无后续记录不能证明连续。',
 业务边界='不把份额、系列或发行主体变更推成证券连续，也不把变化自动判为错误。份额线索只对明确的基金类别有效。',
 输入='已与监管来源双向核对的各年度观察及原包逐季持仓关系。',
 输出='各年度历史风险与持仓回查指针、当期最新名录反例、受影响数量及原始候选分组。时间顺序的查询不读取反例表。',
 独立验收='数据库按历史窗口计算，Python 按年流式复算并按每一日期、每一证券和类别重数。独立统计跨期多身份和反向异码。')
def calc(db,folder,cfg):
    q=db.execute
    for table in ['observations','current_rows']:
        db.read_parquet(str(BATCH/(table+'.parquet'))).create_view(table)
    q("""create temp table times as select observed,row_number() over(order by observed) seq
       from (select distinct observed from observations)""")
    q("""create temp table history as with part as (
        select *,count(distinct (cik,series_id,class_id)) over(partition by ticker order by seq range unbounded preceding) ids,
          count(distinct ticker) over(partition by class_id order by seq range unbounded preceding) aliases,
          count(distinct seq) over(partition by ticker order by seq range unbounded preceding) seen,
          min(seq) over(partition by ticker) first_seen
        from observations join times using(observed))
        select observed,ticker,count(*) choices,max(ids) identities,max(aliases) symbols,
          max(seq-first_seen+1-seen) missed_editions from part group by 1,2""")
    q("""create temp table prior_only as select c.date,c.ticker,c.securitytype,c.cutoff,
          h.identities,h.symbols,h.missed_editions,
          case when c.basis='ABSENT' then 'NO_CURRENT_DIRECTORY'
               when h.choices>1 then 'MULTIPLE_CURRENT'
               when c.securitytype<>'FND' then 'OTHER_INSTRUMENT'
               when c.basis not in ('BOTH_FORMATS','LAYOUT_VERIFIED') then 'SOURCE_CHECK'
               when h.identities>1 then 'MULTIPLE_IDENTITIES'
               when h.symbols>1 then 'CLASS_OTHER_TICKER'
               when h.missed_editions>0 then 'REAPPEARANCE'
               else 'SINGLE_CLUE' end risk
        from current_rows c left join history h on c.cutoff=h.observed and c.ticker=h.ticker""")
    q("""create temp table counterexample as with recent as (
          select ticker,count(*) nlast,min(class_id) cl,min(cik) cik,min(series_id) sid from observations
          where observed=(select max(observed) from observations) group by ticker),
          full_history as (select ticker,count(distinct (cik,series_id,class_id)) identity_count
          from current_rows where orphan and securitytype='FND' and basis in ('BOTH_FORMATS','LAYOUT_VERIFIED') group by ticker)
        select c.date,c.ticker,c.securitytype,f.identity_count,
        case when c.choices>1 or r.nlast>1 then 'MULTIPLE'
             when r.nlast is null then if(c.choices=0,'ABSENT_BOTH','PRIOR_ONLY')
             when c.choices=0 then 'LATEST_ONLY'
             when (r.cik,r.sid,r.cl)=(c.cik,c.series_id,c.class_id) then 'SAME_IDS' else 'DIFFERENT_IDS' end hypothetical
        from current_rows c left join recent r on r.ticker=c.ticker left join full_history f on f.ticker=c.ticker
          and c.orphan and c.securitytype='FND' and c.basis in ('BOTH_FORMATS','LAYOUT_VERIFIED')""")
    check(q("""select count(*),count(distinct (date,ticker,securitytype)),countif(date<=cutoff)
         from prior_only""").fetchone()==(1238684,1238684,0),'未来时点或重复')
    for table,order in [('history','observed,ticker'),('prior_only','date,ticker,securitytype'),('counterexample','date,ticker,securitytype')]:
        q('copy (select * from '+table+' order by '+order+') to ? (format parquet,compression zstd)',[str(folder/(table+'.parquet'))])
    # Independent forward-only replay. No SQL windows or subsequent-year IDs are used here.
    ids=defaultdict(set);aliases=defaultdict(set);when=defaultdict(list)
    byclass=defaultdict(set);allkeys=defaultdict(set);summ=Counter();hist=Counter();recent={}
    for j,stamp in enumerate(sorted(cfg['by_year'].values())):
        now=defaultdict(list)
        for ticker,cik,sid,cl in q('select ticker,cik,series_id,class_id from observations where observed=?',[stamp]).fetchall():
            ids[ticker].add((cik,sid,cl));byclass[cl].add((cik,sid));aliases[cl].add(ticker)
            now[ticker].append(cl)
        expected={}
        for ticker,values in now.items():
            when[ticker].append(j)
            expected[ticker]=(len(values),len(ids[ticker]),max(len(aliases[x]) for x in values),j+1-when[ticker][0]-len(when[ticker]))
        reality={t:tuple(vals) for t,*vals in q('select * exclude(observed) from read_parquet(?) where observed=?',
              [str(folder/'history.parquet'),stamp]).fetchall()}
        check(expected==reality,'年度单向复核 '+stamp)
        recent=now
    check(all(len(v)==1 for v in byclass.values()),'份额编号对应了多个机构或系列')
    for t,cl in q("""select distinct ticker,class_id from current_rows where orphan and securitytype='FND'
         and basis in ('BOTH_FORMATS','LAYOUT_VERIFIED')""").fetchall():allkeys[t].add(cl)
    period=Counter();latest=Counter();earlier=Counter()
    for stamp in sorted(cfg['by_year'].values()):
        expected={t:tuple(vals) for t,*vals in q('select * exclude(observed) from read_parquet(?) where observed=?',
               [str(folder/'history.parquet'),stamp]).fetchall()}
        cur=q("""select c.date,c.ticker,c.securitytype,c.orphan,c.basis,c.n,c.choices,c.class_id,
                p.identities,p.symbols,p.missed_editions,p.risk,b.identity_count,b.hypothetical
                from current_rows c join read_parquet(?) p using(date,ticker,securitytype,cutoff)
                join read_parquet(?) b using(date,ticker,securitytype) where c.cutoff=?""",
                [str(folder/'prior_only.parquet'),str(folder/'counterexample.parquet'),stamp])
        while chunk:=cur.fetchmany(8192):
            for day,t,kind,orphan,basis,n,choices,cl,i,s,g,r,full,compare in chunk:
                check((choices,i,s,g)==expected.get(t,(0,None,None,None)),'历史身份')
                novel=recent.get(t,[])
                expected_last='MULTIPLE' if max(choices,len(novel))>1 else (
                  'LATEST_ONLY' if novel and not choices else 'ABSENT_BOTH' if not choices else
                  'PRIOR_ONLY' if not novel else 'SAME_IDS' if novel==[cl] else 'DIFFERENT_IDS')
                clue=basis in ('BOTH_FORMATS','LAYOUT_VERIFIED')
                if not choices:key='NO_CURRENT_DIRECTORY'
                elif choices>1:key='MULTIPLE_CURRENT'
                elif kind!='FND':key='OTHER_INSTRUMENT'
                elif not clue:key='SOURCE_CHECK'
                elif i!=1:key='MULTIPLE_IDENTITIES'
                elif s!=1:key='CLASS_OTHER_TICKER'
                elif g:key='REAPPEARANCE'
                else:key='SINGLE_CLUE'
                scope=orphan and kind=='FND'
                check(key==r and compare==expected_last and full==(len(allkeys[t]) if scope and clue else None),'分层或末版')
                period[day]+=n;summ['groups']+=1;summ['detail']+=n
                if scope:
                    hist[key]+=n
                    latest[compare]+=n
                    if day<max(cfg['by_year'].values()):earlier[compare]+=n
                    if full and full>1:summ['multiple_class_detail']+=n
    check(len(period)==54 and summ['groups']==1238684 and summ['detail']==83903949 and sum(hist.values())==116326,'持仓分母')
    return dict(counts=dict(summ),by_risk=dict(hist),latest_control=dict(latest),only_earlier=dict(earlier),
               reverse_aliases=sum(len(v)>1 for v in aliases.values()),multiclass_codes=sum(len(v)>1 for v in allkeys.values()))
def run():
    guard(OUT,6<<30)
    cfg=inputs()
    check(sha(REPLAY)=='74f5040a73f0de1eb993fa32b15a3303655e260c57f9960446946272bc9c5564' and
          read(REPLAY)['source']==sha(REPORT) and read(LINK/'规则.json')==cfg and read(REPORT)['binding']==sha(LINK/'规则.json')
          and all(sha(BATCH/n)==h for n,h in read(REPORT)['files'].items()),'全期复算来源')
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'规则.json',dict(script=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),source=sha(REPLAY),
         rule=POLICY,eligible=False))
    if not FINAL.exists():
        with TemporaryDirectory(dir=OUT) as tmp,connect() as db:
            folder=Path(tmp)
            stats=calc(db,folder,cfg)
            save_new(folder/RESULT.name,dict(binding=mark,stats=stats,eligible=False,corrected=0,
                     files={f.name:sha(f) for f in folder.glob('*.parquet')}))
            folder.rename(FINAL)
    r=read(RESULT)
    check(r['binding']==mark and all(sha(FINAL/f)==h for f,h in r['files'].items()),'回读')
    print(RESULT,sha(RESULT),r['stats'])
if __name__=='__main__':
    with external_output_lock(M/'基金身份变动核验.lock'):run()
