"""Fixed-quarter, class-aware security identifier observations from earlier-filed N-PORT reports."""
from pathlib import Path
from calendar import monthrange
from tempfile import TemporaryDirectory
import sys,csv
from center import M,V,guard,check,sha,read,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from nport_replay import OUT as READBACK,NP,evidence
from nport_links import POLICY as BASE
from holding_identity import valid
from form13_match import verify_master
from fund_identity_history import OUT as REF,RESULT,FINAL
from fund_holdings import BATCH,REPORT
SCRIPT=Path(__file__)
OUT=WORK/'基金持仓同类证券对照'/sha(SCRIPT)[:16]/READBACK.parent.name
POLICY=dict(BASE,目标='按季度比较仅使用代码与增加申报版本、时点、类别和双向唯一性后的差异。保留可定位的原始键。',
 范围='每个公开批次对应季末 D010 持仓全体及 D011。按类型区分普通股、基金和优先股。其余不尝试替代。',
 业务边界='代码和 CUSIP 仅是来源线索，同一披露链不算独立确证。不能用当季文件反推历史首次可用。N-PORT 被持有证券不继承申报人 CIK 或系列。',
 判断规则='报告日及申报日均严早于季度末，取上季末及以后，申报不早于报告。只看原申报、单一系列报告和完整有效编号。排除非份额、衍生工具、空代码及多解；按 EC/CORP、EC/RF、STIV/RF、EP/CORP 分开。按同类同季双向唯一，保留登记矛盾、来源数量及交易所未知。',
 容差='CUSIP 长度与校验位、代码大小写和类别严格一致。未对照名称或金额。两个来源或多数量并不授予正式身份。',
 输出='逐批报告时点检查、标识及类别、双向关系、基准多解数和全部持仓类别覆盖。')
def config(key):
    f=READBACK/(key+'.json')
    check(read(f)['binding']==evidence(key),'N-PORT 独立回读')
    check(sha(RESULT)=='34aa0567446db8474daecbe05d2e1236f0db7aa54febcbb496b6347da9969497'
     and sha(REPORT)=='a84c2b6df6118a3a3dd2afacf0de861369d43eef1b0fba1de0f2bc259285d18b'
     and sha(FINAL/'prior_only.parquet')==read(RESULT)['files']['prior_only.parquet']
     and sha(BATCH/'current_rows.parquet')==read(REPORT)['files']['current_rows.parquet'],'持仓日期')
    y=int(key[:4]);m=int(key[-1])*3
    def end(y,m):return f'{y:04}-{m:02}-{monthrange(y,m)[1]:02}'
    return dict(script=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,key=key,evidence=sha(f),
        first=end(y,m-3) if m>3 else end(y-1,12),day=end(y,m),holdings=sha(REPORT),history=sha(RESULT),eligible=False)
def build(db,folder,cfg):
    key=cfg['key'];day=cfg['day']
    q=db.execute
    check(verify_master(db)=='29e92f966543ed8e89d4d3298b225511aae42a9f6fe490c1db2331ffa5d42e45','主档')
    for t,path in [('symbol',NP/key/'标识.parquet'),('stmt',NP/key/'申报.parquet'),
                   ('pos',BATCH/'current_rows.parquet'),('risk',FINAL/'prior_only.parquet')]:
        db.read_parquet(str(path)).create_view(t)
    with (folder/'valid.csv').open('x',newline='') as f:
        out=csv.writer(f);out.writerow(['cusip'])
        for c, in q('select distinct cusip from symbol').fetchall():
            if valid(c) and c!='000000000':out.writerow([c])
    q('create temp table checks as select * from read_csv(?,header=true,all_varchar=true)',[str(folder/'valid.csv')])
    (folder/'valid.csv').unlink()
    q("""create temp table observed as with filings as (
         select *,count(*) over(partition by cik,series_id,report_day) versions from stmt where filed<?),
        base as (select s.*,f.cik,f.series_id,f.filed,f.report_day,f.versions,f.sub_type,c.cusip is not null valid_id,
         case when unit='NS' and derivative_cat='' then
            case when asset_cat='EC' and issuer_type='CORP' then 'SHR'
             when asset_cat in ('EC','STIV') and issuer_type='RF' then 'FND'
             when asset_cat='EP' and issuer_type='CORP' then 'PRF' end end securitytype
         from symbol s left join filings f using(accession_number) left join checks c using(cusip))
         select *,case when filed is null then 'LATE_OR_SAME_DAY'
             when report_day>filed or report_day<? then 'PERIOD'
             when sub_type<>'NPORT-P' or versions<>1 then 'VERSION'
             when not regexp_full_match(cik,'[0-9]{10}') or not regexp_full_match(series_id,'S[0-9]{9}') then 'REPORTER'
             when not regexp_full_match(ticker,'[A-Z][A-Z0-9.-]{0,12}') or ticker in ('N/A','NONE','NULL') or not valid_id then 'IDENTIFIER'
             when securitytype is null then 'CLASS' else 'CO_REPORTED' end state from base""",[day,cfg['first']])
    q("""create temp table pairs as with g as (select ticker,securitytype,cusip,count(*) n,
           count(distinct cik) reporters,count(distinct (cik,series_id)) sources,
           min(report_day) first_report,max(report_day) last_report,max(filed) latest_filing
           from observed where state='CO_REPORTED' group by 1,2,3),
         keys as (select *,count(*) over(partition by ticker,securitytype) n_ids,
             count(*) over(partition by cusip) n_symbols from g),
         primary_map as (select cusip,count(distinct ticker) aliases,min(ticker) code from cusip_index group by 1)
         select k.*,case when m.code is null then 'NO_MASTER' when m.aliases<>1 then 'MASTER_AMBIGUOUS'
           when m.code=k.ticker then 'MASTER_SAME' else 'MASTER_OTHER' end master
           from keys k left join primary_map m using(cusip)""")
    q("""create temp table review as with ids as (
          select ticker,securitytype,count(*) n_ids,sum(n) observations from pairs group by 1,2),
        weak as (select ticker,count(distinct cusip) possible from observed where valid_id and filed is not null group by 1)
        select p.date,p.ticker,p.securitytype,p.n,p.orphan,p.basis,r.risk,coalesce(w.possible,0) naive_ids,
         coalesce(h.n_ids,0) id_count,b.cusip,b.n_symbols,b.master,b.reporters,b.sources,
         case when h.n_ids is null then 'UNAVAILABLE' when h.n_ids>1 then 'MANY_IDS' when b.n_symbols>1 then 'REUSED_ID'
           when b.master in ('MASTER_AMBIGUOUS','MASTER_OTHER') then 'MASTER_RISK'
           when p.securitytype='FND' and r.risk<>'SINGLE_CLUE' then 'REGISTRATION_RISK'
           when b.reporters=1 then 'ONE_REGISTRANT' else 'MULTIPLE_REGISTRANTS' end hint
        from pos p join risk r using(date,ticker,securitytype,cutoff)
          left join weak w using(ticker) left join ids h using(ticker,securitytype)
          left join pairs b on p.ticker=b.ticker and p.securitytype=b.securitytype and b.n_ids=1
          where p.date=?""",[day])
    counts=q("""select count(*),count(distinct (ticker,securitytype)),count(distinct ticker),sum(n),
              sum(n) filter(where orphan),sum(n) filter(where naive_ids>1) from review""").fetchone()
    check(counts[0]==counts[1] and counts[0]>0 and counts[3]==q('select sum(n) from pos where date=?',[day]).fetchone()[0],'无扩行')
    statuses=dict(q('select state,count(*) from observed group by 1').fetchall())
    check(sum(statuses.values())==read(READBACK/(key+'.json'))['tested'],'标识全量')
    stats=[list(row) for row in q("""select orphan,securitytype,hint,count(*),sum(n) from review group by 1,2,3 order by 1,2,3""").fetchall()]
    result=[list(row) for row in q("""select orphan,securitytype,count(*),sum(n),countif(naive_ids>1),
           countif(hint in ('ONE_REGISTRANT','MULTIPLE_REGISTRANTS')),countif(hint='MULTIPLE_REGISTRANTS')
           from review where securitytype in ('SHR','FND','PRF') group by 1,2 order by 1,2""").fetchall()]
    for t,cols,sort in [('pairs','*','ticker,securitytype,cusip'),('review','*','ticker,securitytype'),
      ('observed','accession_number,holding_id,identifiers_id,state,securitytype','accession_number,holding_id,identifiers_id')]:
        f=folder/(t+'.parquet')
        q('copy (select '+cols+' from '+t+' order by '+sort+') to ? (format parquet,compression zstd)',[str(f)])
        check(q('select count(*) from read_parquet(?)',[str(f)]).fetchone()==q('select count(*) from '+t).fetchone(),'回查')
    return dict(rows=list(counts),statuses=statuses,quality=stats,selected=result)
def run(key):
    guard(OUT,4<<30)
    cfg=config(key)
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/(key+'.json'),cfg)
    final=OUT/key
    if not final.exists():
        with TemporaryDirectory(dir=OUT) as tmp,connect() as db:
            folder=Path(tmp)
            stats=build(db,folder,cfg)
            save_new(folder/'覆盖.json',dict(binding=mark,stats=stats,eligible=False,files={p.name:sha(p) for p in folder.glob('*.parquet')}))
            folder.rename(final)
    r=read(final/'覆盖.json')
    check(r['binding']==mark and all(sha(final/k)==v for k,v in r['files'].items()),'回读')
    print(key,sha(final/'覆盖.json'),r['stats']['statuses'],r['stats']['selected'],flush=True)
if __name__=='__main__':
    with external_output_lock(M/'基金持仓证券同类对照.lock'):
        for key in sys.argv[1:]:run(key)
