"""Rebuild membership intervals without inferring trade time, ticker continuity, or launch membership."""
from collections import Counter,defaultdict
import csv
from datetime import date
import io
from pathlib import Path
import re
import tempfile
import zipfile
from center import V,M,check,guard,read,sha,external_output_lock
from evidence import save_new,acquisition
from governance import WORK,SNAP,RULE,PLAN,QUEUE
from normalize import connect
from quote_check import checked_manifest

SCRIPT=Path(__file__)
OUT=WORK/'指数成分回放'/sha(SCRIPT)[:16]
BASE=OUT/'全量'
RULES={
'目标':'从加入和移除记录重建日粒度成分区间，检查季度名册和索引指向。',
'范围':'D013 全历史及每条记录，D002 股票候选、D007 代码变更和 D001 字段定义。仅作数据质量检查。',
'业务边界':'当前代码为供应商重标识。交易时刻、上市资格、永久证券连续性、原始公告和供应商首次可见均不得由快照反推。',
'输入':'冻结的原件、标准分区、字段和队列，及公开的指数提供商公告抽查。',
'输出':'逐行定位、加入日含当日移除日不含当日的区间、公告与配对、受影响日期、完整成分差集和身份候选。',
'判断规则':'每次变动独立按其日期处理。前一个快照之后至本次快照当日的事件推导本次集合。无首日依据的早期移除保留缺口。',
'核验依据':'D013 字段定义和原始 ZIP，同日替换和跨日替换的官方公告摘要独立抽查。历史公告原件、时点和许可另验。',
'容差':'完整键、字段、日期、名册与计数零偏差。不要求当前有恰好 500 只证券，不把多类股相加或任意删减。',
'异常分类':'未见加入、双重加入、缺同组替换、跨日替换、公告晚于生效、无时刻、缺主档、多代码及缺季度分列。',
'修复方法':'以当日公告、历史主档和公司行动逐例核实。更正有独立依据后重验区间、两侧成分和相关日期。',
'修复边界':'不补造早期起点，不把配对日期强制同步，不从当前名单反填历史，不按控制样例批改。',
'关联影响':'Q03、Q14、Q18、Q19、Q21、Q22 及用成分筛选的范围。只标记可能影响，不启动研究。',
'独立验收':'从供应商原件另行按事件正向回放和反向逆推全体快照，与数据库区间和例外交叉核对。错移一天为负控制。',
'失败恢复':'验证输入和程序哈希，临时目录原子落盘。缺原始依据时限制用途。变更保留旧版本。',
'完成条件':'逐行及全部相邻窗口核对并保留反例才部分登记。历史成分、身份、公告和许可未全面核实前无正式资格。',
'持续维护':'增量更新时复查上一窗口、有效区间、迟到公告、旧代码重写和全部关联用途。'}
CONTROLS=[
 dict(announcement='2020-12-11',added=['2020-12-21','TSLA'],removed=['2020-12-21','AIV'],
      source='https://www.spglobal.com/spdji/en/documents/indexnews/announcements/20201211-1277389/1277389_tes15aircaivspindnkn4.pdf'),
 dict(announcement='2024-09-24',added=['2024-09-30','AMTM'],removed=['2024-10-01','BBWI'],
      source='https://www.spglobal.com/spdji/en/documents/indexnews/announcements/20240924-1474558/1474558_jacobs56.pdf')]

def inputs(db):
    proof=acquisition()['tables']
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'queue')
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs=[r for r in csv.DictReader(f) if r['dataset']=='sp500' and r['parent'] in {'Q03','Q14','Q18','Q19','Q21','Q22'}]
    files={}
    for t in ('sp500','tickers','actions','descriptions'):
        files[t]=checked_manifest(t,proof)
        db.read_parquet(list(files[t]),hive_partitioning=False).create_view(t)
    check(len(jobs)==6 and all(files['sp500']=={r['input']:r['expected_sha256']} for r in jobs),'task inputs')
    data=read(SNAP)['sp500']
    fields=data['fields']
    check(data['pk']==['date','action','ticker'] and data['id']=='D013','key')
    description=dict(db.sql("""select indicator,description from descriptions where lower("table")='sp500'""").fetchall())
    check(set(description)==set(fields) and 'effective' in description['date'] and 'rewired' in description['ticker'],'definition')
    path=Path(data['path'])
    check(sha(path)==proof['sp500']['sha256'],'ZIP')
    with zipfile.ZipFile(path) as z,z.open(z.namelist()[0]) as f:
        rows=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)
        check(next(rows)==fields,'headers')
        raw=list(map(tuple,rows))
    check(len(raw)==proof['sp500']['rows']==len(set(r[:3] for r in raw)) and
          Counter(raw)==Counter(db.sql('select '+','.join(fields)+' from sp500').fetchall()),'source parity')
    check(len(RULES)==16,'policy')
    return dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),rules=RULES,definition=description,files=files,
          raw=proof['sp500'],tasks=[r['id'] for r in jobs],controls=CONTROLS,
          review='官方公告的成分变动表经公开页面人工抽查。第一份 PDF 直取返回 HTTP 403，停止取件。两份均未归档，不自动放行。')

def sql_tables(db):
    db.execute("""create temp table observed as
        with r as (select row_number() over(order by date,action,ticker) id,date,action,ticker,name,contraticker,contraname,note,
             try_cast(regexp_extract(note,'Announced ([0-9]{4}-[0-9]{2}-[0-9]{2})',1) as date) announced
             from sp500)
        select r.*, case when action not in ('added','removed') then 'SNAPSHOT'
              when announced is null then 'NO_DATE' when announced>date::date then 'LATE'
              when announced=date::date then 'SAME_DAY' else 'PRIOR' end as notice_state,
              case when action in ('historical','current') then 'SNAPSHOT' else 'EVENT' end kind from r""")
    db.execute("""create temp table transitions as
       with e as (select *,lag(action) over w previous,lead(date) over w next_date,
           lead(action) over w next_action,lead(id) over w next_id from observed where kind='EVENT'
           window w as (partition by ticker order by date))
       select a.*,b.id paired_id,b.date paired_date,
        case when a.contraticker='N/A' then 'UNPAIRED' when b.id is null then 'MISSING'
          when a.date=b.date then 'SAME' else 'DIFFERENT' end pairing,
        case when a.action=a.previous then 'BROKEN_SEQUENCE'
          when a.action='removed' and a.previous is null then 'UNKNOWN_START'
          when a.action='added' and a.next_action is null then 'RIGHT_CENSORED'
          else 'OBSERVED' end as bounds
       from e a left join e b on a.ticker=b.contraticker and b.ticker=a.contraticker and a.action<>b.action""")
    check(db.sql("""select count(*)=count(distinct id) and count(*)=count(distinct (ticker,date))
         and countif(bounds='BROKEN_SEQUENCE')=0 from transitions""").fetchall()==[(True,)],'event multiplicity')
    db.execute("""create temp table intervals as
       select ticker,id first_event,date start_inclusive,next_id last_event,next_date stop_exclusive,
          (select max(date) from observed where action='current') as observed_through,bounds
       from transitions where action='added'
       union all select ticker,null,null,id,date,(select max(date) from observed where action='current'),bounds
       from transitions where bounds='UNKNOWN_START'""")
    db.execute("""create temp table roster as select distinct date,action from observed where kind='SNAPSHOT'""")
    db.execute("""create temp table differences as
      with predicted as (select r.date,i.ticker from roster r cross join intervals i where i.start_inclusive<=r.date
           and (i.stop_exclusive is null or r.date<i.stop_exclusive)),
      actual as (select date,ticker from observed where kind='SNAPSHOT')
      select coalesce(p.date,a.date) as date,coalesce(p.ticker,a.ticker) as ticker,
       if(a.ticker is null,'ONLY_INTERVAL','ONLY_SNAPSHOT') reason
       from predicted p full join actual a using(date,ticker) where a.ticker is null or p.ticker is null""")
    db.execute("""create temp table alternate as
      with predicted as (select r.date,i.ticker from roster r cross join intervals i where i.start_inclusive<r.date
           and (i.stop_exclusive is null or r.date<=i.stop_exclusive)),
      actual as (select date,ticker from observed where kind='SNAPSHOT')
      select coalesce(p.date,a.date) as date,coalesce(p.ticker,a.ticker) as ticker,
       if(a.ticker is null,'ONLY_INTERVAL','ONLY_SNAPSHOT') reason
       from predicted p full join actual a using(date,ticker) where a.ticker is null or p.ticker is null""")
    db.execute("""create temp table dependency as select ticker,id,date as effective,action,
       next_date as next_change,paired_id,paired_date,
       least(date,paired_date) as first_affected,greatest(date,paired_date) as stop_exclusive,
       datediff('day',date::date,paired_date::date) as shift_days
       from transitions where pairing='DIFFERENT'""")
    db.execute("""create temp table labels as with aliases as (
       select ticker,date,max(contraticker) filter(action='tickerchangefrom') prior_name,
           max(contraticker) filter(action='tickerchangeto') next_name,
           countif(action='tickerchangefrom') num_from,countif(action='tickerchangeto') num_to
       from actions where action in ('tickerchangefrom','tickerchangeto') group by ticker,date)
       select o.id,o.ticker,o.action,o.date,o.notice_state,t.permaticker,t.category,t.secfilings,
           t.firstpricedate,t.lastpricedate,
           min(a.date) filter(a.date>o.date) as next_alias_change,
           arg_min(a.prior_name,a.date) filter(a.date>o.date) as alias_hint,
           countif(a.date=o.date) as change_same_date,
           countif(a.num_from<>1 or a.num_to<>1) as unclear_pairs,
           case when t.permaticker is null then 'NO_STOCK_ID'
             when o.date<t.firstpricedate or o.date>t.lastpricedate then 'OUTSIDE_PRICE_SPAN'
             else 'CURRENT_ID_ONLY' end as id_state,
           'VENDOR_TIME_UNKNOWN' as available_time,'D' as status
       from observed o left join tickers t on t.ticker=o.ticker and t."table"='stocks'
       left join aliases a on o.ticker=a.ticker group by all""")
    check(db.sql("""select count(*)=count(distinct id) and count(*)=(select count(*) from observed)
        and countif(status<>'D')=0 from labels""").fetchall()==[(True,)],'row linkage')
    return 'observed transitions intervals roster differences alternate dependency labels'.split()

def evaluate(db,folder):
    tables=sql_tables(db)
    for n in tables:
        path=folder/(n+'.parquet')
        db.execute('copy '+n+' to ? (format parquet,compression zstd)',[str(path)])
        db.read_parquet(str(path),hive_partitioning=False).create_view('reopened',replace=True)
        for x,y in [(n,'reopened'),('reopened',n)]:
            check(not db.sql('select * from '+x+' except all select * from '+y+' limit 1').fetchall(),'output '+n)
    counts={k:db.sql('select count(*) from '+k).fetchall()[0][0] for k in tables}
    for t,c in [('labels','id_state'),('observed','notice_state'),('observed','action'),
                ('transitions','pairing'),('intervals','bounds')]:
        counts[c]=dict(db.sql(f'select {c},count(*) from {t} group by 1').fetchall())
    counts['alt_dates']=db.sql('select count(distinct date) from alternate').fetchall()[0][0]
    matches=[]
    for sample in CONTROLS:
        for a,rev in [('added','removed'),('removed','added')]:
            day,ticker=sample[a]
            dt,other=sample[rev]
            res=db.execute('select id,announced::varchar,contraticker,paired_date from transitions where action=? and date=? and ticker=?',
                [a,day,ticker]).fetchall()
            check(len(res)==1 and res[0][1:]==(sample['announcement'],other,dt),'press control')
            matches.append(res[0][0])
    return dict(counts=counts,control_ids=matches,files={p.name:sha(p) for p in folder.glob('*.parquet')})

def run():
    guard(OUT,3<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db:
        cfg=inputs(db)
        rule=save_new(OUT/'规则.json',cfg)
        if not BASE.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as temp:
                info=evaluate(db,Path(temp))
                check(cfg['program']==sha(SCRIPT),'program')
                save_new(Path(temp)/'区间回放.json',dict(rule=rule,**info))
                Path(temp).rename(BASE)
        doc=read(BASE/'区间回放.json')
        check(doc['rule']==rule and all(sha(BASE/k)==v for k,v in doc['files'].items()),'readback')
        print(sha(BASE/'区间回放.json'),doc['counts'])
if __name__=='__main__':
    with external_output_lock(M/'指数成分回放.lock'):
        run()
