"""Bound what actually arrived before hypothetical cutoffs. No inference from lastupdated."""
from receipt_inputs_v321 import *
import publication_cross as cross
from daily_indexes import check_file
from research_gp_replay import roster
from bisect import bisect_right
CODE=Path(__file__).resolve()
OUT=ROOT/('交付上界-'+sha(CODE)[:12])
RESULT=OUT/'核对.json'
def days(db,pins):
    f=ROOT/'覆盖-0c5fa3c2740ec330.json'
    bind(f,'28013032bb3af976911829fe475436b6e1692e68d39753760417b43caa3b20f3',pins)
    log=read(f)
    check(log['binding']==sha(PLAN) and all(state=='ARCHIVED' and k in log['files'] for state,k in log['days'].values()),'days')
    pins[str(Path(cross.__file__))]=sha(Path(cross.__file__))
    for k,h in log['files'].items():check(check_file(k)==h,'daily file')
    q=db.execute
    q('create temp view s as select adsh from req where false')
    q('create temp table old_items(edition varchar,pos integer,company varchar,form varchar,filed varchar,adsh varchar,owner0 varchar)')
    cross.index(db,log)
    cal=roster()[0]
    dates=sorted(cal)
    values=[]
    for d in log['days']:
        i=bisect_right(dates,d)
        values.extend((d,n,cal[dates[i+n-1]]) for n in [2,5,10])
    q('create temp table deadlines as select unnest(?) file_day,unnest(?) lag_n,unnest(?) deadline',[list(t) for t in zip(*values)])
def pairs(db,times):
    q=db.execute
    q("set timezone='America/New_York'")
    q("""create temp table filings as select r.*,r.filed file_day,r.period_day reportperiod,if(r.form='10-K','ARY','ARQ') dimension,
        case when r.clock_conflict or r.period_after_filed or r.received_from is null or r.repeats<>1 then 'CLOCK_REVIEW'
          when r.subjects<>1 then 'JOINT'
          when k.adsh is null then 'NO_EXACT_DAILY'
          when k.n<>1 or k.occurrences<>1 then 'MULTIPLE'
          when not k.original_day or k.modified<r.received_from then 'INDEX_VERSION_REVIEW'
          else 'DAY_MATCH' end date_state,k.pos,k.modified
        from req r left join keys0 k on r.adsh=k.adsh and r.cik=k.company and r.filed=k.edition
         and r.form=k.form and replace(r.filed,'-','')=k.filed""")
    for version in ['old','new']:
        q(f"""create temp table {version}_recent as select *,count(*) over(partition by cik,dimension,file_day,reportperiod) many
          from {version}_f where file_day between '2026-11-01' and '2026-12-11'""")
    q("""create temp table versions as select coalesce(o.sid,n.sid) sid,coalesce(o.cik,n.cik) cik,
        coalesce(o.file_day,n.file_day) file_day,coalesce(o.reportperiod,n.reportperiod) reportperiod,
        coalesce(o.dimension,n.dimension) dimension,o.code old_code,n.code new_code,
        o.exchange old_exchange,n.exchange new_exchange,o.category old_category,n.category new_category,
        o.currency old_currency,n.currency new_currency,o.many old_count,n.many new_count,
        o.gp old_gp,n.gp new_gp,o.assets old_assets,n.assets new_assets,o.lastupdated old_updated,n.lastupdated new_updated,
        o.fiscalperiod old_period,n.fiscalperiod new_period,
        case when o.code is null then 'NEW_ONLY' when n.code is null then 'OLD_ONLY'
          when (o.gp,o.assets,o.currency,o.fiscalperiod) is distinct from (n.gp,n.assets,n.currency,n.fiscalperiod) then 'INPUT_CHANGE'
          when o.code<>n.code then 'SYMBOL_CHANGE' when o.lastupdated<>n.lastupdated then 'METADATA_DATE_CHANGE'
          else 'SAME_INPUTS' end version_state
        from old_recent o full join new_recent n using(sid,cik,file_day,reportperiod,dimension)""")
    q("""create temp table joined as select row_number() over(order by file_day,cik,dimension,reportperiod,sid,adsh,old_code,new_code) row_id,
        *,case when adsh is null then 'NO_EXACT_FILING' when version_state is null then 'NO_EXACT_VENDOR'
          when sid is null or length(cik)<>10 or greatest(old_count,new_count)<>1 or count(*) over(partition by adsh,cik)<>1 then 'MAPPING_REVIEW'
          when date_state<>'DAY_MATCH' then date_state else 'EXACT' end link_state
        from filings full join versions using(cik,file_day,reportperiod,dimension)""")
    check(q("""select count(distinct (cik,adsh)) filter(adsh is not null),count(old_code),count(new_code)
        from joined""").fetchone()==(4531,3893,4190),'no loss or fan-out')
    q("""create temp table first_packet as select *,
        if(old_code is not null,'old','new') batch,coalesce(old_exchange,new_exchange) venue,coalesce(old_category,new_category) security_kind,
        if(old_code is not null,?::timestamptz,?::timestamptz) arrived,
        if(old_code is not null,old_gp,new_gp) gp,if(old_code is not null,old_assets,new_assets) assets,
        if(old_code is not null,old_updated,new_updated) last_update,
        if(old_code is not null,old_currency,new_currency) currency
        from joined where version_state is not null""",
        [max(times[v+'_tickers'],times[v+'_fundamentals']) for v in ('old','new')])
    q("""create temp table bounds as with a as (
       select p.*,d.lag_n,d.deadline,coalesce(venue='NASDAQ' and security_kind in
        ('Domestic Common Stock','Domestic Common Stock Primary Class','Domestic Common Stock Secondary Class',
         'Canadian Common Stock','Canadian Common Stock Primary Class','Canadian Common Stock Secondary Class'),false) nasdaq_hint,
       coalesce(currency='USD' and try_cast(gp as decimal(38,6)) is not null and try_cast(assets as decimal(38,6))>0,false) has_inputs
        from first_packet p join deadlines d using(file_day))
       select *,case when link_state<>'EXACT' then link_state
         when arrived<received_from or last_update>cast(arrived as date)::varchar or last_update<file_day
           or nullif(last_update,'') is null or reportperiod>file_day then 'DATE_REVIEW'
         when arrived<=deadline and modified<=deadline then 'OBSERVED_BY_DEADLINE'
         when deadline>(select max(arrived) from first_packet) then 'NOT_YET_OBSERVED'
         else 'TIME_UNRESOLVED' end timing,false eligible from a""")
    check(q("select count(*)=3*(select count(*) from versions) from bounds").fetchone()[0],'bounds')
def summarize(db,tmp):
    q=db.execute
    files=[('日清单定位','items'),('申报与收件并集','joined'),('交付时点','bounds')]
    for n,t in files:
        q(f"copy (select * from {t} order by all) to ? (format parquet,compression zstd)",[str(tmp/(n+'.parquet'))])
    results={}
    for k,stmt in [('registry','select date_state,count(*) from filings group by all order by 1'),
          ('link','select link_state,count(*) from joined group by all order by 1'),
          ('change','select version_state,count(*) from versions group by all order by 1'),
          ('timing',"""select dimension,lag_n,count(*),countif(link_state='EXACT'),countif(timing='OBSERVED_BY_DEADLINE'),
              countif(timing='OBSERVED_BY_DEADLINE' and has_inputs),countif(nasdaq_hint and has_inputs and link_state='EXACT'),
              countif(nasdaq_hint and has_inputs and timing='OBSERVED_BY_DEADLINE') from bounds group by all order by 1,2""")]:
        results[k]=[list(v) for v in q(stmt).fetchall()]
    csvfile(tmp/'收件上界.csv',['维度 交易日数 包内联合记录 精确对照 截止前见到 其中有美元毛利与正资产 Nasdaq普通股线索且有两项输入的精确对照 其中截止前见到'.split(),*results['timing']])
    q("""copy (select row_id,cik,adsh,file_day,reportperiod,dimension,sid,old_code,new_code,date_state,link_state,version_state
         from joined where link_state<>'EXACT' or version_state not in ('SAME_INPUTS','METADATA_DATE_CHANGE') order by row_id)
         to ? (format csv,header)""",[str(tmp/'差异索引.csv')])
    return results
def main():
    guard(ROOT,4<<30)
    with connect() as db,TemporaryDirectory(dir=ROOT) as t:
        tmp=Path(t)/'draft'
        tmp.mkdir()
        pins,times=archive(db)
        days(db,pins)
        pairs(db,times)
        stats=summarize(db,tmp)
        save(tmp,OUT,CODE,pins,times,stats,'财报包与配套主档收齐时刻只给出本机已有的上界。两次12月相同内容不重复计数。SEC登记与日清单同源。按申报日及日清单同时相符的记录比较，晚获取不认定供应商迟发。仅当次交付诊断，不证明原报金额和证券资格，不外推历史，不赋予B。')
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()

