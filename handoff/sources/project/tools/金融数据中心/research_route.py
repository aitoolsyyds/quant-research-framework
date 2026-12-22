"""Review changed-venue windows and produce a lossless union for the four existing input queues."""
from pathlib import Path
from collections import Counter,defaultdict
from tempfile import TemporaryDirectory
import re
from center import M,V,guard,sha,read,check,external_output_lock
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from research_venue import REPORT as VENUE,STATUS,RESULT,PANEL,AXIS,VERSION,POLICY as BASE
from research_panel import STOCKS
from event_history import tape
from event_tape import ROOT
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
FOLDER=OUT/'资格影响'
REPORT=FOLDER/'复核队列.json'
POLICY=dict(BASE,目标='按交易所事实验证时点纠偏，保留无报价、全零量、未知证券。原输入变化与旧资格冲突取并集。',
 输入='旧首批直接输入对照、两个交易所公告、原资格时钟、归档行情和报送、已核交易所变更链。',
 输出='旧键的复核队列及原原因掩码，附新增范围的独立疑点。对股票池变化涉及的全日和全月横截面另计。未运行排名。',
 判断规则='在旧输入掩码外另设资格问题。无旧键不挤入旧分母。转场与主档消失不得只看价格变化。公告和交易线索不证明原观察日可计算。',
 独立验收='交易日按决策日重连。证券、两条线、用途和原因全部双向核对。单列全零量和上市首日无前一交易日报价。',
 业务边界='SVA 为主档ADR角色，旧口径和成交状态待查。不可凭重复收盘价推定可成交。IMRSQ旧号与同代码公司分开。收益标签和持仓另案处理。')
def build():
    guard(OUT,4<<30)
    v=read(VENUE)
    check(sha(VENUE)=='6ff7bbdd5785fe1982ff0dfed8500ab2ca5fa33be021c3c25601d5299da2f9e3'
          and all(sha(Path(k))==h for k,h in v['source'].items()),'市场来源')
    ref={str(p):sha(p) for p in [VENUE,RESULT,AXIS,STOCKS]}
    paths=[]
    for y,h in read(RESULT)['parts'].items():
        f=PANEL/y/'输入状态.parquet';p=f.parent/'摘要.json'
        check(h==sha(p) and read(p)['file']==sha(f),'年度模型键');paths.append(str(f))
    ns=STATUS/'2025-01-01.json'
    check(sha(ns)=='1d56936fff1fa0f103f7f89743e552d6d9c7b7aaf4a11521a8e6a82148e503a0','市场原件')
    raw=read(ns);ev=[r for r in raw['records'] if r[3]=='FIGR' and r[5]=='Security Additions']
    row,=ev
    page=raw['pages'][row[0]-1];p=Path(page['file'])
    check(sha(p)==page['sha256'] and row[2]=='2025-09-11' and re.search(r'<td>2025-09-11</td>\s*<td>FIGR</td>\s*<td>[^<]+</td>\s*<td>Security Additions</td>',p.read_text()),'上市原件')
    rec,symbols=tape(row[2],'CNMS',[0])
    check(symbols['FIGR']['positive'],'当日同名报送')
    daily=ROOT/'CNMSshvol20250911.txt'
    for f in [ns,p,daily,daily.with_suffix('.json')]:ref[str(f)]=sha(f)
    stocks={p:h for p,h in read(STOCKS)['files'].items() if p in read(AXIS)['source'] or '/year=2026/' in p}
    check(len(stocks)==13 and all(sha(Path(k))==h for k,h in stocks.items()),'行情来源')
    ref.update(stocks)
    OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        q=db.execute
        db.read_parquet(paths,hive_partitioning=False).create_view('panel')
        records=v['observations']
        q("""create temp table shifts as select unnest(?) id,unnest(?) freq,unnest(?) d,unnest(?) asof_day,
             unnest(?) prior,unnest(?) why,unnest(?) before_venue,unnest(?) after_venue,unnest(?) reason""",list(map(list,zip(*records))))
        check(not q("""select 1 from shifts x left join panel p on p.id=x.id and p.d=x.d and p.monthly=(x.freq='month')
            where (p.id is not null) is distinct from coalesce(x.prior=1,false) or x.asof_day!=p.asof_day limit 1""").fetchall(),'旧键对照')
        q("""create temp table candidate as select * from shifts where reason='NEW_NASDAQ_CANDIDATE'""")
        q("""create temp table quotes as select ticker,date,volume::double volume,close from read_parquet(?,hive_partitioning=false)
             where ticker in ('SVA','IMRSQ','FIGR')""",[list(stocks)])
        q("""create temp table additional as with c as (select id,freq,d,asof_day,why,case id when 645208 then 'FIGR'
            when 190418 then 'SVA' when 108054 then 'IMRSQ' end ticker from candidate)
            select c.*,a.volume observed,b.volume decision,b.close decision_close from c
            left join quotes a on a.ticker=c.ticker and c.d=a.date left join quotes b on b.ticker=c.ticker and c.asof_day=b.date""")
        diagnosis=q("""select ticker,freq,count(*),min(asof_day),max(asof_day),countif(observed is null),countif(decision=0),
              countif(decision is null),count(distinct decision_close) from additional group by all order by 1,2""").fetchall()
        check(q("""select count(*),countif(ticker='FIGR' and observed is null and decision>0),
              countif(ticker='SVA' and decision=0 and decision_close='6.47'),countif(ticker='IMRSQ' and decision>0)
              from additional""").fetchone()==(1918,1,1808,109),'新增分类')
        q("""create temp table touched as select p.id,p.monthly,p.d,p.asof_day,p.a_change,p.b_change,
          s.reason as venue_hold from panel p left join shifts s on p.id=s.id and p.d=s.d and p.monthly=(s.freq='month')
          where a_change>0 or b_change>0 or s.reason is not null""")
        q("""create temp table queue as select id,d,asof_day,if(monthly,'MOM12_1','ROC10') purpose,a_change input_mask,venue_hold
          from touched where a_change>0 or venue_hold is not null union all
          select id,d,asof_day,if(monthly,'GP_AT','NATR14'),b_change,venue_hold from touched where b_change>0 or venue_hold is not null""")
        summary=q("""select purpose,count(*),countif(input_mask>0),count(venue_hold),countif(input_mask=0),
                  count(distinct asof_day) filter(where venue_hold is not null) from queue group by all order by 1""").fetchall()
        check(q("""select count(*),count(distinct (id,d,purpose)),countif(input_mask>0),countif(input_mask=0),
            countif(input_mask=0 and venue_hold='GM_MARKET_CONFLICT') from queue""").fetchone()==(133570,133570,127906,5664,5664),'队列并集')
        check(not q("""select 1 from shifts where prior=1 and reason not in ('GM_MARKET_CONFLICT','RECHECK_OLD_KEY') limit 1""").fetchall(),'误分')
        for name,table,sort in [('旧键待核','queue','purpose,id,d'),('新范围待核','additional','id,freq,d')]:
            f=Path(tmp)/(name+'.parquet')
            q(f'copy (select * from {table} order by {sort}) to ? (format parquet,compression zstd)',[str(f)])
            db.read_parquet(str(f)).create_view('reloaded',replace=True)
            for l,r in [('reloaded',table),(table,'reloaded')]:
                check(not q(f'select * from {l} except all select * from {r} limit 1').fetchall(),'双向重读')
        impact=q("""select monthly,count(*),count(distinct d),count(distinct id) from panel where (monthly,asof_day)
            in (select distinct freq='month',asof_day from shifts where reason='GM_MARKET_CONFLICT') group by all order by 1""").fetchall()
        check([r[1] for r in impact]==[7265747,346942],'横截面影响')
        doc=dict(program=sha(SCRIPT),snapshot=V,version=RULE,policy=POLICY,manual=VERSION,plan=sha(PLAN),source=ref,
            files={p.name:sha(p) for p in Path(tmp).glob('*.parquet')},applied=0,eligible=False,
            queue_columns=['purpose','union','direct','venue','increment','cross_sections'],queue=[list(r) for r in summary],
            revalidate_universe=[list(r) for r in impact],figr=dict(event=row,report=symbols['FIGR'],meta=rec['meta']),
            diagnostic_columns=['ticker','frequency','rows','first_decision','last_decision','no_obs','zero_decision','no_decision','distinct_close'],
            diagnostic=[list(r) for r in diagnosis],notes=['独立候选键按观察日和频率计一次，不与已有用途数直接相加。',
            '旧价格和财报保留，资格变动触发整期横截面复核。待核不等于数值错误。未批准和未执行正式计算。'])
        if not FOLDER.exists():
            save_new(Path(tmp)/REPORT.name,doc)
            Path(tmp).rename(FOLDER)
        check(read(REPORT)==doc and all(sha(FOLDER/n)==h for n,h in doc['files'].items()),'断点')
        print(REPORT,sha(REPORT),summary,diagnosis,impact)
if __name__=='__main__':
    with external_output_lock(M/'金融中心研究范围.lock'):build()
