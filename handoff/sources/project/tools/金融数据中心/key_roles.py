"""Reconcile the original ZIP exception index against normalized partitions, preserving unresolved identities."""
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
import sys
from center import M, guard, check, read, sha, external_output_lock
from governance import WORK, SNAP
from evidence import save_new, acquisition
from normalize import connect
from quote_check import checked_manifest
from key_origins import OUT as RAW, TABLES, POLICY as BASE, binding

SCRIPT=Path(__file__)
OUT=WORK/'主键缺口分类'/sha(SCRIPT)[:16]/RAW.name
POLICY=dict(BASE,目标='逐一核实主键占位与对方引用的用途，找出具体尚缺外部身份证据的行。',
 输入='原始行索引、冻结标准分区、D001 定义和 D002 主档、Q02 原验收。',
 输出='按原件行号关联的分类、关联依据、缺口计数、各分区覆盖。只为已核实不适用的占位字段记 C。',
 判断规则='按完整原键核对。单主体行动、变更描述、交易两方及历史代码角色分开。历史代码按同证券同日 from/to 配对。上市时的代码与后续行动链分开。持仓对同季实际汇总，指数对同日互换及自身添加移除记录。',
 核验依据='https://sharadar.com/docs/tickers 及 actions、holdings、holdings-ticker、metrics、sp500 说明，冻结原件及 actiontypes。没有主档不能直接推断漏下载。',
 异常分类='占位字段不适用 C。缺主档、真实生效日、另一主体或描述缺证 D。缺乏核验条件的部分不放行。',
 修复边界='不依据最新 ticker、同名或对方存在补主档。公司行动中 N/A 作为主证券仍然待核。C 仅限明确不需要的字段。',
 独立验收='对照原包逐行索引与标准分区，精确主键和原因位双向差集。独立从原包复盘角色与分组。',
 完成条件='范围和原件索引无缺失。每个分区按最弱项记录，任何未解代码、时点或关联保留原状态。')
SINGLE=('dividend','split','adrratiosplit','delisted','voluntarydelisting','regulatorydelisting','bankruptcyliquidation','spacmerger')
TEXT=('exchangefrom','exchangeto','namechangefrom','namechangeto','sicchangefrom','sicchangeto')
HIST=('tickerchangefrom','tickerchangeto','spacunitseparation')
LIST=('initiated','listed')
MUTUAL=('acquisitionby','acquisitionof','mergerfrom','mergerto','spinoff','spunofffrom','relation')
CASH=('acquisitioncash','acquisitionelectcash')
REST=('acquisitionstock','acquisitionelectstock','spinoffdividend')
def ids(items):
    return '('+','.join("'"+x+"'" for x in items)+')'

def config():
    src=binding()
    check(src==read(RAW/'任务.json'),'原始位置版本')
    master=acquisition()['tables']
    files={t:checked_manifest(t,master) for t in (*TABLES,'descriptions','tickers','stocks','funds')}
    refs={}
    for t in TABLES:
        p=RAW/t/'范围.json'
        r=read(p)
        check(r['binding']==sha(RAW/'任务.json') and r['file']==sha(p.parent/'原始位置.parquet')
              and r['rows']==master[t]['rows'] and
              {j['input']:j['expected_sha256'] for j in src['jobs'].values() if j['dataset']==t}==files[t],'文件 '+t)
        refs[t]=sha(p)
    return dict(program=sha(SCRIPT),rule=POLICY,origin=sha(RAW/'任务.json'),refs=refs,files=files,
                snapshot=src['snapshot'],version=src['version'],plan=src['plan'],eligible=False)

def initialize(db,cfg):
    for t,n in cfg['files'].items():
        db.read_parquet(list(n),hive_partitioning=False).create_view(t)
    q=db.execute
    q("""create temp table sec as select distinct ticker,permaticker from tickers
        where "table" in ('stocks','funds','fundamentals','insiders')""")
    check(q('select count(*)=count(distinct ticker) and count(*)=count(distinct permaticker) from sec').fetchall()==[(True,)],'主档')
    kinds=set(SINGLE+TEXT+HIST+LIST+MUTUAL+CASH+REST)
    check(kinds=={a for a, in q('select distinct action from actions').fetchall()},'行动类型')
    definitions=dict(q("""select indicator,description from descriptions where "table"='actiontypes'""").fetchall())
    check(all(definitions[k] for k in kinds) and 'prior unit ticker' in definitions['spacunitseparation']
          and 'prior trading venue' in definitions['exchangefrom'] and 'contraname' in definitions['namechangeto']
          and all('N/A' in definitions[k] for k in CASH),'说明发生变化')
    q("""create temp table switches as
       select a.ticker,a.date,a.contraticker old_code,b.contraticker new_code
       from actions a join actions b using(ticker,date)
       where a.action='tickerchangefrom' and b.action='tickerchangeto'""")
    check(q("select count(*),count(distinct (ticker,date)) from switches").fetchall()==[(13310,13310)],'成对更名')
    q("""create temp table names as
       select ticker,count(distinct name) n_names,count(*) n_periods from holdings_ticker
       anti join sec using(ticker) group by ticker""")
    q("""create temp table index_life as
       select ticker,min(date) filter(action='added') start_day,max(date) filter(action='removed') end_day,
          countif(action='added') starts,countif(action='removed') ends_n,count(distinct name) names_n
       from sp500 anti join sec using(ticker) group by ticker""")

def index(db,t):
    q=db.execute
    keys=read(SNAP)[t]['pk']
    cols=','.join('s.'+k for k in keys)
    checks=' or '.join("s."+k+"='N/A'" for k in keys)
    contra=t in ('actions','sp500')
    peer="left join sec p on s.contraticker=p.ticker" if contra else ''
    extra="if(p.ticker is null and s.contraticker not in ('','N/A'),2,0)" if contra else "0"
    q(f"""create or replace temp table flagged as
        select {cols},if(m.ticker is null,1,0)+{extra}+if({checks},4,0) reason_mask
        from {t} s left join sec m on s.ticker=m.ticker {peer}
        where reason_mask<>0""")
    db.read_parquet(str(RAW/t/'原始位置.parquet')).create_view('raw_key',replace=True)
    join=','.join([*keys,'reason_mask'])
    check(q(f"""select count(*),countif(original_row is null or f.reason_mask is null)
        from raw_key full join flagged f using({join})""").fetchall()==[(read(RAW/t/'范围.json')['indexed'],0)],'独立双向核对 '+t)
    q('create or replace temp table target as select k.original_row,k.reason_mask,s.* from raw_key k join '+t+' s using('+','.join(keys)+')')
    db.execute('drop table flagged')

def actions(db):
    db.execute(f"""create or replace temp table results as
      with variants as (
        select a.original_row,count(*) n from target a join switches b on a.ticker=b.ticker
          and a.contraticker=b.old_code and a.date<=b.date where a.action in {ids(LIST)} group by 1),
      classified as (
        select a.original_row,a.date,a.action,a.reason_mask,
          case when a.action in {ids(SINGLE)} and a.contraticker='N/A' and a.contraname='N/A' then 'C_SINGLE'
            when a.action in {ids(TEXT)} and a.contraticker='N/A' and a.contraname not in ('','N/A') then 'C_ATTRIBUTE'
            when a.action in {ids(HIST+LIST)} and a.contraname='N/A' and a.contraticker not in ('','N/A') then 'C_SYMBOL'
            when a.action in {ids(CASH)} and a.contraticker='N/A' then 'PRIVATE_OR_OTHER'
            when a.reason_mask&4=0 then 'NO_MARKER'
            else 'MARKER_UNPROVED' end marker,
          case when a.ticker='N/A' then 'NO_PRIMARY_CODE' when a.reason_mask&1=1 then 'MISSING_PRIMARY'
            else 'PRIMARY_PRESENT' end primary_state,
          case when a.reason_mask&2=0 then 'NO_PEER_GAP'
            when a.action in {ids(HIST)} and b.ticker is not null and
              a.contraticker=if(a.action='tickerchangeto',b.new_code,b.old_code) then 'HISTORICAL_SYMBOL'
            when a.action in {ids(LIST)} and v.n=1 then 'ONE_LATER_SWITCH'
            when a.action in {ids(LIST)} and v.n>1 then 'SEVERAL_LATER_SWITCHES'
            when a.action in {ids(LIST+HIST)} then 'NO_SWITCH'
            else 'OTHER_PARTY' end peer_state
          from target a left join switches b on a.ticker=b.ticker and a.date=b.date
          left join variants v using(original_row))
      select *,case when reason_mask=4 and starts_with(marker,'C_') then 'C' else 'D' end risk
      from classified""")

def holdings(db,t):
    if t=='holdings':
        db.execute("""create or replace temp table results as
         select x.original_row,x.date,x.reason_mask,n.n_names,n.n_periods,x.securitytype,
           h.ticker is not null as in_summary, 'D' risk
         from target x left join holdings_ticker h using(ticker,date) left join names n using(ticker)""")
    else:
        db.execute("""create or replace temp table results as
         with detail as (select date,ticker,count(*) n_detail,count(distinct securitytype) types_seen
             from holdings semi join target using(ticker,date) group by 1,2)
         select x.original_row,x.date,x.reason_mask,n.n_names,n.n_periods,d.n_detail,d.types_seen,'D' risk
         from target x left join names n using(ticker) left join detail d using(ticker,date)""")

def constituents(db):
    db.execute("""create or replace temp table results as
      with roles as (
        select a.original_row,a.date,'ticker' side,a.ticker as code from target a where reason_mask&1=1
        union all select original_row,date,'contraticker',contraticker from target where reason_mask&2=2),
      proof as (select original_row,count(*) n_roles,countif(starts=1 and ends_n=1 and start_day<end_day and
              names_n=1 and date in (start_day,end_day)) life_matches from roles left join index_life on code=ticker group by 1),
      pairs as (select a.original_row,count(*) opposite from target a join sp500 b on
          a.date=b.date and a.ticker=b.contraticker and a.contraticker=b.ticker and a.name=b.contraname
          and a.contraname=b.name and a.action<>b.action and b.action in ('added','removed') group by 1)
      select a.original_row,a.date,a.action,a.reason_mask,p.n_roles,p.life_matches,
         coalesce(b.opposite,0) opposite,'D' risk from target a join proof p using(original_row)
         left join pairs b using(original_row)""")

def metrics(db):
    db.execute("""create or replace temp table results as
      with choices as (select t.original_row,count(distinct s.ticker) choices,min(s.ticker) other_symbol
       from target t join switches s on t.ticker=s.old_code and t.date<s.date group by 1),
      prices as (select ticker,date,close,volume from stocks semi join choices on ticker=other_symbol
                 union all select ticker,date,close,volume from funds semi join choices on ticker=other_symbol)
      select t.original_row,t.date,t.reason_mask,coalesce(c.choices,0) options_n,
          if(c.choices=1,c.other_symbol,null) possible_symbol,p.close quote_close,p.volume quote_volume,t.price,t.volume,'D' risk
      from target t left join choices c using(original_row)
      left join prices p on c.choices=1 and c.other_symbol=p.ticker and t.date=p.date""")

def execute(db,t,dest):
    index(db,t)
    if t=='actions': actions(db)
    elif t.startswith('holdings'): holdings(db,t)
    elif t=='metrics': metrics(db)
    else: constituents(db)
    q=db.execute
    n=read(RAW/t/'范围.json')['indexed']
    check(q('select count(*),count(distinct original_row),countif(risk not in (\'C\',\'D\')) from results').fetchall()==[(n,n,0)],'一行一次 '+t)
    path=dest/(t+'.parquet')
    q('copy (select * from results order by original_row) to ? (format parquet,compression zstd)',[str(path)])
    check(not q('select * from results except all select * from read_parquet(?) limit 1',[str(path)]).fetchall()
          and not q('select * from read_parquet(?) except all select * from results limit 1',[str(path)]).fetchall(),'明细回查')
    groups=tuple() if t in ('metrics','sp500') else ('year',)
    y="substr(date,1,4)" if groups else "'all'"
    parts={yr:dict(indexed=cnt,not_applicable=c,unresolved=d) for yr,cnt,c,d in
           q("select "+y+",count(*),countif(risk='C'),countif(risk='D') from results group by 1").fetchall()}
    counts=dict(q('select risk,count(*) from results group by 1').fetchall())
    if t=='actions':
        detail={k:dict(q('select '+k+',count(*) from results group by 1').fetchall()) for k in ('primary_state','peer_state','marker')}
    elif t=='sp500':
        detail=dict(zip(('roles','life','reciprocal'),q('select sum(n_roles),sum(life_matches),countif(opposite=1) from results').fetchall()[0]))
    elif t=='holdings':
        detail=dict(zip(('matched','multiple_names'),q('select countif(in_summary),countif(n_names>1) from results').fetchall()[0]))
    elif t=='holdings_ticker':
        detail=dict(zip(('detail','seen','multiple_names'),q('select sum(n_detail),countif(n_detail>0),countif(n_names>1) from results').fetchall()[0]))
    else:
        detail=[list(row) for row in q('select * from results order by original_row').fetchall()]
    return dict(parts=parts,risk=counts,detail=detail,digest=sha(path))

def run(tables):
    guard(OUT,8<<30)
    cfg=config()
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'规则.json',cfg)
    with connect() as db:
        initialize(db,cfg)
        for t in tables:
            check(t in TABLES,'数据表')
            folder=OUT/t
            if not folder.exists():
                with TemporaryDirectory(dir=OUT) as d:
                    tmp=Path(d)
                    stats=execute(db,t,tmp)
                    save_new(tmp/'诊断.json',dict(binding=mark,table=t,stats=stats,eligible=False))
                    tmp.rename(folder)
            r=read(folder/'诊断.json')
            check(r['binding']==mark and sha(folder/(t+'.parquet'))==r['stats']['digest'],'版本')
            print(t,r['stats']['risk'],r['stats']['detail'],flush=True)

if __name__=='__main__':
    with external_output_lock(M/'主键缺口分类.lock'):
        run(sys.argv[1:] or TABLES)
