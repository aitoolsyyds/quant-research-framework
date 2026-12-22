"""Compare input text for the old and new trading-day grids, independently of output values."""
import csv,gzip,sys
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,V,read,check,guard,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from session_replay import CAL
from key_clock_price_check import OUT as PRIOR,config
from normalize import connect
from first_price_tape import OUT as TAPE,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'首批价格窗口逐日对照'/sha(SCRIPT)[:16]
POLICY=dict(BASE,
  目标='复核旧试算的所有 ROC、NATR 与月末动量所依赖的行情端点及预热时段。只查输入，不计算指标。',
  范围='2014 首个交易日起至 2025 年最后一个交易日，旧版 21052 个股票主档编号。新版本全部股票另核分母。资格未知不作剔除。',
  输入='两版已核报价与同版主档、会话日历、首报价缺口与已验逐年数据。价格按各版原始数字文本保留。',
  输出='每年按旧版永久编号和交易日保存逐位置位图、原日历与代码候选、版本增减或字段不同的精确行键。',
  判断规则='低位 1 为旧版有行，2 为新版有行。都有行时 4 为收盘文本变化，8 为最高最低任一变化，16 为总回报复权收盘变化。缺主档单列。版本不同仅标记潜在影响。',
  容差='文本精确比较，不判定不同文本一定为数值错误。每位置唯一，缺主档不能以同名证券代替。',
  独立验收='以压缩原包逐日复算有无，查实所有变化键。对历史试算独立比较依赖位置和缺值标签。保留无法独立确认的历史身份和时点。',
  失败恢复='逐年写入临时目录，核对行数、日期与摘要后原子转正。历史输入变化时新建版本。')

def bind(db):
    groups,_,c=config()
    previous=PRIOR/'原件对照.json'
    check(sha(previous)=='74b94c38eafb558a4d8004554db3bcc6fc530b8b9cfea2a8cece53ecdab96b24' and
          read(previous)['binding']==sha(PRIOR/'范围.json') and c==read(PRIOR/'范围.json'),'双版报价')
    master=groups['common']['security']
    check(sha(Path(master['resolved_path']))==master['observed_file_sha256'] and
          sha(CAL)==groups['meta']['calendar'],'证券和日历')
    with gzip.open(CAL,'rt') as f:
        days=[v['session_date'] for v in csv.DictReader(f) if '2014'<=v['session_date'][:4]<='2025']
    check(len(days)==3018 and days==sorted(set(days)) and days[0]=='2014-01-02' and days[1007]=='2018-01-02','窗口')
    db.read_csv(master['resolved_path'],all_varchar=True).create_view('base_master')
    db.read_parquet(list(c['files']['tickers']),hive_partitioning=False).create_view('current_master')
    db.read_parquet(c['price'],hive_partitioning=False).create_view('old_prices')
    db.read_parquet(list(c['files']['stocks']),hive_partitioning=False).create_view('new_prices')
    q=db.execute
    q("""create temp table mapping as select a.permaticker::integer id,a.ticker old_code,
         b.ticker new_code from base_master a left join current_master b on
         a.permaticker=b.permaticker and b."table"='stocks'""")
    items=[list(r) for r in q('select * from mapping order by id').fetchall()]
    check(len(items)==len(set(r[0] for r in items))==len(set(r[1] for r in items))==21052 and
          {r[1] for r in items if not r[2]}=={'TNT','GPWI','RSII'} and len({v[2] for v in items if v[2]})==21049,'双版映射')
    return dict(plan=sha(PLAN),snapshot=V,version=RULE,program=sha(SCRIPT),policy=POLICY,calendar=sha(CAL),days=days,
            previous=sha(previous),inputs=sha(PRIOR/'范围.json'),master=master['observed_file_sha256'],mapping=items,
            eligible=False,changed=0)

def build(db,folder,cfg,year):
    q=db.execute
    days=[d for d in cfg['days'] if d.startswith(year)]
    q('create or replace temp table cal(d varchar primary key,i smallint)')
    db.executemany('insert into cal values (?,?)',[(v,i) for i,v in enumerate(days)])
    stats={}
    for side in ('old','new'):
        q(f"""create or replace temp table {side}_year as select id,ticker,p.date d,i,high,low,close,closeadj
            from {side}_prices p left join mapping m on m.{side}_code=p.ticker
            left join cal on p.date=cal.d where p.date between ? and ?""",[year+'-01-01',year+'-12-31'])
        n,dist,off,bad=q(f"""select count(*),count(distinct(ticker,d)),countif(i is null),
           countif(least(high::double,low::double,close::double,closeadj::double)<=0 or high is null or low is null
                    or close is null or closeadj is null or high::double<low::double)
            from {side}_year""").fetchall()[0]
        check(n==dist and not off and not bad,side+' 非交易日、重键或价格需单查 '+str((n,dist,off,bad)))
        extra=q(f'select ticker,count(*) from {side}_year where id is null group by 1 order by 1').fetchall()
        stats[side]=dict(total=n,unmapped=[list(r) for r in extra],mapped=n-sum(r[1] for r in extra))
    q("""create or replace temp table bits as
       select coalesce(a.id,b.id) id,coalesce(a.i,b.i) i,
       (case when a.id is null then 2 when b.id is null then 1 else 3+
        if(a.close<>b.close,4,0)+if(a.high<>b.high or a.low<>b.low,8,0)+if(a.closeadj<>b.closeadj,16,0) end)::utinyint flag
       from (select * from old_year where id is not null) a full join
            (select * from new_year where id is not null) b using(id,i)""")
    counts=q('select flag,count(*) from bits group by 1 order by 1').fetchall()
    for mask,k in ((1,'old'),(2,'new')):
        check(sum(n for v,n in counts if v&mask)==stats[k]['mapped'],'联结行数')
    by_id={sid:j*len(days) for j,(sid,*_) in enumerate(cfg['mapping'])}
    result=bytearray(len(by_id)*len(days))
    stream=q('select id,i,flag from bits')
    while batch:=stream.fetchmany(65536):
        for k,i,flag in batch:
            offset=by_id[k]+i
            if result[offset]:raise ValueError('证券交易日重复')
            result[offset]=flag
    check(all(result.count(v)==n for v,n in counts),'位图分母')
    blob=folder/'端点.bin'
    blob.write_bytes(result)
    check(blob.read_bytes()==result,'位图回读')
    return dict(sources=stats,flags=[list(v) for v in counts],file=sha(blob),n=len(days))

def run(years):
    guard(OUT,10<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    all_years=list(map(str,range(2014,2026)))
    refs={}
    with connect() as db:
        cfg=bind(db)
        key=save_new(OUT/'范围.json',cfg)
        for year in years or all_years:
            check(year in all_years,'年度')
            dest=OUT/year
            guard(dest,8<<30)
            if not dest.exists():
                with TemporaryDirectory(dir=OUT) as tmp:
                    folder=Path(tmp)
                    result=build(db,folder,cfg,year)
                    save_new(folder/'年度.json',dict(binding=key,year=year,**result))
                    folder.rename(dest)
            f=dest/'年度.json'
            info=read(f)
            check(info['binding']==key and info['year']==year and info['file']==sha(dest/'端点.bin'),'年度摘要')
            refs[year]=sha(f)
            print(year,info['flags'],flush=True)
    if set(refs)==set(all_years):
        check(sha(SCRIPT)==cfg['program'],'程序变化')
        print(OUT,save_new(OUT/'价格核对.json',dict(binding=key,parts=refs,eligible=False)))
if __name__=='__main__':
    with external_output_lock(M/'输入窗口复查.lock'):
        run(sys.argv[1:])
