"""Bound availability using local receipts. Never convert a scheduled delivery into a historical arrival."""
import csv,gzip
from datetime import datetime,timezone,timedelta
from zoneinfo import ZoneInfo
from tempfile import TemporaryDirectory
from center import B,M,O,V,guard,check,read,sha,external_output_lock,Path
from governance import WORK,PLAN,RULE,SNAP
from evidence import acquisition,save_new
from normalize import connect
from research_panel import OUT as PANEL,RESULT,MASTER,VERSION,POLICY as BASE
from research_panel_check import PROOF
from research_span import CAL
from research_gp_packages import persist
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'批次到达与截止'
REPORT=DEST/'到达边界.json'
EAST=ZoneInfo('America/New_York')
UTC=timezone.utc
OLD=B/'download_manifest.json'
ROLES=('stocks','actions','tickers','fundamentals')
DOCS={k:'https://sharadar.com/docs/'+k for k in ROLES}
POLICY=dict(BASE,目标='复用本地下载完成回执，锁定同批齐备时刻。检验日频和月末旧模型的时间可行性和资格变动风险。',
 范围='两套14表全历史归档、528批原观察对应的日月模型键、日历及D007主代码和对手代码。无逐行回填。',
 输入='原始压缩包、实际下载完成回执、观察状态、股票代码线索及公司行动。当前公开交付表仅作情景，不能代替历史公告和到达时间。',
 判断规则='只在指定版本全部必要表均已校验并在截止之前完成接收时确认本机已有这些文件。旧记录不能前推。交易日按纽约时区，首末计划分别17:30和23:30，同日身份变动优先核查。',
 输出='日期级可行性、证券及判定日异常队列、整批和各表实际收齐边界。没有任何数据可用资格或交易授权。',
 业务边界='本机有文件不是逐字段首次可知。过去的到达缺口仍为未知。主档仅用于定位线索，事件生效日不等于首次公开日。不能拿当前时间表为过去背书。',
 核验依据='2026-12-16 对照官方四份公开网页 Delivery frequency。原网页未归档。按既有收件证据和原批次日历核查。',
 独立验收='从原始模型键独立核对时钟、提前收盘和夏令时，复验事件双向映射、缺表、时区、跨版本和迟到边界。',
 完成条件='完整日期、时间键、事件和分母可复核。无真实可得时点时禁止提升状态。')
def utc(s):
    t=datetime.fromisoformat(s)
    check(t.utcoffset() is not None,'缺时区')
    return t.astimezone(UTC)
def received(batch,receipts,required,cutoff):
    limit=utc(cutoff)
    names=set(required)
    check(batch and names and names<=set(receipts),'缺批次或必要表')
    for t in names:
        r=receipts[t]
        check(r['batch']==batch and r['table']==t and r['sha256'] and r['bytes']>0,'混版或身份不符')
    last=max(utc(receipts[t]['received']) for t in names)
    return dict(received_by_cutoff=last<=limit,complete_at=last.isoformat(),eligible=False)
def archives():
    proof=acquisition()['tables']
    check(sha(OLD)=='46e756ebf2ce2061e719b60b48fe272ee0b9412fca8ac1be1bf49d8c24910b63'
        and sha(SNAP)=='de4ea90636cb1d3717c1cb3974b8baf37c04bae82b46068d0abab7baa93558df','冻结')
    old=read(OLD);ver=old['snapshot'];source={};packs={ver:{},V:{}}
    def pin(p,h):
        guard(p);check(p.resolve().is_relative_to(O.parent) and sha(p)==h,'来源 '+p.name)
        source[str(p)]=h
    source[str(OLD)]=sha(OLD);source[str(SNAP)]=sha(SNAP)
    for r in old['tables']:
        k=r['table'];p=B/'raw'/(k+'.zip')
        check(r['status']=='DOWNLOADED' and r['history']=='full' and k not in packs[ver]
           and utc(r['requested_at'])<=utc(r['completed_at']) and p.stat().st_size==r['bytes'],'旧归档')
        pin(p,r['sha256'])
        packs[ver][k]=dict(batch=ver,table=k,sha256=r['sha256'],bytes=r['bytes'],received=r['completed_at'])
    for k,m in read(SNAP).items():
        p=Path(m['path']);meta=p.with_suffix('.json');r=read(meta)
        manifest=O/'02_标准化数据'/k/V/'manifest.json'
        pin(manifest,proof[k]['manifest']);saved=read(manifest)
        check(all(saved[key]==value for key,value in r.items()),'收件回执不同')
        source[str(meta)]=sha(meta)
        check(r['task']==m['id'] and r['version']==V and r['years']=='full' and r['table']==k and
              r['sha256']==proof[k]['sha256'] and p.stat().st_size==r['bytes'] and
              utc(r['fetched'])>utc(packs[ver][k]['received']),'本批到达')
        pin(p,r['sha256'])
        packs[V][k]=dict(batch=V,table=k,sha256=r['sha256'],bytes=r['bytes'],received=r['fetched'])
    check(len(proof)==14 and set(proof)==set(packs[ver])==set(packs[V]),'表清单')
    return source,packs
def prepare(db):
    pins={RESULT:'2b462a339b884218810fd600a77ac97887aa18280578a21bc96c3f6efec13262',
       PROOF:'a8443119d221acb24496b770c0fa94dd44cefcf4282f99cb722a06469a618ca4',
       MASTER:'2690def0a70b0affd344cb4b38f5f5eba40f577b3bfee41253ffc0ae95fb63db',
       CAL:'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'}
    a=O/'02_标准化数据/actions'/V/'manifest.json';pins[a]='d4184d8abd3130fde7c8c1819a6ce83362acc8c5a90cf829c20d91cef5f52254'
    paths=[]
    for year,h in read(RESULT)['parts'].items():
        f=PANEL/year/'摘要.json';p=f.parent/'输入状态.parquet'
        pins[f]=h;pins[p]=read(f)['file'];paths.append(str(p))
    for k,h in read(a)['files'].items():pins[Path(k)]=h
    check(all(sha(p)==h for p,h in pins.items()),'时间输入')
    for name,path in [('panel',paths),('master',str(MASTER)),('acts',list(read(a)['files']))]:
        db.read_parquet(path,hive_partitioning=False).create_view(name)
    return {str(p):h for p,h in pins.items()}
def schedule(db):
    with gzip.open(CAL,'rt') as f:cal={r['session_date']:r for r in csv.DictReader(f)}
    days=sorted(cal);end={d[:7]:d for d in days};months=sorted(end)
    def delivery(d,h):return datetime.fromisoformat(d).replace(tzinfo=EAST,hour=h,minute=30).astimezone(UTC)
    rows=[]
    q=db.execute
    for monthly,d,a,c,n in q("""select monthly,d,asof_day,cutoff_utc,count(*) from panel group by all order by 1,2""").fetchall():
        check(a==(d if monthly else days[days.index(d)+1]) and (not monthly or d==end[d[:7]]),'日期')
        cut=utc(c);close=utc(cal[a]['close'])
        check(cut-close==timedelta(seconds=1),'判定时刻')
        last=end[months[months.index(d[:7])-1]] if monthly else d
        secs=lambda t:int((t-cut).total_seconds())
        rows.append((monthly,d,a,c,n,last,secs(delivery(last,23)),secs(delivery(a,17)),secs(delivery(a,23)),
                     close.astimezone(EAST).hour<16))
    q("""create temp table sched(monthly boolean,d varchar,asof_day varchar,cutoff_utc varchar,n int,
        last_price_day varchar,price_last_offset int,same_first_offset int,same_last_offset int,early boolean)""")
    db.executemany("insert into sched values(?,?,?,?,?,?,?,?,?,?)",rows)
    stats=[list(x) for x in q("""select monthly,early,count(*),sum(n),max(price_last_offset),min(same_first_offset),
       max(same_last_offset) from sched group by all order by 1,2""").fetchall()]
    check(sum(x[3] for x in stats)==7612689 and all(x[4]<0<x[5] for x in stats),'时钟分组')
    return stats
def route(db):
    q=db.execute
    q("""create temp table moves as with legs as (
      select date d,ticker symbol,action,contraticker other,'direct' leg from acts union all
      select date,contraticker,action,ticker,'other' from acts where contraticker not in ('','N/A') and contraticker!=ticker)
      select distinct m.permaticker::int id,l.d asof_day,l.symbol,l.action,l.other,l.leg,
          case when action in ('split','adrratiosplit','dividend','spinoffdividend') then 'ADJUSTMENT'
          when action in ('relation','sicchangeto','sicchangefrom') then 'REFERENCE' else 'IDENTITY_REVIEW' end grp
      from legs l join master m on l.symbol=m.ticker and m.price_role='stocks'""")
    q("""create temp table focus as select p.id,p.d,p.monthly,p.asof_day,p.identity_hint,
          coalesce(r.id_change,false) id_change,coalesce(r.adjustment,false) adjustment,coalesce(r.other,false) other_event
       from panel p left join (select id,asof_day,bool_or(grp='IDENTITY_REVIEW') id_change,
         bool_or(grp='ADJUSTMENT') adjustment,bool_or(grp='REFERENCE') other from moves group by 1,2) r using(id,asof_day)
       where r.id is not null or p.identity_hint in ('NO_MASTER','VENUE_REVIEW','ISSUE','NO_INTERVAL','AFTER_LAST','BEFORE_FIRST')""")
    q('create temp table cited as select * from moves semi join focus using(id,asof_day)')
    check(q('select count(*),count(distinct (id,d,monthly)),count(known_from) from panel').fetchall()==[(7612689,7612689,0)],'主体限制')
    return [list(v) for v in q("""select monthly,count(*),count(distinct (id,d)),countif(id_change),
          countif(adjustment),countif(other_event),countif(identity_hint in ('NO_MASTER','VENUE_REVIEW'))
          from focus group by 1 order by 1""").fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(parents=True,exist_ok=True)
    source,packs=archives()
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        source.update(prepare(db));stats=schedule(db);counts=route(db)
        cut=db.execute('select max(cutoff_utc) from sched').fetchall()[0][0]
        limits={v:{k:received(v,pack,t,cut) for k,t in [('all',pack),('first',ROLES)]} for v,pack in packs.items()}
        check(not any(b['received_by_cutoff'] for r in limits.values() for b in r.values()),'超前')
        files=persist(db,Path(tmp),[('交易时钟','sched','monthly,d'),('同日线索','focus','monthly,d,id'),
                     ('事件回查','cited','id,asof_day,action,symbol,leg,other')])
        doc=dict(snapshot=V,manual=VERSION,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,source=source,policy=POLICY,
            urls=DOCS,files=files,batches=packs,limits=limits,latest_cutoff=cut,stats=stats,counts=counts,
            clocks=['monthly','early','sessions','observations','latest_price_offset','first_same_day_offset','last_same_day_offset'],
            focus=['monthly','keys','unique','identity','adjustment','reference','prior_hold'],eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'读回')
        print(REPORT,sha(REPORT),stats,counts)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
