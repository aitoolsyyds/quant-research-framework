"""Quantify disagreement without treating a reported/indexed day as proof of market availability."""
from collections import Counter
from datetime import datetime,time
from pathlib import Path
import re
import tempfile
from zoneinfo import ZoneInfo

from center import guard,V,M,sha,read,check,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from normalize import connect
from asof_evidence import load_events,instant
from daily_midnight import OUT as SAMPLES
from daily_windows import OUT as EARLY
from daily_late import OUT as LATE
from filing_clock_bridge import OUT as DIRECT
from bitemporal_replay import OUT as RESULT,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'时刻影响分层'/sha(SCRIPT)[:16]
NY=ZoneInfo('America/New_York')
POLICY=dict(BASE,目标='定量区分来源午夜值、原件无秒值、接收早晚、跨版冲突和缺独立证据。隔离风险后复核接收窗口变化。',
 范围='全体定期及机构索引。原件来自跨版冲突、迟到和历史午夜对照组。多组命中保留来源并只计一次。',
 输入='两类双时间账、冲突原件、较早时钟样本、晚报原件、查询验收回执。',
 判断规则='只接受申报号对应的原始秒值，独立按纽约时区与 UTC 转换，UTC 零点、当地零点单列。16 点仅作诊断。',
 核验依据='原始 SEC 文书、每项凭证、原始索引。原件不得凭更新时间或修订时间代填。',
 输出='逐份申报证据覆盖、原始时刻、候选接收时间、跨时刻影响、待核原因。正式可用时间为空。',
 修复边界='只补充隔离的接收候选层。不能由午夜样本推断全部同刻记录错误，不能由 SEC 接收推断当时可取得。',
 独立验收='独立从字节和本地时区还原原始时刻，按逐份记录复核 SQL 计算的 UTC、当地边界、数量和是否跨日。',
 完成条件='保留全部位置和未知，源键、事件时刻及保存分层逐一匹配。没有资格变更。')
def sources():
    guard(OUT,3<<30)
    trial,=[p for p in SAMPLES.glob('抽查-*.json') if not read(p)['pending']]
    earlier=EARLY/'原始时序.json'
    verified=RESULT/'查询验收.json'
    cfg=RESULT/'范围.json'
    sources=[trial,SAMPLES/'范围.json',earlier,verified,cfg,DIRECT/'范围.json',DIRECT/'原件复读.json']
    check(read(verified)['binding']==sha(cfg) and read(cfg)['program']==sha(SCRIPT.with_name('bitemporal_replay.py'))
        and all(sha(Path(k))==v for k,v in read(cfg)['sources'].items()),'time checks')
    check(read(trial)['rule']==sha(SAMPLES/'范围.json') and read(earlier)['binding']==sha(LATE/'范围.json'),'earlier scope')
    rows={}
    def include(key,kind,path,digest,stamp):
        f=Path(path)
        check(sha(f)==digest and read(Path(str(f)+'.json'))['sha256']==digest,'file')
        head=f.read_bytes().partition(b'</SEC-HEADER>')[0]
        raw=re.findall(br'(?m)^<ACCEPTANCE-DATETIME>([^\r\n]+)',head)
        check(key[11:].encode() in head and len(raw)<=1 and bool(stamp)==bool(raw),'identity or time')
        if raw:
            dt=datetime.strptime(raw[0].strip().decode('ascii'),'%Y%m%d%H%M%S')
            local=dt.replace(tzinfo=NY)
            check(local.utcoffset()==dt.replace(tzinfo=NY,fold=1).utcoffset() and
                  local==instant(stamp) and instant(stamp).astimezone(NY)==local,'wall time')
            stamp=instant(stamp).isoformat()
        rec=rows.setdefault(key,dict(source=digest,utc=stamp,groups=[]))
        check(rec['source']==digest and rec['utc']==stamp and kind not in rec['groups'],'overlapping sources')
        rec['groups'].append(kind)
    for k,info in read(DIRECT/'原件复读.json')['records'].items():
        include(k,'CONFLICT',info['path'],info['file'],info['proposed_sec'])
    for k,v in read(trial)['records'].items():
        p=SAMPLES/(k+'.json')
        item=read(p)
        check(sha(p)==v and item['rule']==read(trial)['rule'] and item['status'] in ('SAME','NO_CLOCK'),'midnight')
        include(k,'CONTROL',item['source'],item['file'],item['index'] if item['status']=='SAME' else None)
    evidence=read(earlier)
    summary=Path(evidence['summary'])
    check(sha(summary)==evidence['digest'],'late summary')
    refs=read(summary)['records']
    for acc,event in evidence['cases'].items():
        k=event['cik']+'-'+acc
        path=LATE/'逐份'/(k+'.json')
        check(sha(path)==refs[k],'late')
        r=read(path)['result']
        include(k,'LATE',r['path'],r['file'],event['utc'])
    return dict(version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,program=sha(SCRIPT),
           sources={str(p):sha(p) for p in sources},records=rows,eligible=False)

def test(db,spec):
    db.execute('create temp table headers(cik varchar,accession varchar,origin varchar,receipt timestamptz,roles varchar)')
    db.executemany('insert into headers values(?,?,?,?,?)',[(k[:10],k[11:],v['source'],v['utc'],','.join(v['groups']))
        for k,v in spec['records'].items()])
    db.execute("""create temp table timeline_test as with raw as (
        select family,member,ordinal,e.cik,e.accession,received_from,received_ny,filed,clock_conflict,
        received_ny::time=time '00:00:00' ny_zero,(received_from at time zone 'UTC')::time=time '00:00:00' utc_zero,
        origin,roles,receipt,receipt at time zone 'America/New_York' checked_local,
        case when origin is not null and receipt is null then 'HEADER_NO_CLOCK'
             when receipt=received_from then 'HEADER_MATCH' when receipt is not null then 'HEADER_DIFF'
             when clock_conflict then 'UNRESOLVED_CONFLICT' when ny_zero or utc_zero then 'MIDNIGHT_UNPROVEN'
             else 'INDEX_ONLY' end finding
        from filing_events e left join headers using(cik,accession))
        select *,receipt::date<>received_from::date changed_utc_day,
        received_ny::date<>checked_local::date changed_ny_day,
        (received_ny<=filed::date+time '16:00:00')<>(checked_local<=filed::date+time '16:00:00') changed_diagnostic,
        null::timestamptz known_from,false eligible from raw""")
    check(not db.sql('select 1 from headers anti join timeline_test using(cik,accession) limit 1').fetchall(),'missing header')
    compared=Counter()
    for key,acc,issued,at,local,ref,other,a,b,c in db.sql("""select cik,accession,filed,received_from,received_ny,
           receipt,checked_local,changed_utc_day,changed_ny_day,changed_diagnostic from timeline_test where origin is not null""").fetchall():
        saved=spec['records'][key+'-'+acc]
        check(at.astimezone(NY).replace(tzinfo=None)==local and saved['utc']==(ref.isoformat() if ref else None),'wall time')
        if not ref:
            check(other is a is b is c is None,'inferred time')
            compared['no_clock']+=1
            continue
        stop=datetime.fromisoformat(issued+'T16:00:00').replace(tzinfo=NY)
        check((a,b,c)==(at.date()!=ref.date(),at.astimezone(NY).date()!=ref.astimezone(NY).date(),
                (at<=stop)!=(ref<=stop)) and other==ref.astimezone(NY).replace(tzinfo=None),'time bounds')
        compared.update(dict(delta=int(at!=ref),ny_day=int(b),utc_day=int(a),diagnostic=int(c),precise=1))
    return dict(compared)

def run():
    spec=sources()
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(OUT/'范围.json',spec)
    with connect() as db:
        cfg=load_events(db)
        verified=test(db,spec)
        final=OUT/'位置'
        if not final.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                path=Path(tmp)/'接收复读.parquet'
                db.execute('copy timeline_test to ? (format parquet,compression zstd)',[str(path)])
                save_new(path.parent/'回读.json',dict(binding=binding,file=sha(path)))
                path.parent.rename(final)
        f=final/'接收复读.parquet'
        check(read(final/'回读.json')==dict(binding=binding,file=sha(f)),'clock file')
        db.read_parquet(str(f),hive_partitioning=False).create_view('saved')
        for x,y in [('saved','timeline_test'),('timeline_test','saved')]:
            check(not db.sql(f'select * from {x} except all select * from {y} limit 1').fetchall(),'disk evidence')
        totals={}
        for kind,n in cfg['expected'].items():
            vals=db.execute("""select count(*),count(distinct (member,ordinal)),countif(ny_zero),countif(utc_zero),
                countif(ny_zero and filed>='2015-01-01'),countif(origin is not null),
                countif(eligible or known_from is not null or finding='UNRESOLVED_CONFLICT') from saved where family=?""",[kind]).fetchall()[0]
            check(vals[0]==vals[1]==n and vals[-1]==0,'rows')
            totals[kind]=dict(rows=n,ny_midnight=vals[2],utc_midnight=vals[3],ny_midnight_from_2015=vals[4],headers=vals[5],
                outcomes=dict(db.execute('select finding,count(*) from saved where family=? group by 1',[kind]).fetchall()))
        check(sum(t['headers'] for t in totals.values())==len(spec['records']),'header count')
    check(sha(SCRIPT)==spec['program'] and all(sha(Path(p))==h for p,h in spec['sources'].items()),'drift')
    print(save_new(OUT/'时点影响.json',dict(binding=binding,table=sha(final/'回读.json'),totals=totals,
            replay=verified,eligible=False)),totals,verified)

if __name__=='__main__':
    with external_output_lock(M/'时刻影响分层.lock'):
        run()
