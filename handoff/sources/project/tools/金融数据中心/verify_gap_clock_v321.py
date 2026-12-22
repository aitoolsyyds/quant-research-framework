"""Use prior missing keys minus removals and Python UTC comparisons to check the new ledger."""
from datetime import datetime,timezone
from collections import defaultdict,Counter
from gap_clock_v321 import REPORT,LINKS,WINDOWS,BOUND,connect
from qualified_windows_v321 import OLD
from comparison_scope_v321 import compare
from pathlib import Path
from trial_v32 import bind,record,task_check
from center import check,sha,read,write,M,external_output_lock,guard

CODE=Path(__file__).resolve()
from tempfile import TemporaryDirectory
DEST=REPORT.parent/('独立时点复验-'+sha(CODE)[:12])
PROOF=DEST/'核对.json'


def run(db):
    task_check()
    pins={}
    bind(REPORT,'ffe72ec3dad7103ea7ab921d0800d1d8982b5e4b4db839f0b4c9836c8f49f997',pins)
    check(not read(REPORT)['authority_to_open'] and not read(REPORT)['returns_read'],'hold')
    for k,h in read(REPORT)['pins'].items():check(sha(Path(k))==h,'input integrity')
    for k,h in read(REPORT)['files'].items():bind(REPORT.parent/k,h,pins)
    bind(OLD,'2c22f8ca693687bf604d135742bfe99aed6b03fb6df488175aa3fb72da499b1c',pins)
    for meta,key,view in [(OLD,'未齐窗口','original'),(WINDOWS,'excluded','held'),(WINDOWS,'changed','changed')]:
        files=[]
        for yr,h in read(meta)['parts'].items():
            r=meta.parent/yr/'回执.json'
            bind(r,h,pins)
            k=key+'.parquet'
            files.append(bind(r.parent/k,read(r)['files'][k],pins))
        db.read_parquet(files).create_view(view)
    for k in ['表单核对','交易所原件']:
        db.read_parquet(str(LINKS.parent/(k+'.parquet'))).create_view(k)
    db.read_parquet(str(REPORT.parent/'同池缺口.parquet')).create_view('initial')
    q=db.execute
    check(q("""select count(*),countif(by_cutoff is not null or by_open is not null),
        countif(later is not null),countif(clock_bucket!='NO_CALENDAR') from initial where reason='NO_CALENDAR'""").fetchall()==[(242,0,10,0)],'affected')
    q("""create temp table ledger as select * replace (
         if(reason='NO_CALENDAR',null,later) as later,
         if(reason='NO_CALENDAR',null,first_title) as first_title,
         if(reason='NO_CALENDAR',null,first_issuer) as first_issuer,
         if(reason='NO_CALENDAR',null,first_notice) as first_notice) from initial""")
    fields='freq,signal_day,horizon,cohort,reason,sid,start_d,stop_d,entry_key,exit_key'
    q(f"""create temp view expect as select {fields} from original except all select {fields} from held""")
    q(f"create temp view actual as select {fields} from ledger")
    compare(db,'expect','actual')
    for i,short,long in [(1,'up','cm'),(2,'down','cg'),(3,'unused','eq')]:
        check(not q(f"""select 1 from original o join ledger l using(freq,signal_day,horizon,sid)
          left join changed c on (c.freq,c.signal_day,c.horizon,c.sid)=(o.freq,o.signal_day,o.horizon,o.sid)
          and c.branch=if(o.freq='short','{short}','{long}')
          where (l.p{i}<=20 or o.p{i}<=20) and l.p{i} is distinct from if(c.sid is null,o.p{i},c.newpos) limit 1""").fetchall(),'seat '+str(i))
    data=defaultdict(list)
    for sql in ["select sid,last_d,acc,accepted,vintage='BOTH' from 表单核对 where contains(','||items||',',',2.01,') or contains(','||items||',',',3.01,')",
                "select sid,last_d,accession,accepted_utc,title_kind='SHARE_TITLE' and matched_ids=1 and registry_ok from 交易所原件"]:
        for sid,d,acc,t,ok in q(sql).fetchall():
            stamp=datetime.fromisoformat(t.replace('Z','+00:00'))
            check(stamp.tzinfo is not None,'time zone')
            data[sid,d].append((stamp.astimezone(timezone.utc),acc,ok,'acc,' in sql))
    primary=Counter()
    hits=Counter()
    q("set timezone='UTC'")
    cases=q("""select sid,last_d,cutoff,entry,by_cutoff,by_open,later,clock_bucket,first_title,first_issuer,first_notice,
               reason,horizon,affects_top,p1,p2,p3 from ledger""").fetchall()
    for sid,d,cut,enter,a,b,c,status,title,issuer,first,reason,n,top,*ranks in cases:
        events=data[sid,d] if reason!='NO_CALENDAR' else []
        groups=[set(),set(),set()]
        for ts,acc,ok,corp in events:
            groups[int(ts>cut)+int(ts>enter)].add(acc)
        check([','.join(sorted(g)) or None for g in groups]==[a,b,c],'timestamp')
        labels=['BY_CUTOFF','AFTER_CUTOFF_BY_ENTRY','AFTER_ENTRY']
        expected=next((lab for lab,g in zip(labels,groups) if g),'NO_CALENDAR' if reason=='NO_CALENDAR' else 'NO_MATCH_IN_INDEX')
        check(status==expected and top==any(x and x<=20 for x in ranks),'flag')
        for provided,kind in [(title,False),(issuer,True),(first,None)]:
            check(provided==min((ts for ts,_,ok,k in events if kind is None or (ok and k==kind)),default=None),'first')
        hits[status]+=1
        if reason=='IN_PERIOD' and n==1 and top:primary[status]+=1
    check(len(cases)==read(REPORT)['total'][0] and sum(primary.values())==103,'coverage')
    doc=dict(code=sha(CODE),pins=pins,counts=dict(hits),primary_top=dict(primary),returns_read=False,formal=False,
        scope='逐键以原缺口减隔离记录，以席位变化还原前20，以独立 UTC 时间比较核每条申报的候选窗口。未读取收益，未证实历史实际到达。')
    with TemporaryDirectory(dir=DEST.parent) as td:
        tmp=Path(td)/'out'
        tmp.mkdir()
        path=tmp/'同池缺口复验.parquet'
        q("copy (select * from ledger order by freq,signal_day,horizon,sid) to ? (format parquet, compression zstd)",[str(path)])
        doc.update(files={path.name:sha(path)},amendment='无日历的 242 行中有 10 行继承同一信号的其他期限的事后线索。本版清空这 10 行不适用的时点列。原分类、排名和分母不变。')
        write(tmp/PROOF.name,doc)
        if not DEST.exists():tmp.rename(DEST)
        check(read(PROOF)==doc and sha(DEST/path.name)==doc['files'][path.name],'persist')
        db.read_parquet(str(DEST/path.name)).create_view('reloaded')
        compare(db,'ledger','reloaded')
    record('04',PROOF)
    print(PROOF,sha(PROOF),hits,primary)


if __name__=='__main__':
    guard(PROOF)
    with external_output_lock(M/'V3.2.lock'),connect() as db:run(db)
