"""Build gap-only research decisions from receipts available at the observation checkpoint."""
from datetime import datetime,timezone
from collections import Counter
from pathlib import Path
import csv
import asof_watch_v31 as clocks
from asof_watch_v31 import Sessions,utc,Version,select_version,capture_version
from study_v31 import study,PINS,read,sha,pin,check
from check_watch_inputs_dec16 import PINS as PRE,SRC,ROOT
from research_gp_clock import CAL
from research_v3 import VARIANTS
from center import O

ASOF='2026-12-16T03:46:36Z'
SCOPE=ROOT/'独立复查-75bdfa1defc60c89.json'
REPLAY=ROOT/'端点及月末原档复核-9a1bd517ef6d3797.json'
HISTORY=O/'02_标准化数据/stocks/20261213-r1/manifest.json'
PINS.update({CAL:'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14',
    SCOPE:'92313809f0f35ea07b1d44fd1cb55f1b200c95a61a2489fc076c296c13786821',
    REPLAY:'a8ba83170c00f2d1caf05822f7c8ae306d515612d1360b6de1b5e469d52f9769',
    HISTORY:'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f',
    Path(clocks.__file__):sha(Path(clocks.__file__))})


def prepare(db):
    check(utc(ASOF)<=datetime.now(timezone.utc),'future checkpoint')
    q=db.execute
    calendar=Sessions(CAL,PINS[CAL])
    plan=calendar.plan(ASOF)
    verified=read(SCOPE)['results']
    raw=read(REPLAY)
    versions=[]
    scope=[]
    snapshots={}
    for line,slot in [('long','long'),('short','pending')]:
        p=SRC/(line+'.json')
        pin(p,PRE[line])
        doc=read(p)
        meta=doc['meta']
        snapshots[slot]=meta
        check(meta['clock'] and utc(meta['clock'])==plan[slot]['cut'] and
              meta['signal_days']==plan[slot]['days'] and not meta['outcomes_read'],'observation dates')
        files={Path(n).name:Path(n) for n in doc['sources']}
        for path,digest in doc['sources'].items():
            pin(Path(path),digest)
        check(len(files)==len(doc['sources']),'name collision')
        counts=Counter(r['decision'] for r in doc['rows'])
        check(counts==meta['decision_counts'] and len(doc['rows'])==meta['universe_union'] and
              verified[line]['eligible_observed']==counts['ELIGIBLE_OBSERVED'],'census')
        pending=verified[line]['pending']
        for row in doc['rows']:
            sym=row['symbol']
            check(row['decision'].startswith('UNKNOWN')==(sym in pending),'scope')
            if sym in pending:
                scope.append((slot,sym,row['security_id'],row['directory_name'],row['decision'],pending[sym]['status']))
        check(utc(meta['directory'])<=utc(meta['received']['directory'])<=min(utc(ASOF),plan[slot]['cut']),'directory')
        if line=='long':
            source=read(files['download_manifest.json'])
            for t in ('stocks','fundamentals','actions','tickers'):
                r,=[x for x in source['tables'] if x['table']==t]
                check(utc(r['completed_at'])==utc(meta['received'][t])<=plan['long']['cut']
                     and r['sha256']==doc['sources'][str(files[t+'.zip'])],t)
            check(raw['long']['original_count']==counts['ELIGIBLE_OBSERVED'],'long')
        else:
            for day in plan['pending']['days']:
                f=files[day+'.csv']
                receipt=read(files[day+'.csv.json'])
                v=capture_version(f,receipt,'stocks',day)
                check(calendar.cuts[calendar.days.index(day)]<=v.received<=utc(ASOF)
                    and v.received==utc(meta['received'][day]),'price receipt')
                with f.open(encoding='utf-8-sig') as fp:
                    items=list(csv.DictReader(fp))
                check(len(items)==receipt['rows']==len({x['ticker'] for x in items}) and
                    all(x['date']==day for x in items),'quote census')
                versions.append(v)
            for t in ('actions','tickers'):
                rec=read(files[t+'.json'])
                check(rec['sha256']==doc['sources'][str(files[t+'.zip'])]
                      and utc(rec['fetched'])==utc(meta['received'][t])<=utc(ASOF),t)
            check(raw['short']['verified']==counts['ELIGIBLE_OBSERVED'] and
                raw['short']['states']['positive_both']==meta['prices_present'],'short')
    history=read(HISTORY)
    partition,=[Path(p) for p in history['files'] if 'year=2026/' in p]
    pin(partition,history['files'][str(partition)])
    by_day=dict(q("""select date,count(*) from read_parquet(?,hive_partitioning=false)
                where date>=? group by 1""",[str(partition),plan['short']['days'][0]]).fetchall())
    check(max(by_day)==history['last'] and utc(history['fetched'])<=utc(ASOF),'archive')
    for d,n in by_day.items():
        if n:
            versions.append(Version('stocks',d,utc(history['fetched']),history['files'][str(partition)],str(partition)))
    catalog=[]
    for slot in ['short','pending']:
        item=plan[slot]
        for day in [item['days'][0],item['days'][-1]]:
            state,v=select_version(versions,'stocks',day,item['cut'])
            earliest=min((v0.received for v0 in versions if v0.day==day),default=None)
            catalog.append((slot,day,item['cut'].isoformat(),state,earliest.isoformat() if earliest else None,
                            v.path if v else None,v.digest if v else None))
    check([x[3] for x in catalog]==['RECEIVED','LATE','RECEIVED','RECEIVED'],'unexpected endpoints')
    q('create temp table endpoints(slot varchar,day varchar,cutoff_utc varchar,state varchar,first_archive_utc varchar,source varchar,digest varchar)')
    db.executemany('insert into endpoints values (?,?,?,?,?,?,?)',catalog)
    q('create temp table pending_ids(slot varchar,symbol varchar,security_id varchar,directory_name varchar,decision varchar,review varchar)')
    db.executemany('insert into pending_ids values (?,?,?,?,?,?)',scope)
    check(q('select count(*),count(distinct(slot,symbol)) from pending_ids').fetchone()==(1093,1093),'pending')
    q("""create temp table blocked(slot varchar,variant varchar,signal_day varchar,cutoff_utc varchar,
        census_candidates int,minimum_inputs int,unknown_count int,reason varchar,released boolean)""")
    rows=[]
    for slot,item in plan.items():
        line='long' if slot=='long' else 'short'
        for variant in VARIANTS[line]:
            count=minimum=uncertain=None
            if slot in snapshots:
                info=snapshots[slot]
                count=info['decision_counts']['ELIGIBLE_OBSERVED']
                uncertain=len(verified[line]['pending'])
                minimum=info[{'momentum_12_1':'prices_present','gross_profit_assets':'reports_present'}.get(variant,'minimum_present')]
            reason={'long':'DIRECTORY_AND_INPUTS_UNVERIFIED','short':'SIGNAL_PRICE_ARRIVED_LATE',
                    'pending':'DECISION_NOT_REACHED'}[slot]
            rows.append((slot,variant,item['signal'],item['cut'].isoformat(),count,minimum,uncertain,reason,False))
    db.executemany('insert into blocked values (?,?,?,?,?,?,?,?,?)',rows)
    return dict(as_of=ASOF,prior_last=history['last'],census={k:v['classification_counts'] for k,v in verified.items()},
         decisions=[list(x) for x in rows],states=[r[3] for r in catalog],published=0),[
        ('当期五榜与下期预检','blocked','slot,variant'),('端点到达凭据','endpoints','slot,day'),
        ('身份待核','pending_ids','slot,symbol')]


if __name__=='__main__':
    study(__file__,'出榜时点与实际收件','仅核对已归档版本，未签发名单。最近已截止与下一次待核验分开，未知数量留空。minimum_inputs 仅为初筛，人数不代表通过。',prepare,'07')
