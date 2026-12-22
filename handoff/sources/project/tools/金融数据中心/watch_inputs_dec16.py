"""Check input coverage only. Never calculate a factor or query a future label."""
from collections import Counter, defaultdict
import csv
from datetime import datetime, timezone, timedelta
from decimal import Decimal
from io import TextIOWrapper
from pathlib import Path
from zipfile import ZipFile
from center import check, guard, sha, read, write, ROOT, B, M, external_output_lock
from watch_capture_dec16 import DAY, VERSION, SRC, DIR, WINDOW, QUOTES, STAGE, e, q
import pyarrow.parquet as pq

EARLY=Path('因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/raw/nasdaqlisted.txt')
INPUTS={}
OUT=STAGE/sha(Path(__file__))[:16]


def pin(path,digest=None):
    path=path.resolve(strict=True)
    check(path.is_relative_to(ROOT),str(path))
    sig=sha(path)
    if digest:check(digest==sig,str(path))
    INPUTS[str(path)]=sig
    return path


def stamp(s):
    dt=datetime.fromisoformat(s)
    check(dt.utcoffset() is not None, 'naive')
    return dt.astimezone(timezone.utc)


def directory(line):
    if line=='long':
        path=EARLY
        meta=read(pin(path.with_suffix('.txt.meta.json')))
        check(meta['http_status']==200 and meta['url']==e.DIRECTORY,'early directory')
        received=stamp(meta['downloaded_at_utc'])
    else:
        path=DIR/'nasdaqlisted.txt'
        meta=read(pin(path.with_suffix('.txt.json')))
        received=stamp(meta['received'])
    raw=pin(path,meta['sha256']).read_bytes()
    listing,ts=e.parse_directory(raw)
    check(ts<=received,'directory clock')
    return listing,ts,received


def archival():
    manifest=pin(B/'download_manifest.json','46e756ebf2ce2061e719b60b48fe272ee0b9412fca8ac1be1bf49d8c24910b63')
    files={}
    times={}
    for rec in read(manifest)['tables']:
        k=rec['table']
        if k not in ('tickers','stocks','actions','fundamentals'):continue
        pin(B/'raw'/(k+'.zip'),rec['sha256'])
        meta=read(pin(B/'clean'/(k+'.audit.json')))
        check(rec['sha256']==meta['source_sha256'] and meta['source_zip_crc_verified'],k)
        files[k]=pin(B/'clean'/(k+'.parquet'),meta['parquet_sha256'])
        times[k]=stamp(rec['completed_at'])
    check(len(files)==4,'incomplete')
    return files,times


def live_bulk(t):
    file=Path(SRC[t]['path']).parents[1]/VERSION/(t+'.zip')
    meta=read(pin(file.with_suffix('.json')))
    check(meta['version']==VERSION and meta['table']==t,t)
    with ZipFile(pin(file,meta['sha256'])) as z:
        with z.open(meta['member']) as fp:
            rows=csv.DictReader(TextIOWrapper(fp,encoding='utf-8-sig'))
            check(rows.fieldnames==SRC[t]['fields'],t)
            if t=='tickers':
                records=[r for r in rows if r['table']=='stocks']
            else:
                records=[r for r in rows if WINDOW[0].isoformat()<=r['date']<=cutoff('short').date().isoformat()]
    return records,stamp(meta['fetched'])


def cutoff(line):
    cal=q.capture_calendar()[0]
    day=date_long if line=='long' else min(d for d in cal if d>DAY)
    return cal[day][1]+timedelta(seconds=1)


date_long= datetime.fromisoformat('2026-11-30').date()


def short_quotes(times):
    quotes=defaultdict(dict)
    for t in WINDOW:
        day=str(t)
        p=QUOTES/(day+'.csv')
        meta=read(pin(p.with_suffix('.csv.json')))
        dt=stamp(meta['received'])
        check(q.capture_calendar()[0][t][1]<=stamp(meta['requested'])<=dt,'request clock')
        rows=q.parse_page(pin(p,meta['sha256']).read_bytes(),day,set(),dt)
        check(len(rows)==meta['rows'] and 0<len(rows)<q.PAGE_SIZE,day)
        for r in rows:
            price=r['close']
            ok=all(r[f] is not None for f in ('low','close','high','volume')) and 0<r['low']<=price<=r['high'] and r['volume']>=0
            quotes[r['ticker']][day]='ok' if ok and r['volume']>0 else 'check'
        times[day]=dt
    return quotes


def old_vectors(files):
    days=q.capture_plan('2026-11')['momentum_dates']
    prices=defaultdict(dict)
    blocks=pq.read_table(files['stocks'],columns=['ticker','date','closeadj','lastupdated'],
                         filters=[('date','in',days)])
    for r in blocks.to_pylist():
        t=r['ticker'];d=r['date']
        check(d not in prices[t],'duplicate stock')
        ok=r['closeadj'] and Decimal(r['closeadj'])>0 and (r['lastupdated'] or '')<='2026-11-30'
        prices[t][d]='ok' if ok else 'check'
    fiscal=defaultdict(lambda:defaultdict(list))
    data=pq.read_table(files['fundamentals'],columns=['ticker','dimension','reportperiod','date','gp','assets','revenue','cor','lastupdated'],
                       filters=[('dimension','in',['ARY','ARQ']),('reportperiod','>=','2024-03-01'),('reportperiod','<=','2026-07-31')])
    for r in data.to_pylist():
        if r['date'] and r['date']<='2026-11-30' and (r['lastupdated'] or '')<='2026-11-30':
            fiscal[r['ticker']][r['dimension']].append(r)
    return days,prices,fiscal


def fiscal_inputs(records):
    # Minimum presence, not a decision on version continuity, corrections or accounting identity.
    def has_flow(r):
        return bool(r['gp'] or (r['revenue'] and r['cor']))
    def has_assets(r):
        return bool(r['assets'] and Decimal(r['assets'])>0)
    annual=any(r['reportperiod']>='2025-05-01' and has_assets(r) and has_flow(r) for r in records['ARY'])
    qtrs=records['ARQ']
    quarters=any(r['reportperiod']>='2025-05-01' and has_assets(r) and has_flow(r) for r in qtrs) and len({r['reportperiod'] for r in qtrs if has_flow(r)})>=4
    return annual or quarters


def run(line):
    limit=cutoff(line)
    listing,created,received=directory(line)
    if line=='long':
        files,times=archival()
        vendors=pq.read_table(files['tickers'],columns=list(e.FIELDS),filters=[('table','=','stocks')]).to_pylist()
        actions=pq.read_table(files['actions'],filters=[('date','>=',str(created.date())),('date','<=',str(limit.date()))]).to_pylist()
        days,quotes,fin=old_vectors(files)
    else:
        vendors,t1=live_bulk('tickers')
        actions,t2=live_bulk('actions')
        times={'tickers':t1,'actions':t2}
        days=list(map(str,WINDOW))
        quotes=short_quotes(times)
    times['directory']=received
    check(max(times.values())<=limit,'late evidence')
    pool=e.evidence(listing,vendors,str(limit.date()),exclude_explicit_units=True)
    events=defaultdict(set)
    for event in actions:
        for k in ('ticker','contraticker'):
            if event[k]:events[event[k]].add(event['action'])
    matched=set()
    for r in pool:
        if r['decision']!='ELIGIBLE_OBSERVED':continue
        sid=r['security_id']
        check(sid and sid not in matched,'duplicate identity')
        matched.add(sid)
        t=r['symbol']
        v=quotes[t]
        missing=[d for d in days if d not in v]
        flagged=[d for d in days if v.get(d)=='check']
        endpoints=days if line=='long' else [days[0],days[-1]]
        price_ok=all(v.get(d)=='ok' for d in endpoints)
        f=fiscal_inputs(fin[t]) if line=='long' else None
        r.update(missing=missing, flagged=flagged, actions=sorted(events[t]), price_present=price_ok,
                 report_present=f, minimum_present=price_ok and f is not False)
    eligible=[r for r in pool if r['decision']=='ELIGIBLE_OBSERVED']
    count=Counter(r['decision'] for r in pool)
    metadata=dict(line=line, clock=str(limit), directory=created.isoformat(), received={k:v.isoformat() for k,v in times.items()},
        signal_days=days, decision_counts=dict(count), universe_union=len(pool), minimum_present=sum(r['minimum_present'] for r in eligible),
        prices_present=sum(r['price_present'] for r in eligible), reports_present=sum(r['report_present'] for r in eligible) if line=='long' else None,
        incomplete_window=sum(bool(r['flagged'] or r['missing']) for r in eligible), with_actions=sum(bool(r['actions']) for r in eligible),
        official=False, decision='UNCONFIRMED_DIRECTORY_AT_CUTOFF', outcomes_read=False,
        limits='候选交集仅查必要字段。保留整池差异，不证明交割日身份、最终资格、字段正确或正式可用。风险未参与筛选。')
    return metadata,pool


if __name__=='__main__':
    guard(OUT)
    with external_output_lock(M/'V3.0当期输入.lock'):
        OUT.mkdir(parents=True,exist_ok=True)
        for line in ('short','long'):
            INPUTS.clear()
            meta,rows=run(line)
            body=dict(meta=meta,sources=INPUTS,rows=rows,code=sha(Path(__file__)))
            out=OUT/(line+'.json')
            if not out.exists():write(out,body)
            check(read(out)==body,'rerun mismatch')
            print(line,sha(out),meta['decision_counts'],meta['minimum_present'],meta['prices_present'],meta['reports_present'],flush=True)
