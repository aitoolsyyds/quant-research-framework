"""E01 calendar evidence only. Never issue a signal or enqueue a task."""
from datetime import datetime,timezone
from pathlib import Path
import csv,gzip,html,io,json,re
import receipt as r,read_guard,clocks

PIN='731a5bfb50ba6b095459a10e4e2bf70cd57ddfa6c788e71d87d5eb070b900c3f'
def check(ok):
    if not ok:raise ValueError('session reference mismatch')
def read():
    raw=r.raw_file(r.ROOT,'Data/session-scope.json')
    check(r.sha(raw)==PIN)
    scope=r.parse(raw)
    texts={}
    for name,key in scope['proofs'].items():
        doc=r.raw_file(r.ROOT,'Data/calendar/'+key+'.json')
        check(r.sha(doc)==key)
        meta=r.parse(doc)
        check(meta['http_status']==200 and meta['usage']=='public session metadata only'
              and meta['source']=='https://www.nasdaqtrader.com/TraderNews.aspx?id='+name
              and clocks.local(meta['requested'])<=clocks.local(meta['received'])<=clocks.local(scope['checked']))
        body=r.raw_file(r.ROOT,'Data/calendar/'+meta['sha256']+'.bin')
        check(len(body)==meta['size'] and r.sha(body)==meta['sha256'])
        texts[name]=' '.join(html.unescape(re.sub('<[^>]+>',' ',body.decode('utf-8'))).split())
    raw=r.raw_file(clocks.ROOT,str(clocks.CALENDAR.relative_to(clocks.ROOT)))
    check(r.sha(raw)==clocks.PIN)
    cal={}
    for row in csv.DictReader(io.StringIO(gzip.decompress(raw).decode())):
        d=row['session_date']
        if d<'2025-01-01':continue
        a,b=clocks.local(row['open']),clocks.local(row['close'])
        check(d not in cal and a<b and a.date().isoformat()==b.date().isoformat()==d)
        cal[d]=(a,b)
    return scope,texts,cal

def review(scope,texts,cal):
    check(all(scope[k] is False for k in ('official_asof_guarantee','price_day_coverage_verified','signal_authorized','recurring_enabled')))
    check(scope['zone']==clocks.NY.key and scope['closed']==['2026-12-25','2027-01-01'])
    check(all(s in texts['UTP2026-37'] for s in ('Friday, December 25, 2026','Friday, January 1, 2027','early close on Thursday, December 24, 2026')))
    check('effective Sunday, December 6, 2026' in texts['ETA2026-77'] and '23 hours a day' in texts['ETA2026-77'])
    check(list(cal)==sorted(cal) and list(cal)[-1]==scope['calendar_end']=='2026-12-31')
    days=list(cal)[-8:]
    check(days==['2026-12-'+d for d in ('21','22','23','24','28','29','30','31')])
    for d in days:
        a,b=cal[d]
        check(a.strftime('%H:%M:%S')==scope['regular_open']+':00' and b.strftime('%H:%M:%S')==scope['early_close'].get(d,scope['regular_close'])+':00')
    plans={}
    for line,dates in [('short',days),('long',['2026-12-31'])]:
        for day in dates:
            try:
                row=clocks.window(line,day,cal)
            except ValueError as exc:
                if str(exc)!='窗口越过开发段':raise
                row={'state':'calendar_incomplete'}
            else:
                row['state']='plan_only'
                row['lock_utc']=clocks.local(row.pop('signal')).astimezone(timezone.utc).isoformat()
            plans[line+'/'+day]=row
    return dict(scope_sha256=PIN,calendar_sha256=clocks.PIN,proofs=scope['proofs'],plans=plans,
                reference_only_next_open=scope['next_regular_open_after_local_calendar'],
                price_session_verified=False,authorized=False,scheduled=False)
if __name__=='__main__':
    with r.shared(),read_guard.capture():
        s,t,c=read()
        result=review(s,t,c)
        result['code']=r.sha(Path(__file__).read_bytes())
        result['clock_code']=r.sha(Path('clocks.py').read_bytes())
        data=json.dumps(result,ensure_ascii=False,sort_keys=True,indent=2).encode()
        read_guard.verify()
        path=Path('01-session-'+r.sha(data)[:16]+'.json')
        if not path.exists():
            with path.open('xb') as f:f.write(data)
        check(path.read_bytes()==data)
        print(path,r.sha(data))
