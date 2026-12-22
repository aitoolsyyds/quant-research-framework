"""Calendar-only assessment at the archived directory receipt. Never read a quote or issue a signal."""
from prepare import *
import re, html
SCOPE_SHA='731a5bfb50ba6b095459a10e4e2bf70cd57ddfa6c788e71d87d5eb070b900c3f'
def plans(src,reference):
    src.code('currentplan02.py')
    sc=src.read(DATA/'session-scope.json',SCOPE_SHA)
    require(not sc['signal_authorized'] and not sc['recurring_enabled'] and sc['zone']==str(NY),'scope')
    for name,h in sc['proofs'].items():
        meta=src.read(DATA/'calendar'/(h+'.json'),h)
        require(meta['source']=='https://www.nasdaqtrader.com/TraderNews.aspx?id='+name and meta['http_status']==200,'wrong notice')
        raw=src.pin(DATA/'calendar'/(meta['sha256']+'.bin'),meta['sha256']).read_bytes()
        require(len(raw)==meta['size'] and et(meta['requested'])<et(meta['received']),'notice')
        plain=' '.join(html.unescape(re.sub(r'<[^>]*>',' ',raw.decode('utf-8','replace'))).split())
        if name=='UTP2026-37':
            require(all(v in plain for v in ['January 1, 2027','December 25, 2026','December 24, 2026','will be closed']),'verify holiday')
        else:
            require(name=='ETA2026-77' and 'December 6' in plain and ('23 hours' in plain or '23/5' in plain),'session scope')
    src.pin(CALENDAR,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14')
    received=et(reference['captured'])
    rows={}
    with gzip.open(CALENDAR,'rt',encoding='utf-8-sig') as stream:
        for r in csv.DictReader(stream):
            d=r['session_date']
            if d<'2025-01-01':continue
            a,b=et(r['open']),et(r['close'])
            require(d==str(a.date())==str(b.date()) and d not in rows and a<b and a.strftime('%H:%M')==sc['regular_open'],'calendar row')
            rows[d]=(a,b)
    days=list(rows)
    require(days==sorted(days) and days[-1]==sc['calendar_end'] and len(days)==501,'session axis')
    require(all(rows[k][1].strftime('%H:%M')==v for k,v in sc['early_close'].items()) and
            all(k not in days for k in sc['closed']),'holiday conflict')
    tail=rows[days[-1]][0]+timedelta(days=1)
    while tail.weekday()>=5 or str(tail.date()) in sc['closed']:tail+=timedelta(days=1)
    require(tail.isoformat()==sc['next_regular_open_after_local_calendar'],'calendar tail')
    last=reference['price_receipt']
    i=max(n for n,k in enumerate(days) if rows[k][1]+timedelta(seconds=1)<=received)
    k=days.index(last['last_archived_observation'])
    watch=src.read(ADM/'20261216-watch-r3/收件.json','430c8072742f5b58420cc5879109a2cebbc0d876a3bf99907398ae8aa603030e')
    receipt_days=sorted(d for d in watch['pages'] if d in days)
    require(receipt_days==days[k-10:k+1] and not watch['returns_read'] and not watch['formal'],'receipt inventory')
    require(k<i and days[i]==last['last_observed_session_close'] and days[k+1:i+1]==last['unseen_sessions_since_archive'],'as of receipt')
    require(i+2<len(days) and rows[days[i+1]][0]>received,'rebuild scope')
    months=list({d[:7]:d for d in days}.values())
    m=max(n for n,d in enumerate(months) if d<=days[i])
    records={}
    for lane in ['long','short']:
        if lane=='long':
            obs=months[m]
            window=months[m-12:m]
            close_day=obs
            first=rows[days[days.index(obs)+1]][0]
            idx=days.index(months[m+1])+1
            expiry=rows[days[idx]][0] if idx<len(days) else tail
        else:
            obs=days[i-1]
            window=days[i-11:i]
            close_day=days[i]
            first=rows[days[i+1]][0]
            expiry=rows[days[i+2]][0]
        cutoff=rows[close_day][1]
        lock=cutoff+timedelta(seconds=1)
        require(cutoff<lock<first<expiry and lock<received<expiry and len(window)==(12 if lane=='long' else 11),'period')
        state=reference['lines'][lane]
        require(not state['current'] and state['candidate_count'] is None and state['signal_available_at'] is None,'future grant')
        clocks=dict(cutoff=cutoff,planned_lock=lock,action=first,deadline=expiry)
        records[lane]=dict(as_of=reference['captured'],reference_only=True,observation=obs,sessions=window,
          local={k:t.isoformat() for k,t in clocks.items()},utc={k:t.astimezone(timezone.utc).isoformat() for k,t in clocks.items()},
          before_first_open=received<first,session_basis='regular US opening and closing crosses; extended hours unverified',
          calendar_note='first 2027 regular open is a planning boundary only' if expiry==tail else 'local frozen calendar',
          stale_predecessor=last,beyond_last_daily_receipt=[d for d in window if d>days[k]],
          daily_receipt_dates_only=[d for d in window if d in receipt_days],
          absent_from_11_day_receipt=[d for d in window if d not in receipt_days],
          received_by_cutoff_in_11_day_receipt=[d for d in window if d in receipt_days and et(watch['pages'][d]['received'])<=cutoff],
          coverage_note='11-day metadata only. A different historical snapshot cannot supply a verified contemporary receipt.',
          directory_created=reference['directory']['created_ny'],directory_after_cutoff=et(reference['directory']['created_ny'])>cutoff,
          latest_directory_proves_qualification=False,market_and_actions_complete=False,validated_signal_time=None,
          known_security_count=None,candidate_count=None,rank=False,positions=False,automatic_refresh=False)
    return records
if __name__=='__main__':
    from risk02 import get_parent
    from joint02 import CURRENT
    storage()
    src=Sources()
    m,p=get_parent(src,'current_check',CURRENT)
    data=plans(src,m['summary'])
    print([(k,row['observation'],row['local'],len(row['absent_from_11_day_receipt']),len(row['received_by_cutoff_in_11_day_receipt'])) for k,row in data.items()])
