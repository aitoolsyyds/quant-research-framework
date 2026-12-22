"""Independent 01 readback of supplementary regular hours. Calendar only."""
from datetime import date,timedelta,datetime,timezone
import json,html,re
from pathlib import Path
import session_review as prior,coverage02,clocks,receipt as r,read_guard
from session_review import check
PIN='54cfb3630b5ed6cd22335d3780f16ce94ec6c26ae5b46c4c9c98c04e090a6790'
def review():
    raw=r.raw_file(r.ROOT,'Data/session-extension.json')
    check(r.sha(raw)==PIN)
    data=r.parse(raw)
    check(all(data[k] is False for k in ('authorized','prices_read','returns_read','scheduled')) and data['extended_hours_in_vendor_day_unverified'])
    sources={k:coverage02.source(k,v,{})[0] for k,v in data['inputs'].items()}
    def get(ext):
        [f]=[v for k,v in sources.items() if k.endswith(ext)]
        return f.read_bytes()
    anchor=get('01-session-6622281907580fcf.json')
    check(data['anchor']==r.sha(anchor))
    text=get('.bin')
    meta=r.parse(get('08e6dadb0d1c8a96d45bd5d3e2f508becbe4742f5f9fe81e98fe61254351a269.json'))
    check(meta['source']==data['calendar_source'] and meta['sha256']==r.sha(text) and meta['received']==data['as_received'])
    visible=' '.join(html.unescape(re.sub('<[^>]+>',' ',text.decode())).split())
    check('January 1, 2027 Closed MLK, Jr. Day January 18, 2027 Closed' in visible)
    scope,notices,calendar=prior.read()
    original=prior.review(scope,notices,calendar)['plans']
    check(original==r.parse(anchor)['plans'] and original.keys()==data['plans'].keys())
    extension={}
    for n in range(32):
        day=date(2027,1,1)+timedelta(days=n)
        if day.weekday()>4 or n in (0,17):continue
        d=day.isoformat()
        times=[datetime.fromisoformat(d+'T'+scope[k]).replace(tzinfo=clocks.NY) for k in ('regular_open','regular_close')]
        extension[d]=dict(open=times[0].isoformat(),close=times[1].isoformat())
        calendar[d]=tuple(times)
    check(extension==data['extra_sessions'] and len(extension)==20)
    filled=[]
    for name,item in data['plans'].items():
        line,day=name.split('/')
        plan=clocks.window(line,day,calendar)
        check(item['state']=='plan_only' and item['actual_signal_at'] is None)
        check(list(clocks.inputs(dict(line=line,**plan),calendar))==item['required_dates'])
        for k,v in plan.items():
            check(item['planned_lock' if k=='signal' else k]==v)
            if k in ('action','cutoff','signal','end'):
                check(item[('lock' if k=='signal' else k)+'_utc']==clocks.local(v).astimezone(timezone.utc).isoformat())
        check(item['prior_gap']==(original[name]['state']=='calendar_incomplete'))
        if item['prior_gap']:filled.append(name)
    check(len(filled)==4)
    read_guard.verify()
    return dict(source=PIN,program=r.sha(Path(__file__).read_bytes()),anchor=data['anchor'],filled=filled,checked=len(data['plans']),calendar_only=True,signals=0,scheduled=False)
if __name__=='__main__':
    with r.shared(),read_guard.capture():
        raw=json.dumps(review(),indent=2).encode()
        dest=Path('01-calendar-'+r.sha(raw)[:16]+'.json')
        if not dest.exists():
            with dest.open('xb') as f:f.write(raw)
        check(dest.read_bytes()==raw)
        print(dest,r.sha(raw))
