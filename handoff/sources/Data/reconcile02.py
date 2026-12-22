"""Compare this publisher's evidence with 01's independent receiver and browser events, without executing 01 code."""
from archive02 import personal_checks,RIGHTS,RECEIPT
from leaf02 import checked
from handoff import *
from datetime import datetime
from verify_01 import EXPECTED,verify
F=MVP/'Framework'
DKEY='443238a6a494d0b11cd912523f288b016b3145e2d8aed1518f0d6e128e7682d3'
PKEY='6a89842ae111920269e476ba9d5e971c1c45da226be166437a435feab43f5e35'
PAPER='18d86744acdd05120b03640fadf93a898f0ae2fb8fc9122a5197471a576cffa9'
def make_report(doc,source,event_key,program,proof=None):
    receipt=source.read(F/program[0],program[1])
    require(all(receipt[k]==v for k,v in doc.items()),'01 receipt fields')
    require(not receipt['rank'] and not receipt['current'] and not receipt['historical_picks'] and not receipt['positions'],'restricted')
    times=receipt['refresh'][:]
    require(len(times)==2 and times[0]<times[1],'two distinct manual refreshes')
    browsers={}
    if proof:
        ui=source.read(F/proof[0],proof[1])
        browser=ui.pop('browser_events')
        require(all(ui.get(k)==v for k,v in receipt.items()) and len(browser)==2,'both browser observations')
        browsers={v['checked']:v['sha256'] for v in browser}
        times.extend(browsers)
    require(len(times)==len(set(times)) and all(datetime.fromisoformat(v).utcoffset() is not None for v in times),'event times')
    found={}
    for p in (F/'events').glob('*.json'):
        b=check_path(p,F).read_bytes()
        if not any(t.encode() in b for t in times):continue
        ev=json.loads(b)
        t=ev['checked']
        if t not in times or ev['task']!=receipt['task']:continue
        require(t not in found and p.stem==sha(b) and ev['code']==receipt['program'],'wrong run')
        require(ev['version_key']==receipt['version'] and ev['status']=='verified' and ev['trigger']=='manual','review event')
        require(ev[event_key]==doc and ev['incoming']['sha256']==EXPECTED,'unrelated payload')
        require(ev[event_key].get('current') is False and ev[event_key].get('rank') is False,'scope')
        if t in browsers:require(browsers[t]==p.stem,'browser event id')
        source.pin(p,p.stem)
        found[t]=p.stem
    require(sorted(found)==sorted(times),'event readback')
    verify_sources(source.pins)
    return dict(entry=doc['entry'],batch_id=doc['batch_id'],sha256=doc['sha256'],scope=doc['scope'],task=receipt['task'],
          receipt=program[1],receiver_version=receipt['version'],events=found,browser_events=browsers,checked_fields=doc,
          receiver_files=source.pins,validator=digest(DATA/'reconcile02.py'),positions=False,rank=False,current=False)
def head(m,kind,pin):
    return dict(batch_id=m['batch_id'],sha256=pin,scope=m['allowed_uses'],rights=RIGHTS,entry=digest(DATA/kind/'current.json'),
         sources=len(m['sources']),rank=False,current=False)
def diagnostics(m):
    src=Sources()
    src.pin(DATA/'entitlement-personal.json',RIGHTS)
    fields={}
    for lane,x in m['summary']['lines'].items():
        prices=x['prices']
        line=dict(observed=x['counts']['observed'],identity=dict(known_time=x['identity']['known_time'],
               last_venue=x['identity']['exchange_evidence']['LAST_VENUE_ONLY']),
            screen=x['counts']['single'],complete=x['counts']['single']-prices['old_screen_incomplete_ohlcv'],
            exact=prices['exact_rule_fields'],zero_bars=prices['old_screen_zero_volume_bars'],date=x['clock']['observation'],
            prices={k:prices[k] for k in ('required_bars','valid_required_ohlcv','missing_bars','old_screen_zero_volume_keys','original_common_zero_volume_keys','revised_after_lock')},
            risk={k:x['risk'][k] for k in ('present','numeric','available','cutoff_after_lock')},
            old_common=x['counts']['common'],clock=x['clock']['cutoff'],candidate_count=None)
        require(x['selection']=='blocked' and not x['risk']['available'] and not line['identity']['known_time'],'no use')
        fields[lane]=line
    doc=dict(head(m,'diagnostics',DKEY),state='coverage',lines=fields)
    program=('02-diagnostics-receipt-ed23cbc42efeb3d7.json',RECEIPT)
    ui=('02-diagnostics-browser-ed23cbc42efeb3d7.json','c4f701e923d6d70d0cc5c1c9069b38571a5628e149c8b6762ee4863306089ddf')
    return make_report(doc,src,'coverage',program,ui)
def personal(m):
    src=Sources()
    src.pin(DATA/'entitlement-personal.json',RIGHTS)
    pin='a68dff00153e9dbb7d80a4747efd427c2981a7e07e85659881c59febc55b0a92'
    audit=src.read(F/('audit-'+m['batch_id']+'-'+pin[:12]+'.json'),pin)
    doc=dict(head(m,'personal',PKEY),state='reconciled',audit=pin,checks=m['summary']['checks'],points=m['summary']['expected_points'],
          positions=False,payload=m['files']['checks.json'])
    require(all(audit[k]==doc[k] for k in ('batch_id','checks','points','entry','payload','sources','sha256','current','positions','rank')),'independent receipt')
    p=('02-personal-receipt-858847d606141fe5.json',PAPER)
    a=src.read(F/p[0],p[1])
    require((a['long_points'],a['short_points'],a['checks'])==(24,22,4) and not a['automated_schedule'],'windows')
    require(set(audit['program'])=={'audit_personal.py','clocks.py','formula.py'} and all(a['program'][k]==v for k,v in audit['program'].items()),'audit code')
    return make_report(doc,src,'personal',p)
def writeout(name,body):
    p=DATA/('readback-'+name+'-01.json')
    if not p.exists():put(p,encode(dict(body,checked=utc())))
    seen=json.loads(p.read_bytes())
    t=seen.pop('checked')
    require(seen==body and datetime.fromisoformat(t)>=max(map(datetime.fromisoformat,body['events'])),'stored check')
    print(name,len(body['events']),digest(p))
def run():
    personal_checks()
    with locked(MVP,False):
        verify()
        for k,fn,h in [('diagnostics',diagnostics,DKEY),('personal',personal,PKEY)]:
            m=checked(k,h,False)
            proof=fn(m)
            require(m==checked(k,h,False),'release changed')
            writeout(k,proof)
if __name__=='__main__':run()
