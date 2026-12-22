"""Read 01's independently generated review, manual runs and receipts. Never write to Framework."""
from handoff import *
from datetime import timedelta
from collections import Counter
EXPECTED='9f1c3c4a2b66f4f5f5ea10f0eda9be0387316bc144b58dc010e671df64a1b977'
REVIEW='151124007e997ba3993be51ab8f1637c0f119161e8e4aeca3d2aeaafb6e6ba3f'
ACCEPT=('02-receipt-6361a54c9bcdc85e.json','14bef78b71df4feedb69ed5f2759a8a2adba185d22872b2c06535b1b1ef030c8')
F=MVP/'Framework'
def parsed(t):
    v=datetime.fromisoformat(t)
    require(v.utcoffset() is not None,'naive')
    return v
def verify():
    pins=Sources()
    m=check_current(DATA,EXPECTED)
    bid=m['batch_id']
    entry=digest(DATA/'current.json')
    review=pins.read(F/('accepted-'+bid+'.json'),REVIEW)
    require(review['entry_sha256']==entry and review['sha256']==EXPECTED and review['state']=='diagnostic','01 pointer')
    for k in ['batch_id','published_at','quality','files','sources','permissions','current','allowed_uses']:
        require(review[k]==m[k],'01 '+k)
    checktime=parsed(review['checked'])
    require(checktime>=parsed(m['published_at']),'receipt before release')
    receipt=pins.read(F/ACCEPT[0],ACCEPT[1])
    require(receipt['batch_id']==bid and receipt['sha256']==EXPECTED and receipt['review']==REVIEW,'receipt identity')
    require(receipt['scope']==m['allowed_uses'] and not receipt['current'] and not receipt['eligible_for_rank'],'purpose')
    for lane,record in m['lines'].items():
        orig=review['lines'][lane]
        data=receipt['clocks_and_counts'][lane]
        for k in ['definition','gaps','id_set_sha256','missing','rule','counts','signal_available_at']:
            require(record[k]==orig[k],'line mismatch '+k)
        require(data=={'clock':orig['clock'],'counts':orig['counts']},'refresh summary')
        ids=json.loads((DATA/'releases'/bid/(lane+'.json')).read_bytes())['keys']
        require(orig['risk']==dict(Counter(x['risk_status'] for x in ids if x['scope']=='observation')),'risk')
        require(record['signal_available_at'] is None,'no signal released')
        clock=data['clock']
        for k,want in [('observed',record['observation']),('first',record['input_sessions'][0]),('last',record['input_sessions'][-1]),
                  ('signal',record['cutoff']),('action',record['action']),('end',record['expires'])]:
            require(clock[k]==want,'clock '+k)
        require(parsed(clock['cutoff'])+timedelta(seconds=1)==parsed(record['cutoff']),'clock convention')
    times=receipt['refresh']
    require(len(times)==2 and checktime<=parsed(times[0])<parsed(times[1]),'repeat times')
    hits={}
    for p in (F/'events').glob('*.json'):
        if p.is_symlink(): continue
        body=check_path(p,F).read_bytes()
        if not any(t.encode() in body for t in times):continue
        ev=json.loads(body)
        t=ev.get('checked')
        if t not in times or ev.get('task')!=receipt['task']:continue
        require(t not in hits and sha(body)==p.stem,'duplicate or altered event')
        require(ev['status']=='verified' and ev['trigger']=='manual' and ev['code']==receipt['program'],'event')
        x=ev['incoming']
        require(x['review_sha256']==REVIEW and x['affected']==[] and x['source_count']==len(m['sources']),'event review')
        for k in ['batch_id','sha256','entry_sha256','lines','quality','published_at','allowed_uses','state','current']:
            require(x[k]==review[k],'actual incoming '+k)
        hits[t]=p.stem
        pins.pin(p,p.stem)
    require(sorted(hits)==times,'two verified actions required')
    verify_sources(pins.pins)
    require(digest(DATA/'current.json')==entry,'concurrent change')
    return dict(schema='02-countercheck-1',entry=entry,batch_id=bid,manifest_sha256=EXPECTED,receiver_files=pins.pins,
         receipt=ACCEPT[1],auditor_at_review=review['auditor'],code_at_refresh=receipt['program'],review=REVIEW,
         checked_lines=receipt['clocks_and_counts'],task=receipt['task'],manual_events=hits,
         clock_meaning='signal in the receiver clock is the planned lock only. Actual availability remains null.',
         uses=m['allowed_uses'],rank=False,current=False,formal=False,code=digest(Path(__file__).resolve()))
def once():
    storage()
    with locked(MVP,False):
        record=verify()
        output=DATA/'readback-01.json'
        if not output.exists():
            put(output,encode(dict(record,checked=utc())))
        stored=json.loads(output.read_bytes())
        require(parsed(stored.pop('checked'))>=max(map(parsed,record['manual_events'])),'invalid audit time')
        require(record==stored,'receipt drift')
        print(record['batch_id'],record['uses'],len(record['manual_events']),digest(output))
if __name__=='__main__': once()
