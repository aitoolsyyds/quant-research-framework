"""Check the independent 01 manual exception audit, including the digest of all 84 owners, not just totals."""
from issuer_v1.integrity import *
RECEIVED='0d0f400810354096529015df8cddeb39341d064a2f6e4ad78880eddf2aa6021b'
NEGATIVES='d8b6c1eb823ab15958639c903c9ea16f1d7280e01bb4aefc866d367c2dc33e81'
def assign_events(m,obj,r):
    q=r['review']
    key=sha(encode(sorted(sha(encode(x)) for x in obj['cells'])))
    require(key==q['keys'] and q['counts']==m['summary']['counts']==obj['counts'],'per-owner digest or totals')
    require(q['batch']==m['batch_id'] and q['manifest']==ANOMALY and q['payload']==m['files']['checks.json'] and
          q['entry']==digest(DATA/KIND/'current.json') and q['sources']==len(m['sources'])==86,'manifest evidence')
    require(q['grade']==m['quality']=='C' and q['corrections']==0 and q['holdings'] is q['ranking'] is False and q['signal'] is None,'authority')
    require(r['task']==h01([q,r['program']]) and len(r['checks'])==2 and m['published_at']<r['checks'][0]<r['checks'][1]<r['completed'],'task and clocks')
    return key
def confirm(src):
    src.code('issuer_v1/counter_anomaly.py')
    src.code('issuer_v1/integrity.py')
    src.pin(DATA/'anomaly-handoff-v1.md','dbdc2f8c49181796e317d2bf44384e5081101528e3e105dbdf7ed95e4c0918b1')
    src.pin(DATA/'volume-check.json',WIREPIN)
    m,mp=get_parent(src,KIND,ANOMALY)
    obj=src.read(mp.with_name('checks.json'),m['files']['checks.json'])
    audit_flags(obj,src.read(BASE/'flag-corroboration.json',RAW),src.read(BASE/'supplemental-fields.json',FIELDS))
    r=src.read(F/'01-anomaly-receipt-0d0f400810354096.json',RECEIVED)
    key=assign_events(m,obj,r)
    tests=src.pin(F/'validation-anomaly-31.txt',NEGATIVES).read_text().splitlines()
    require(len({v for v in tests if v.endswith(' rejected')})==19 and 'two lines restored' in tests[-1],'01 fault tests')
    for name,h in r['program'].items():
        require(name==Path(name).name and re.fullmatch(r'[a-f0-9]{64}',h),'program identity')
        if name in ('Check-Anomalies.cmd','anomaly_review.py','pair_review.py'):
            src.pin(BASE/'receiver_archive'/(h+'.bin'),h)
        else:src.pin(F/'events/versions'/h,h)
    require(len(r['program'])==11,'receiver code snapshot')
    return dict(schema='02-counter-anomaly/1',purpose=KIND,manifest=ANOMALY,batch=m['batch_id'],receiver=RECEIVED,task=r['task'],
        checks=r['checks'],completed=r['completed'],receiver_inputs=r['review']['sources'],program_files=len(r['program']),
        per_owner_digest=key,exception_counts=obj['counts'],receiver_fault_cases=19,status='diagnostic_only',corrections=0,
        historical_first_received_at=None,consolidated_volume_confirmed=False,signal_received=False,eligible_for_B05=False)
if __name__=='__main__':
    personal_checks()
    src=Sources()
    summary=confirm(src)
    write_counter('readback-anomaly-01.json',summary,src,KIND,ANOMALY)
