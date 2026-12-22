"""Verify 01's own immutable artifacts. Do not execute its program or self-issue a receipt for 01."""
from issuer_v1.pair import *
F=MVP/'Framework'
REQ='f4dc2c8ed4c31d46c59695a5e2f0143aa4d8432cd596b1cee70c9b77d8e0b3db'
CHECK='30fa70062e5c994ee80bdc7864d9f4a02316ba5943d947b5ba1adb0ea0e24d01'
TEST='c3d19f47f0e6a9cd6ee83cc32987c44161b52cb6eab674b92ec9adfdb9fb3215'
ACK='0fc559fadb66b8a8be40144bf3ea4bd16c6d388906bb018b2ac695ce623aaa73'
PROG='c8ea58aaa427e98f41fb333cb9c4b7cb3910466c10dd21de425da2968c3bbbcb'
EVENTS=('38279fb90fe47bbad9ac722d0de5bdb4c708f8556cdc297b30c3901b5b46beb2','69d10d92241241c3bf16734e837fa198768e9e193935f3b56ebd8804decb21f8')
PAIR='8bab4efe3253d366023a01cdf948a31aa715bcf11116bdb409ab217b56e40f44'
def h01(value):
    # The receive-side canonical JSON omits the LF used for 02 input material.
    return sha(encode(value)[:-1])
def projected(rows,fields):
    return [dict({k:v for k,v in r.items() if k in fields},owner=h01(r)) for r in rows]
def bind_lines(r,f,a):
    fv=projected(f,('accession','sec_archive','form','accepted_ny','archive_accepted_ny','filed','notes_filed','period_end','archive_period','first_local_at','first_public_at','signal_available_at'))
    av=projected(a,('kind','declared','record','issuer_ex_date','payable','effected','first_adjusted_trade','execution_confirmed','first_historical_receipt','signal_available_at'))
    require(r['filings']==fv and r['actions']==av and len({x['owner'] for x in fv+av})==21,'receiver row or owner mismatch')
    return sha(encode([fv,av]))
def receiver_public(src):
    src.code('issuer_v1/receipt.py')
    src.pin(DATA/'issuer-handoff-v1.md','069716d9799de503ae1f5180003a8eb173193ba0405cfd3ba63071df19b5de8f')
    m,mp=get_parent(src,PUBLIC,PUBLIC_SHA)
    for name,h in m['files'].items():src.pin(mp.with_name(name),h)
    f=json.loads(mp.with_name('filings.json').read_bytes())['records']
    a=json.loads(mp.with_name('actions.json').read_bytes())['records']
    require(validate(f,a)==mp.with_name('index.html').read_bytes(),'published page differs')
    r=src.read(F/'01-issuer-receipt-f4dc2c8ed4c31d46.json',REQ)
    review=src.read(F/'01-issuer-review-30fa70062e5c994e.json',CHECK)
    note=src.pin(F/'01-issuer-handoff-v1.md',ACK).read_text()
    test=src.pin(F/'validation-issuer-27.txt',TEST).read_text()
    require(all(k in note for k in (r['task'],REQ,PUBLIC_SHA,m['batch_id'])) and all(k in test for k in [REQ,r['task'],'13 negatives and paired restoration passed']),'ack')
    row_hash=bind_lines(r,f,a)
    require(r['program']['issuer_review.py']==review['program']==PROG and len(r['program'])==40,'receiver source')
    for name,h in r['program'].items():
        require(Path(name).name==name,'invalid archived name')
        src.pin(F/'events/versions'/h,h)
    require(r['issuer']==dict({k:v for k,v in review.items() if k!='program'},state='observation'),'program summary')
    q=r['issuer']
    require(q['batch']==m['batch_id'] and q['published']==m['published_at'] and q['manifest']==PUBLIC_SHA and
          q['pointer']==digest(BASE/'current.json') and q['grade']==m['quality']=='C' and q['sources']==len(m['sources'])==51,'batch mismatch')
    require(all(q[k]==m['summary'][k] for k in ('cash','split','issuer_ex_dates','filing_date_differences','period_end_differences','original_documents_local',
           'rendered_covers_only','sec_index_checks')),'metadata')
    require(q['timing_qualified']==0 and not any(q[k] for k in ('eligibility','execution','ranking','signal','positions')),'scope')
    require(q['quarters']==len({row['sec_archive'] for row in f})==5 and q['schedule_only']==sum(row.get('payable','')>'2020-11-27' for row in a)==1 and
       q['date_conflicts']==[[v['filed'],v['notes_filed']] for v in f if v['filing_date_conflict']] and
       q['earlier']==sum(v['archive_minus_acceptance_seconds']<0 for v in f) and q['later']==sum(v['archive_minus_acceptance_seconds']>0 for v in f),'date semantics')
    times=r['checks']
    require(len(times)==2 and m['published_at']<times[0]<times[1] and r['negative_cases']==13,'manual state')
    for h,t in zip(EVENTS,times):
        ev=src.read(F/'events'/(h+'.json'),h)
        require(ev['task']==r['task'] and ev['version_key']==r['version'] and ev['trigger']=='manual' and ev['checked']==t and
                ev['status']=='verified' and ev['code']==r['program'] and ev['issuer_digest']==h01(q),'refresh event')
        require(all(v['selection']=='unavailable' and v['review'] is None for v in ev['research_meta'].values()),'unrelated signal')
    return dict(schema='02-counter-issuer/1',purpose=PUBLIC,batch=m['batch_id'],manifest=PUBLIC_SHA,first_party_inputs=len(m['sources']),
        independent_review=CHECK,receiver=REQ,receiver_version=r['version'],program=PROG,archived_program_files=len(r['program']),task=r['task'],
        manual_refreshes=dict(zip(times,EVENTS)),browser_retest_proven=False,reported_negative_cases=r['negative_cases'],filings=len(f),
        actions=len(a),owner_and_date_rows_sha256=row_hash,scope='issuer field cross-check only',signal_received=False,eligible_for_B05=False,
        confirmation='02 verified independently against the published records and 01 archived task. This is not an 01-issued document.')
def write_counter(name,report,src,kind,pin):
    verify_sources(src.pins)
    with locked(MVP,False):
        m=checked(kind,pin,True)
    out=DATA/name
    with locked(MVP,True):
        require(m==checked(kind,pin,False),'pointer review')
        for k,h in src.pins.items():
            root,path=k.split('/',1)
            require(digest(check_path((PROJECT if root=='project' else ROOT)/path,PROJECT if root=='project' else ROOT))==h,'receiver drift')
        body=encode(dict(report,inputs=src.pins))
        if not out.exists():put(out,body)
        require(body==out.read_bytes(),'different existing counter record')
        print(out.name,digest(out),len(src.pins))
if __name__=='__main__':
    storage()
    src=Sources()
    report=receiver_public(src)
    write_counter('readback-issuer-01.json',report,src,PUBLIC,PUBLIC_SHA)
