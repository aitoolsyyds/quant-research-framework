"""Independently verify the 01 receipt of the local subscription reconciliation and freeze the receiver's program hashes."""
from issuer_v1.receipt import *
TOKEN='REDACTED'
LEGACY='6e42fea1817ddec4efcef971081c76858b9828cf60e0f5d957f40ec566440bb2'
def verify_receiver(src):
    src.code('issuer_v1/counter_pair.py')
    src.code('issuer_v1/receipt.py')
    src.pin(DATA/'issuer-pair-handoff-v1.md','e2cf82eb8282df674a88c72a548d1e355485bb3a32ce53854c631da684e95409')
    src.pin(DATA/'readback-issuer-01.json','428e466b39c92d1db5b44410c443b97e9eb57a8ff824eb512470744b7a490ed6')
    m,mp=get_parent(src,MATCH,PAIR)
    obj=src.read(mp.with_name('checks.json'),m['files']['checks.json'])
    old=src.read(F/'01-issuer-pair-receipt-6e42fea1817ddec4.json',LEGACY)
    r=src.read(F/'01-issuer-pair-receipt-c01bfbcca7fdba18.json',TOKEN)
    note=src.pin(F/'01-issuer-pair-handoff-v1.md','afcbb4fceb4b57ae7721869ea44d0bc0f766f637ca4c4d49cb774c27a21caf34').read_text()
    tests=src.pin(F/'validation-28b.txt','c1062c26d37930fd71a9e56d488c7547825d61b31ea7e2fed23d0a00843a6a97').read_text()
    require(all(z in note for z in [r['task'],TOKEN,PAIR,m['batch_id'],LEGACY[:16]]) and '19 isolated counterexamples' in tests,'corrected confirmation receipt')
    require(old['task']==h01([old['program'],old['review']]) and old['review']['manifest']==PAIR and old['review']['totals']==r['review']['totals'],'trace old version')
    def owners(x):
        val=lambda v:sha(encode(v))
        return dict(record=val(x),daily=val(x['daily_basis']),events=val(x['actions']),long=val(x['lanes']['long']),short=val(x['lanes']['short']))
    q=r['review']
    require(r['task']==h01([r['program'],q]) and r['program']['pair_review.py']=='6cfc8a89a3b90e56f2765926e28b9b7a552b99c0cf0bc77984d533497017ab41','receiver task')
    require(q['batch']==m['batch_id'] and q['grade']==m['quality']=='C' and q['manifest']==PAIR and
        q['payload']==m['files']['checks.json'] and q['entry']==digest(DATA/MATCH/'current.json') and q['sources']==len(m['sources'])==116,'issuer pair version')
    require(q['totals']==obj['totals']==m['summary']['counts'] and q['owners']==sorted(map(owners,obj['records']),key=lambda x:x['record']) and
        len({v['record'] for v in q['owners']})==len(obj['records'])==2,'owner attribution')
    require(q['actual_volume'] is q['eligibility'] is q['first_receipt'] is q['signal'] is None and
        q['account_live_check'] is q['renewal_assumed'] is q['current'] is q['holdings'] is q['ranking'] is False and q['date']==obj['access']['verified_on'],'permission')
    require(m['published_at']<r['checks'][0]<r['checks'][1]<r['completed'] and len(r['checks'])==2,'manual checks')
    # Store only the two program artifacts not already versioned at reception. They remain inert, never imported.
    destination=check_path(BASE/'receiver_archive',BASE)
    with locked(BASE,True):
        destination.mkdir(exist_ok=True)
        for name,h in r['program'].items():
            require(Path(name).name==name and re.fullmatch('[0-9a-f]{64}',h),'name or an invalid fingerprint')
            if name not in ('Check-Pair.cmd','pair_review.py'):
                src.pin(F/'events/versions'/h,h)
            else:
                path=destination/(h+'.bin')
                if not path.exists():
                    buf=check_path(F/name,F).read_bytes()
                    require(sha(buf)==h,'receiver changed before copy')
                    put(path,buf)
                src.pin(path,h)
    return dict(schema='02-counter-pair/1',manifest=PAIR,purpose=MATCH,batch=m['batch_id'],receiver=TOKEN,task=r['task'],checks=r['checks'],
        completed=r['completed'],owners=q['owners'],total_lines=4,program_files=len(r['program']),totals=q['totals'],subscription_check=q['date'],
        prior_receipt_trace_only=LEGACY,account_live_check=False,renewal_assumed=False,reported_counterexamples=19,
        receiver_constraint='Original same-day assumption corrected in 01. Personal local use only during valid subscription. No contractual expiration inferred.',
        signal_received=False,holdings=False,automatic=False,actual_shares=None,eligible_for_B05=False)
if __name__=='__main__':
    personal_checks()
    src=Sources()
    doc=verify_receiver(src)
    write_counter('readback-issuer-pair-01.json',doc,src,MATCH,PAIR)
