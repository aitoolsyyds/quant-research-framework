"""Five separate receiver contexts, exact task and program IDs. None is a signal release."""
from reconcile02 import *
from archive02 import build as personal_build
from fresh02 import build as fresh_build
from verify_sec02 import PIN as SEC_SHA
from leaf02 import checked
from collections import Counter
import argparse
CURRENT='71ddcf37e2e571124002645e6a7cb38c6732c2ac158c1bd834a28f82298314ea'
CONTRACT='7e4d4c9d53c273c3e95dece92952bbd9590350e05e3a9d12581205b122494fe6'
SIDE='cfa2d3e1a4adfde5d2b3ae73da5845a87e02d6c7da9366e0bf34e8403518d0ec'
def prior(src):
    proof=verify()
    refs={}
    for kind,filename,h,basepin,readback in [
        ('historical','joint-6361a54c9bcdc85e.json','1b577224ae4a730a904bc17be10df86a244bcdabe771580bf49777cf7bcbde09',EXPECTED,'readback-01.json'),
        ('sec','joint-sec-ec780098e30d9ee6.json','b60f624849ec60398c3b3b9b8e3deaeeba8d8825ef51824ab5eee0b55096812d',SEC_SHA,'readback-sec-01.json')]:
        doc=src.read(F/filename,h)
        original=src.read(DATA/readback,doc.get('countercheck') or doc.get('readback'))
        require(not doc.get('rank') and not doc.get('current') and len(doc['events'])==4,'number of linked refreshes')
        if kind=='sec':
            program=original['verification']
            require(doc['scope']==program['scope'] and doc['receipt']==program['receipt_sha256'] and program['scope']['sha256']==basepin,'sec')
            ui=src.read(F/'02-sec-browser-ec780098e30d9ee6.json','ee38304ebe88dc9cd22f5633da06aa843e748e240a61a2f5e0fb7d96f1d7df23')
        else:
            require(doc['manifest']==basepin and doc['task']==proof['task'] and original['manifest_sha256']==basepin,'historical')
            ui=src.read(F/'02-browser-receipt-6361a54c9bcdc85e.json','38589a4a1c8750795e15e7f08e7a7b60fa4e143c0c36561766ff223f644459d3')
        require(ui['task']==doc['task'] and doc['task'] and ui['sha256']==basepin and not ui['current'],'browser')
        ids=dict(doc['events'])
        for t,key in ids.items():
            ev=src.read(F/'events'/(key+'.json'),key)
            require(ev['checked']==t and ev['task']==doc['task'] and ev['status']=='verified' and ev['trigger']=='manual' and ev['code']==ui['program'],'historical event')
            report=ev['sec' if kind=='sec' else 'incoming']
            require(report['sha256']==basepin and not report['current'],'wrong data product')
        require(all(ids[event['checked']]==event['sha256'] for event in ui['browser_events']) and len(ui['browser_events'])==2,'browser event')
        refs[kind]=dict(batch_id=ui['batch_id'],sha256=basepin,task=ui['task'],events=ids,scope=ui['scope'],receiver_joint_sha256=h)
    return refs
def personal_ui(m):
    report=personal(m)
    src=Sources()
    prog=('02-personal-receipt-858847d606141fe5.json',PAPER)
    ui=('02-personal-browser-858847d606141fe5.json','811246e49d1abdff5d193c4abdfae625fad189e5d92780b259648aec09f6439a')
    src.pin(DATA/'readback-personal-01.json','28b26b16f769b45e436f36fc32d7d51c2783997bf9088684c00dfea919602c67')
    out=make_report(report['checked_fields'],src,'personal',prog,ui)
    require(out['task']==report['task'] and len(out['browser_events'])==2,'personal UI')
    return out
def fresh(m):
    src=Sources()
    a=m['summary']
    q=a['price_receipt']
    header=dict(state='historical_receipt',entry=digest(DATA/'current_check/current.json'),batch_id=m['batch_id'],sha256=CURRENT,
       sources=len(m['sources']),current=False,rank=False,positions=False,scope=m['allowed_uses'],captured=a['captured'],
       created=a['directory']['created_ny'],preceding=a['preceding_directory'],total=a['directory']['listed_rows'],
       counts=a['classification']['exclusive_counts'],prior_matches=a['classification']['subset_counts']['consistent_with_prior_master_only'],
       transition=a['directory_transition'],missing=q['unseen_sessions_since_archive'],last=q['last_archived_observation'],
       expiry=q['last_archived_expiry'],master=a['prior_master_received'],actions=a['prior_actions_received'],lines=a['lines'])
    program=('02-current_check-receipt-d93832144a550c58.json','7f5d7fe6d0f24719e3b1f06fae61b1857ca0853fc67b3aac356deadc89c6c268')
    ui=('02-current_check-browser-d93832144a550c58.json','d57ad293c087fad8e1a716c0679538bcc846bf8b6e3d9fa63c79ece5fda0740e')
    gate=src.read(F/program[0],program[1])
    require(not any(gate[n] for n in ('automated_schedule','outcomes_read','post2020_price_rows_read')),'embargo')
    return make_report(header,src,'freshness',program,ui)
def main():
    personal_checks()
    pins=Sources()
    pins.pin(F/'01-scope-v1.md',CONTRACT)
    pins.pin(DATA/'02-scope-v1.md',SIDE)
    pins.code('joint02.py')
    pins.code('reconcile02.py')
    with locked(MVP,False):
        base=check_current(DATA,EXPECTED)
        copies={k:checked(k,h,False) for k,h in [('sec',SEC_SHA),('diagnostics',DKEY),('personal',PKEY),('current_check',CURRENT)]}
    sources={}
    for m in [base,*copies.values()]:
        for k,h in m['sources'].items():
            require(sources.setdefault(k,h)==h,'version conflict')
    verify_sources(sources)
    for n,build in [('personal',personal_build),('current_check',fresh_build)]:
        src,items,info=build()
        src.code('leaf02.py')
        src.code('handoff.py')
        require(info==copies[n]['summary'] and src.pins==copies[n]['sources'] and {k:sha(v) for k,v in items.items()}==copies[n]['files'],'rebuild '+n)
    with locked(MVP,False):
        older=prior(pins)
        latest={}
        for kind,worker in [('diagnostics',diagnostics),('personal',personal_ui),('current_check',fresh)]:
            evidence=worker(copies[kind])
            require(len(evidence['events'])==4 and len(evidence['browser_events'])==2,'manual and browser')
            latest[kind]=evidence
        for k,h in [('sec',SEC_SHA),('diagnostics',DKEY),('personal',PKEY),('current_check',CURRENT)]:
            require(checked(k,h,False)==copies[k],'mid-review withdrawal')
        require(check_current(DATA,EXPECTED,False)==base,'primary changed')
        verify_sources(pins.pins)
        record=dict(schema='02-acknowledgments/1',prior=older,receipts=latest,unique_upstream_sources=len(sources),
            pins=pins.pins,limits='Each purpose was verified separately. No common signal release, live decision, automatic job or positions.',
            main_portal_verified=False,historical_signal=False,current_picks=False,active_schedule=False)
        output=DATA/'joint-01.json'
        if not output.exists():put(output,encode(dict(record,recorded_at=utc())))
        stored=json.loads(output.read_bytes())
        stored.pop('recorded_at')
        require(stored==record,'receipt drift')
        print(digest(output),len(sources),[(k,len(v['events'])) for k,v in {**older,**latest}.items()])
if __name__=='__main__':main()
