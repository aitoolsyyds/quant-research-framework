"""Read-only same-batch evidence. In-memory counterexamples only."""
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch
import portal,issuer_review as u,read_guard,receipt as r,versions,journal

reader=portal.reader
first=reader.refresh()
good=first['issuer']
assert good['state']=='observation' and good['timing_qualified']==0 and good['sources']==51
assert not any(good[k] for k in ('eligibility','ranking','positions','signal','execution'))
with r.shared(),read_guard.capture():
    ptr=r.parse(u.fetch('current.json',u.PIN))
    m=r.parse(u.fetch(ptr['manifest'],ptr['sha256']))
    name='releases/'+ptr['batch_id']+'/'
    f,a=[r.parse(u.fetch(name+n,m['files'][n]))['records'] for n in ('filings.json','actions.json')]
    refs={k:u.coverage02.source(k,v,reader.source_cache) for k,v in m['sources'].items()}
    for case in ['same_total','nominal','payable','first_receipt','wrong_period','date_override']:
        ff,aa=deepcopy(f),deepcopy(a)
        if case=='same_total':ff[0]['symbol'],ff[1]['symbol']=ff[1]['symbol'],ff[0]['symbol']
        if case=='nominal':aa[0]['normalized_usd_per_share']=aa[0]['nominal_usd_per_share']
        if case=='payable':aa[-1]['issuer_ex_date']=aa[-1]['payable']
        if case=='first_receipt':ff[0]['first_local_at']=ff[0]['accepted_utc']
        if case=='wrong_period':ff[1]['period_end']=ff[0]['period_end']
        if case=='date_override':
            target=next(x for x in ff if x['filing_date_conflict'])
            target['filed']=target['notes_filed']
        try:u.compare(ff,aa,m,refs)
        except ValueError:pass
        else:raise AssertionError(case)
    original=r.raw_file
    for case in ('current.json','manifest.json','actions.json','filings.json','index.html','reread'):
        hits=[]
        def changed(root,path,*args):
            raw=original(root,path,*args)
            if path.startswith(u.ROOT) and path.endswith('current.json' if case=='reread' else case):
                hits.append(path)
                if case!='reread' or len(hits)==2:return raw+b' '
            return raw
        with patch.object(r,'raw_file',changed):
            assert u.manual(reader.source_cache)=={'state':'unavailable'} and hits
    read_guard.verify()
    filings=[{k:b[k] for k in ('accession','sec_archive','form','accepted_ny','archive_accepted_ny','filed','notes_filed','period_end','archive_period','first_local_at','first_public_at','signal_available_at')}|dict(owner=r.sha(versions.encode(b))) for b in f]
    actions=[{k:v for k,v in b.items() if k in ('kind','declared','record','issuer_ex_date','payable','effected','first_adjusted_trade','execution_confirmed','first_historical_receipt','signal_available_at')}|dict(owner=r.sha(versions.encode(b))) for b in a]
with patch.object(u,'PIN','0'*64):
    bad=reader.refresh()
    assert bad['issuer']=={'state':'unavailable'} and bad['task']!=first['task']
    assert bad['research']==first['research'] and bad['gaps']==first['gaps']
last=reader.refresh()
assert first['task']==last['task'] and first['checked']!=last['checked'] and last['issuer']==good
assert first['version_key']==last['version_key'] and not last['candidates'] and last['hold']=='pending'
events=[e for e in portal.public_history() if e['checked'] in (first['checked'],last['checked'])]
assert len(events)==2 and all(e['integrity']=='verified' and 'issuer' not in e and e['audit']['issuer_digest']==r.sha(versions.encode(good)) for e in events)
out=dict(issuer=good,program=first['code'],task=first['task'],version=first['version_key'],checks=[e['checked'] for e in events],filings=filings,actions=actions,negative_cases=13)
raw=versions.encode(out)
path=Path('01-issuer-receipt-'+r.sha(raw)[:16]+'.json')
with path.open('xb') as stream:stream.write(raw)
assert r.parse(path.read_bytes())==out
print(path,r.sha(raw),first['task'],len(filings),len(actions),'13 negatives and paired restoration passed')
