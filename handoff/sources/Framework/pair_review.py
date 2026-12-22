"""Only on explicit local request. Hash raw archives opaquely. Project 2019/20 rows only."""
from datetime import datetime,timezone
from fractions import Fraction
from pathlib import Path
from collections import Counter
import clocks,personal as h,receipt as r,coverage02,read_guard,share_units,versions,journal,issuer_review
from personal import ensure as ck
PIN='f7e9528aa443a612578913d842452d3c1628ff21f9c36774930fdd93ca7e9334'
BASE='Data/issuer_pair_v1/'
def one(rows):
    rows=list(rows)
    ck(len(rows)==1,'not unique')
    return rows[0]

def read(name,key):
    raw=r.raw_file(r.ROOT,BASE+name)
    ck(r.sha(raw)==key,'withdrawal or drift')
    return r.parse(raw)

def gate(m,c):
    a=c['access']
    raw=r.raw_file(r.ROOT,'Data/entitlement-personal.json')
    auth=r.parse(raw)
    confirm=auth['confirmation']
    grant=auth['granted_scope']
    ck(a['verified_on']==auth['reviewed_on']<=datetime.now(timezone.utc).date().isoformat() and
       a['active_at_confirmation'] is confirm['active_as_confirmed'] is True,'confirmation mismatch')
    ck(grant['subscriber_only'] and grant['local_only'] and grant['scope_at_user_confirmation']
       and not any(grant[k] for k in ('current_candidate_permission','historical_signal_permission','public_distribution','organizational_use')),'scope mismatch')
    for expiry in (confirm['expiry_at'],a['paid_through']):
        if expiry is not None:ck(datetime.now(timezone.utc)<clocks.local(expiry),'expired subscription')
    ck(all(a[k] is False for k in ('cloud','export','renewal_assumed','raw_quotes_in_artifact')),'rights')
    ck(a['receipt']==m['summary']['sources_by_role']['entitlement']==r.sha(raw),'confirmation')
    ck(m['status']=='diagnostic_only' and m['purpose']=='issuer_pair_v1' and m['quality']=='C' and
       m['signal_available_at'] is m['withdrawn_at'] is None and all(v is False for v in m['permissions'].values()),'purpose')
    ck(m['allowed_uses']==['personal_action_date_reconciliation','historical_data_quality']
       and all(v is None or v is False for v in c['limits'].values()),'permissions')
    ck(c['totals']==m['summary']['counts'] and c['limits']==m['summary']['limits'],'summary')
    for arc in c['archives'].values():
        ck(arc['first_historical_receipt'] is None and arc['earlier_archive']<arc['later_archive'] and
           all(arc[k] in m['sources'].values() for k in ('earlier_sha256','later_sha256')),'archive binding')
    for role in ('issuer_v1','personal','diagnostics','sec'):
        ptr=r.raw_file(r.ROOT,'Data/'+role+'/current.json')
        ck(r.sha(ptr)==m['sources']['results/Windows-MVP/Data/'+role+'/current.json']
           and r.parse(ptr)['sha256']==m['summary']['sources_by_role'][role],'parent withdrawal')
        if role in ('issuer_v1','personal'):ck(r.sha(ptr)==(issuer_review.PIN if role=='issuer_v1' else h.ENTRY),'parent pairing')

def daily(ticker,bars,proof,split):
    ck(len(bars)==len(proof)==272,'daily denominator')
    diffs=set()
    for b,q in zip(bars,proof):
        d,op,hi,lo,cl,volume,adj,original,updated=b
        ck(q['date']==d and q['source_row_sha256']==h.digest_rows([ticker,*b]),'daily owner')
        n=split['new_per_old'] if ticker==split['symbol'] and d<split['first_adjusted_trade'] else 1
        ck(q['split_count']==n and q['actual_unadjusted_volume'] is None and q['quote_independently_verified'] is False,'no imputation')
        ck(q['source_updated_after_observation']==(updated>d),'revision')
        op,hi,lo,cl,adj,original=map(Fraction,(op,hi,lo,cl,adj,original))
        v=Fraction(share_units.shares(volume,share_units.ADJUSTED))
        ck(0<lo<=min(op,cl)<=max(op,cl)<=hi and min(adj,original,v)>0,'OHLC')
        delta=cl*n-original
        implied=v/n
        ratio=v*cl/original
        ck(implied.denominator==1 and Fraction(q['residual_in_unadjusted_usd_per_share'])==delta,'scaling')
        ck(q['exact_scaling']==(delta==0) and q['half_thousandth_after_split']==(abs(delta/n)==Fraction(1,2000)),'price check')
        ck(q['inferred_volume_integral']==(ratio.denominator==1) and q['price_inferred_volume_equals_split_implied']==(ratio==implied),'volume check')
        if delta:
            ck(n==4 and abs(delta)==Fraction(1,500) and ratio.denominator!=1,'unexplained residual')
            diffs.add(d)
    return diffs

def events(ticker,wire,proof,notes):
    ck(len(wire)==len(proof)==len(notes),'event count')
    seen=set()
    for day,kind,amount in wire:
        v=one(x for x in proof if x['source_row_sha256']==h.digest_rows([ticker,day,kind,amount]))
        note=one(x for x in notes if h.digest_rows(x)==v['announcement_sha256'])
        ck(v['announcement_sha256'] not in seen and v['declared']==note['declared'] and note['kind']==v['kind'],'action owner')
        seen.add(v['announcement_sha256'])
        if kind=='split':
            ck(note['kind']=='split' and note['first_adjusted_trade']==day and Fraction(amount)==note['new_per_old'],'split')
            role='first_split_trade'
        else:
            ck(kind=='dividend' and note['kind']=='cash' and note['declared']<day<note['record'],'payment interval')
            ck(Fraction(amount)*note['split_divisor']==Fraction(note['nominal_usd_per_share']) and v['amount_basis_match'],'divisor')
            ex=note['issuer_ex_date']
            ck(ex is None or ex==day,'ex date')
            role='issuer_ex_date' if ex else 'within_declaration_record_interval_only'
        ck(v['date_independently_matched']==(role!='within_declaration_record_interval_only') and v['date_evidence']==role,'date roles')
        ck(v['first_public_at'] is v['actual_entitlement'] is v['first_historical_receipt'] is None and v['ex_date_certified_for_signal'] is False,'no claims')

def lane(key,b,old,cal,bars,actions,notes,diffs):
    long=key=='long'
    obs='2020-10-30' if long else '2020-11-25'
    win=clocks.window(key,obs,cal)
    days=list(clocks.inputs(dict(line=key,**win),cal))
    start,end=days[0],win['cutoff'][:10]
    ck(b['observation']==obs and b['input_dates']==days and b['required']==len(days) and b['cutoff_ny']==win['cutoff'] and b['lock_plan']==win['signal'],'lane dates')
    ck(clocks.local(b['lock_utc'])==clocks.local(win['signal']) and clocks.local(b['cutoff_utc'])==clocks.local(win['cutoff']),'offset')
    ck(b['input_field']==old['basis']==('closeadj' if long else 'close') and b['rule']==old['rule'] and b['definition']==old['version'],'price basis')
    ck(b['actual_availability'] is b['signal_available_at'] is None and not b['eligible'] and b['hold']==b['exit']=='undetermined','use')
    ck(b['rows_to_cutoff']==sum(start<=x[0]<=end for x in bars),'cutoff sessions')
    subset=[x[:-2]+x[-1:] for x in bars if x[0] in days]
    wire=[x for x in actions if start<=x[0]<=end]
    ck(h.digest_rows(subset)==old['sha256_input_rows']==b['archive_input_hash'] and h.digest_rows(wire)==old['sha256_event_rows']==b['archive_event_hash'],'line ownership')
    ck(b['events_in_archive']==dict(Counter('cash_distribution' if x[1]=='dividend' else 'split' for x in wire)),'events')
    ck(sorted(set(days)&diffs)==b['split_close_nonidentity_dates'] and b['split_close_nonidentity_is_not_closeadj_test']==long,'price roles')
    def role(d):
        if not d:return 'unknown'
        if d<start:return 'before_input'
        if d<=days[-1]:return 'in_input_span'
        return 'after_input_to_cutoff' if d<=end else 'later_schedule_only'
    wanted=[]
    for e in notes:
        cols=('declared','record')+(('payable','issuer_ex_date') if e['kind']=='cash' else ('effected','first_adjusted_trade'))
        if e['declared']>end or not any(e[k] and e[k]>=start for k in cols):continue
        wanted.append(dict(kind=e['kind'],declared=e['declared'],date_roles={k:role(e[k]) for k in cols},payment_verified=None,entitlement=None))
    ck(sorted(wanted,key=h.digest_rows)==sorted(b['issuer_calendar_diagnostics'],key=h.digest_rows),'schedule')
    return len(set(days)&diffs)

def reconcile(c,refs):
    import pyarrow.parquet as pq
    def path(end):return one(p for k,(p,_) in refs.items() if k.endswith('/'+end))
    def records(name):return r.parse(path(name).read_bytes())['records']
    def fetch(end,cols,filters):
        return pq.read_table(path(end),columns=cols.split(),filters=filters,use_threads=False).to_pylist()
    notes=records('actions.json')
    filings=records('filings.json')
    personal=records('checks.json')
    sec=records('fields.json')
    split=one(x for x in notes if x['kind']=='split')
    cal=clocks.schedule()
    span=[d for d in cal if '2019-10-31'<=d<='2020-11-27']
    ck(len(c['records'])==len({x['identity']['id_sha256'] for x in c['records']})==2,'identity count')
    master=fetch('master.parquet','ticker security_id permaticker cik issuers classes cik_size',[('price_role','=','stocks')])
    totals=Counter()
    owners=[]
    for rec in c['records']:
        i=rec['identity']
        ticker=i['symbol']
        annual=one(v for v in sec if v['symbol']==ticker)
        old=one(v for v in personal if v['symbol']==ticker)
        company=one(v for v in master if v['cik'] and v['cik'].isdigit() and int(v['cik'])==int(i['cik']))
        ck(company['ticker']==ticker and company['issuers']==company['classes']==company['cik_size']==1,'master')
        ck(int(annual['cik'])==int(i['cik']) and annual['accession']==i['original_accession']==old['sec_reference'],'filing')
        ck(r.sha(company['security_id'].encode())==i['id_sha256']==old['id_sha256'] and r.sha(company['permaticker'].encode())==i['permanent_vendor_key_sha256']==old['permanent_vendor_key_sha256'],'owner')
        ck(i['continuous_eligibility'] is None and not i['security_id_at_cutoff_verified'] and i['vendor_key_matched'],'unverified membership')
        matched=[x for x in filings if x['symbol']==ticker and int(x['cik'])==int(i['cik'])]
        ck(len(matched)==5 and sorted(zip(i['observations'],i['filing_contexts'],strict=True))==sorted((x['accession'],x['context']) for x in matched),'contexts')
        bars=[];wire=[]
        filters=[('ticker','=',ticker),('date','>=',span[0]),('date','<=',span[-1])]
        for year in ('2019','2020'):
            for freq,cols,out in [('1D','date open high low close volume closeadj closeunadj lastupdated',bars),('event','date action value',wire)]:
                rows=fetch('frequency='+freq+'/year='+year+'/data_0.parquet',cols,filters)
                out.extend([row[k] for k in cols.split()] for row in rows)
        bars.sort();wire.sort()
        ck([x[0] for x in bars]==span,'calendar')
        for table,keys,rows in [('stocks','date',bars),('actions','date action',wire)]:
            statuses=[]
            for year in ('2019','2020'):
                statuses+=fetch(table+'/year='+year+'/版本影响.parquet',keys+' revision field_mask vendor_first_available eligible',filters)
            ck(sorted([q[k] for k in keys.split()] for q in statuses)==[x[:len(keys.split())] for x in rows],'revision ownership')
            ck(all(q['revision']=='UNCHANGED' and q['field_mask'] is q['vendor_first_available'] is None
                   and q['eligible'] is False for q in statuses),'revision status')
        diffs=daily(ticker,bars,rec['daily_basis'],split)
        owned=[x for x in notes if x['symbol']==ticker]
        events(ticker,wire,rec['actions'],owned)
        totals.update(daily_observations=len(bars),different_close_scaling=len(diffs),exact_close_scaling=len(bars)-len(diffs),
                      fractional_ratio_imputed_volume=len(diffs),volume_ratio_difference=len(diffs),public_events_matched=len(wire),
                      explicit_date_matches=sum(x['date_independently_matched'] for x in rec['actions']))
        for key in ('long','short'):
            totals[key+'_close_scaling_differences']+=lane(key,rec['lanes'][key],old['lines'][key],cal,bars,wire,owned,diffs)
        owners.append(dict(record=h.digest_rows(rec),daily=h.digest_rows(rec['daily_basis']),events=h.digest_rows(rec['actions']),
                           long=h.digest_rows(rec['lanes']['long']),short=h.digest_rows(rec['lanes']['short'])))
    ck(dict(totals)==c['totals'],'aggregate')
    return dict(totals=dict(totals),owners=sorted(owners,key=lambda v:v['record']))

def audit(cache,mutate=None):
    journal.check()
    with r.shared(),read_guard.capture():
        ptr=read('current.json',PIN)
        m=read(ptr['manifest'],ptr['sha256'])
        ck(m['batch_id']==ptr['batch_id'] and len(m['sources'])==116,'batch')
        c=read(ptr['manifest'].rsplit('/',1)[0]+'/checks.json',m['files']['checks.json'])
        if mutate:mutate(c)
        gate(m,c)
        refs={k:coverage02.source(k,v,cache) for k,v in m['sources'].items()}
        result=reconcile(c,refs)
        gate(m,c)
        ck(read('current.json',PIN)==ptr,'pointer')
        read_guard.verify()
        return dict(**result,batch=ptr['batch_id'],manifest=ptr['sha256'],payload=m['files']['checks.json'],entry=PIN,
                    sources=len(refs),date=c['access']['verified_on'],grade='C',current=False,ranking=False,holdings=False,
                    account_live_check=False,renewal_assumed=False,actual_volume=None,first_receipt=None,eligibility=None,signal=None)


def manual():
    import os
    cache={}
    start=datetime.now(timezone.utc).isoformat()
    result=audit(cache)
    second=datetime.now(timezone.utc).isoformat()
    ck(result==audit(cache),'second read mismatch')
    root=Path(__file__).resolve().parent
    programs={k:r.sha(r.raw_file(root,k)) for k in ['pair_review.py','coverage02.py','issuer_review.py','personal.py','clocks.py','share_units.py','receipt.py','versions.py','journal.py','read_guard.py','Check-Pair.cmd']}
    task=r.sha(versions.encode([programs,result]))
    doc=dict(task=task,program=programs,checks=[start,second],completed=datetime.now(timezone.utc).isoformat(),review=result)
    data=versions.encode(doc)
    dest=root/('01-issuer-pair-receipt-'+r.sha(data)[:16]+'.json')
    with r.shared():
        ck(all(coverage02.signature((r.ROOT.parent if name.startswith('results/') else r.ROOT.parents[2]/'project').joinpath(name.split('/',1)[1]).stat())==stamp for name,(stamp,_) in cache.items()),'source drift')
        ptr=read('current.json',PIN)
        manifest=read(ptr['manifest'],ptr['sha256'])
        gate(manifest,read(ptr['manifest'].replace('manifest.json','checks.json'),manifest['files']['checks.json']))
        with dest.open('xb') as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        ck(r.parse(dest.read_bytes())==doc,'readback')
    print('Local archive checks only. No live subscription check. No ranking, holdings or actual volume.')
    print(dest.name,r.sha(data),task)
    print(result['totals'])

if __name__=='__main__':
    import sys
    if sys.argv[1:]!=['--manual']:raise SystemExit('Use Check-Pair.cmd for a local manual check.')
    try:manual()
    except Exception as e:
        print('Unavailable. Check local subscription confirmation, sources and release version.')
        raise SystemExit(1) from None
