"""Independent, local field reconciliation. Never expose quotes, metrics, or individual results."""
from collections import Counter
from decimal import Decimal,localcontext
import math,json,statistics,sys
from pathlib import Path
import pyarrow.parquet as pq
import share_units,portal,coverage02,receipt as r,personal,clocks,risk_window as risk,journal
from personal import ensure,digest_rows
from audit_personal import only

PIN='e86c3a1975464011b88a45a3f334bbdbbb365ed1f499002b54359ea11cf63593'
PRIOR='93e42e622c78fa2e95a37591583f5ca4cc1cdbff0c4f9a89af5c482ff6bc6904'
def calculate(rows,days,unit):
    ensure(unit=='same split-adjusted USD, vendor split-adjusted share count','basis')
    ensure(len(days)>=20 and days[0]==risk.SEED and [x[0] for x in rows]==days,'prefix')
    with localcontext(risk.factors._CONTEXT):
        state=(0,Decimal(0),None)
        volume=[]
        for _,op,h,l,c,v in rows:
            op,h,l,c=map(Decimal,(op,h,l,c))
            volume.append(v)
            v=share_units.shares(v,share_units.ADJUSTED)
            ensure(all(x.is_finite() for x in (op,h,l,c,v)) and l<=op<=h and v>=0,'OHLCV')
            state=risk.factors._wilder(14,state,h,l,c)

        tail=volume[-20:]
        median,zero_days=share_units.median20(tail,share_units.ADJUSTED)
        tail=list(map(Decimal,tail))
        mid=sorted(tail)
        ensure(median==statistics.median(tail)==(Decimal(mid[9])+mid[10])/2,'volume median')
        return state[1],state[2],100*state[1]/state[2],zero_days

def negatives(rows,days,basis):
    for bad,u in [(rows[1:],basis),(rows[:100]+rows[101:],basis),(rows[::-1],basis),
            (rows[:-1]+[rows[-2]],basis),(rows,'unadjusted shares'),
            (rows[:-1]+[rows[-1][:4]+['0',rows[-1][-1]]],basis),
            (rows[:-1]+[rows[-1][:-1]+['-1']],basis)]:
        try:calculate(bad,days,u)
        except ValueError:pass
        else:raise AssertionError('negative accepted')
    zero=rows[:-1]+[rows[-1][:-1]+['0']]
    ensure(calculate(zero,days,basis)[3]>=1,'zero volume disappeared')

def audit():
    journal.check()
    raw=r.raw_file(r.ROOT,'Data/risk-evidence-v2.json')
    ensure(r.sha(raw)==PIN,'unreviewed release')
    doc=r.parse(raw)
    ensure(doc['reference_only'] is True and doc['published_for_signal'] is doc['numeric_display'] is False,'scope')
    cache={}
    refs={k:coverage02.source(k,v,cache) for k,v in doc['inputs'].items()}
    prior_raw=r.raw_file(r.ROOT,'Data/risk-evidence.json')
    ensure(len(refs)==73 and doc['schema']=='02-risk-evidence/2' and
           r.sha(prior_raw)==doc['previous_sha256']==PRIOR,'inputs')
    prior=r.parse(prior_raw)
    old=dict(prior['inputs'])
    old_rule=old.pop('results/Windows-MVP/Framework/rules.py')
    old['results/Windows-MVP/Framework/events/versions/'+old_rule]=old_rule
    ensure(len(old)==71 and all(doc['inputs'].get(k)==v for k,v in old.items())
           and doc['results']==prior['results'],'historical lineage')
    ensure(set(refs)-set(old)=={'results/Windows-MVP/Data/risk-evidence.json',
           'results/Windows-MVP/Data/riskv2_02.py'},'supplements')
    _,manifest,issuers,dependencies,_=personal.envelope(cache)
    ensure(doc['contract']==r.sha(r.raw_file(r.ROOT,'Framework/01-scope-v1.md')),'contract')
    ensure(r.sha(Path(risk.factors.__file__).read_bytes())==risk.PIN,'kernel')
    def file(end):return only(v for k,(v,_) in refs.items() if k.endswith(end))
    def scan(end,fields,filters):
        return pq.read_table(file(end),columns=fields.split(),filters=filters,use_threads=False).to_pylist()
    plan=r.parse(file('/scope-readback-v1.json').read_bytes())
    ensure(plan['framework']==doc['contract'] and plan['calendar']==clocks.PIN,'calendar')
    cal=clocks.schedule()
    lines={}
    ensure(set(doc['results'])=={'long','short'} and len(issuers)==2,'scope')
    for line,z in doc['results'].items():
        ref=plan['lines'][line]
        ensure(ref['local']==z['planned_clock'] and ref['utc']==z['planned_utc'] and ref['plan']==z['rule'],'clock')
        obs=z['observation']
        ensure(obs==ref['local']['observed'] and z['seed']==risk.SEED,'as of')
        days=risk.axis(cal,obs)
        ensure(len(days)==z['total_sessions'] and not z['actual_risk_available_count'] and z['actual_signal_at'] is None,'horizon')
        lock=ref['local']['signal']
        late=0
        for issuer,check in zip(issuers,z['observed_reference_pair'],strict=True):
            ensure(check['approval']=='field_check_only' and check['eligible_for_risk'] is False and
                   all(check[x] is None for x in ('available_at','risk_public_at','first_received_at')),'timing')
            symbol=issuer['symbol']
            ident=only(scan('/master.parquet','security_id permaticker cik',[('ticker','=',symbol),('price_role','=','stocks')]))
            sid=ident['security_id']
            ensure(check['issuer_cover']==issuer['sec_reference'] and int(ident['cik'])==int(issuer['cik']) and
                   r.sha(sid.encode())==issuer['id_sha256']==check['id_sha256'] and
                   r.sha(ident['permaticker'].encode())==issuer['permanent_vendor_key_sha256'],'identity')
            inputs={}
            for kind,freq,last,fields in [('stocks','1D',obs,'date open high low close volume'),
                                          ('actions','event',lock[:10],'date action value')]:
                records=[]
                revisions=[]
                filters=[('ticker','=',symbol),('date','>=',risk.SEED),('date','<=',last)]
                for yr in ('2018','2019','2020'):
                    records.extend(scan(f'frequency={freq}/year={yr}/data_0.parquet',fields,filters))
                    revisions.extend(scan(f'/{kind}/year={yr}/版本影响.parquet','date revision eligible vendor_first_available',filters))
                ensure(Counter(x['date'] for x in records)==Counter(x['date'] for x in revisions),'revision ownership')
                ensure(all(x['revision']=='UNCHANGED' and x['eligible'] is False and x['vendor_first_available'] is None for x in revisions),'revision scope')
                inputs[kind]=sorted(list(x.values()) for x in records)
            bars,events=inputs['stocks'],inputs['actions']
            ensure(digest_rows(bars)==check['series_digest'] and digest_rows(events)==check['action_digest'],'reconciliation')
            ensure(Counter(x[1] for x in events)==check['vendor_actions'],'events')
            frozen=only(scan('/'+obs[:7]+'.parquet','formula_version strict_known_at_proven seed_date prefix_sessions first_missing_day atr close modeled_natr_pct cutoff_utc',
                [('observation_date','=',obs),('security_id','=',sid)]))
            ensure(frozen['formula_version']==risk.VERSION and frozen['seed_date']==risk.SEED and frozen['strict_known_at_proven'] is False
                   and frozen['prefix_sessions']==len(days)==check['risk_window_count'] and frozen['first_missing_day'] is None,'version')
            cutoff=clocks.local(frozen['cutoff_utc'])
            ensure(cutoff==clocks.local(check['source_cutoff'])==clocks.local(check['source_cutoff_utc']) and
                   (cutoff>clocks.local(lock))==check['lagged_source_cutoff'],'late')
            late+=int(cutoff>clocks.local(lock))
            atr,close,natr,zeros=calculate(bars,days,check['basis'])
            ensure(all(math.isclose(float(x),frozen[k],rel_tol=1e-10,abs_tol=1e-11) for x,k in
                       [(atr,'atr'),(close,'close'),(natr,'modeled_natr_pct')]),'Wilder')
            ensure(check['liquidity_days']==20 and check['volume_window_start']==days[-20] and zeros==check['zero_days']
                   and check['median_method_crosscheck'] and check['natr14_matches_original'],'volume')
            negatives(bars,days,check['basis'])
        ensure(late==z['late_vs_plan'] and z['natr_checks']==2,'summary')
        lines[line]=dict(sessions=len(days),observed=obs,windows=2,late=late,available=0)
    personal.recheck(dependencies)
    ensure(all(coverage02.signature(f.stat())==sig for f,sig in refs.values()) and raw==r.raw_file(r.ROOT,'Data/risk-evidence-v2.json'),'changed')
    return dict(evidence=PIN,share_units=r.sha(Path('share_units.py').read_bytes()),program=r.sha(Path(__file__).read_bytes()),kernel=risk.PIN,contract=doc['contract'],
                input_count=len(refs),lines=lines,controls=32,personal_payload=manifest['files']['checks.json'],
                numeric_display=False,signal=False,current=False,rank=False,positions=False,scope='local_field_check_only')
if __name__=='__main__':
    with r.shared():
        proof=audit()
        out=json.dumps(proof,sort_keys=True,indent=2).encode()
        dest=Path('01-risk-check-'+r.sha(out)[:16]+'.json')
        if not dest.exists():
            with dest.open('xb') as f:f.write(out)
        ensure(dest.read_bytes()==out,'readback')
        print(dest,r.sha(out),proof['lines'])
