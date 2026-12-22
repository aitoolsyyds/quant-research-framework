"""Cross-check the issuer and subscription records under the original local personal scope, without releasing raw quotes."""
from issuer_v1.basis import *
from archive02 import personal_checks,reference,rights,PLAN,RIGHTS
from riskv2_02 import get_parent,agree,PKEY,DKEY,SEC_SHA,version,VERSION
from source02 import MARKET,MASTER,SNAP,getfile,calendar
PUBLIC_SHA='a43114220e8f9dcd97680e1528d5f18da8e4e30007131f6b9f6286b4d82afe7e'
UNIT_SHA='4a93b43d43909916347515698d6db3a374699a1fe0af321133803a641e5b862d'
def base(src):
    personal_checks()
    agree(src)
    for k in ['prepare.py','riskv2_02.py','archive02.py','versions02.py','joint02.py','issuer_v1/basis.py','issuer_v1/pair.py']:src.code(k)
    fixed(src)
    src.pin(MVP/'Framework/01-调整股数接收-v1.md',UNIT_SHA)
    scope=src.read(DATA/'personal-scope.json',PLAN)
    dm,dp=get_parent(src,'diagnostics',DKEY)
    right=rights(src,scope,dm)
    pm,pp=get_parent(src,'personal',PKEY)
    sm,sp=get_parent(src,'sec',SEC_SHA)
    im,ip=get_parent(src,PUBLIC,PUBLIC_SHA)
    for key,h in im['sources'].items():
        bucket,path=key.split('/',1)
        require(bucket in ('project','results'),'root')
        src.pin((ROOT if bucket=='results' else PROJECT)/path,h)
    sec=src.read(sp.with_name('fields.json'),sm['files']['fields.json'])['records']
    personal=src.read(pp.with_name('checks.json'),pm['files']['checks.json'])['records']
    events=src.read(ip.with_name('actions.json'),im['files']['actions.json'])['records']
    filings=src.read(ip.with_name('filings.json'),im['files']['filings.json'])['records']
    require(src.pin(ip.with_name('index.html'),im['files']['index.html']).read_bytes()==validate(filings,events),'public index')
    require([v['symbol'] for v in personal]==scope['scope']==['AAPL','MSFT'],'personal plan')
    sessions,_=calendar(src)
    dates=[d for d in sessions if '2019-10-31'<=d<='2020-11-27']
    require(len(dates)==272 and dates==sorted(set(dates)),'range')
    return dm,right,sec,personal,filings,events,sessions,dates
def markets(src,dm):
    md={}
    files={}
    checks={}
    version_def=src.read(VERSION/'范围.json','12492fd7d79c285fa4d6a04081a9ec055fd8260621bc6786019d8ec21ad595b3')
    require(version_def['eligible'] is False and version_def['first_known'] is None,'version evidence drift')
    src.pin(PROJECT/'tools/金融数据中心/market_timing.py',version_def['program'])
    epochs={}
    for name in ('stocks','actions'):
        meta=json.loads(reference(src,dm,MARKET/name/SNAP/'manifest.json').read_bytes())
        md[name]=meta
        files[name]=[getfile(src,md,name,year) for year in (2019,2020)]
        checks[name]=version(src,name,[2019,2020])
        info=version_def['tables'][name]
        require(meta['sha256']==info['new_sha256'] and info['fields']==(['open','high','low','close','volume','closeadj','closeunadj','lastupdated'] if name=='stocks' else ['value']),'source fields')
        require(datetime.fromisoformat(info['last'])>datetime.fromisoformat(info['first']) and datetime.fromisoformat(info['first']).year>2020,'not historical receipt')
        epochs[name]=dict(earlier_archive=info['first'],later_archive=info['last'],earlier_sha256=info['old_sha256'],
              later_sha256=info['new_sha256'],fields=info['fields'],first_historical_receipt=None)
    src.pin(DEFS,'05ddc5b62e249f3057e3d534c1bb095f038ba8e48b691b30835df6482abeeedf')
    with DEFS.open(encoding='utf-8-sig') as f:
        units={q['indicator']:(q['title'],q['unittype']) for q in csv.DictReader(f) if q['table']=='stocks'}
    require(all('Split Adjusted' in units[q][0] and units[q][1]=='USD/share' for q in ['open','high','low','close']) and
        units['volume']==('Volume - Split Adjusted','numeric') and units['closeunadj']==('Close Price - Unadjusted','USD/share') and
        'Dividends and Spinoffs' in units['closeadj'][0] and units['closeadj'][1]=='USD/share','units')
    files['master']=str(reference(src,dm,MASTER/'master.parquet'))
    files['ticker']=str(reference(src,dm,MARKET/'tickers'/SNAP/'data.parquet'))
    files['periods']=str(reference(src,dm,MASTER/'periods.parquet'))
    return files,checks,epochs
def assign(db,files,p,sec,filings):
    tag=p['symbol']
    cik=p['cik']
    annual=only((r for r in sec if r['accession']==p['sec_reference']),'reference accession')
    cross=[r for r in filings if r['cik']==cik]
    require(len(cross)==5 and all(r['market']=='XNAS' and r['symbol']==tag and r['security_membership_interval'] is None for r in cross),'issuer cover set')
    same=only((r for r in cross if r['accession']==annual['accession']),'annual cover')
    require(same['original_check']['sha256']==annual['sha256'] and same['context']==annual['cover_context'] and
        annual['identity_key']==p['record_key'] and annual['cik']==cik and annual['symbol']==tag and not p['continuous_membership'],'anchored 10-K')
    keys=db.execute("""select m.security_id,m.ticker,m.permaticker,t.currency,m.issuers,m.classes,m.cik_size
           from read_parquet(?) m join read_parquet(?) t using(permaticker,ticker)
           where try_cast(m.cik as bigint)=? and m.price_role='stocks' and t."table"='stocks'""",[files['master'],files['ticker'],int(cik)]).fetchall()
    sid,symbol,perma,currency,issuers,classes,links=only(keys,'security crosswalk')
    require(symbol==tag and currency=='USD' and issuers==classes==links==1 and
       sha(sid.encode())==p['id_sha256'] and sha(perma.encode())==p['permanent_vendor_key_sha256'],'security key mismatch')
    intervals=db.execute("""select ticker,symbol_hint,venue_evidence,known_from,eligible,valid_from<='2019-10-31',valid_to>'2020-11-27'
         from read_parquet(?) where security_id=? and valid_from<='2020-11-27' and valid_to>'2019-10-31'""",[files['periods'],sid]).fetchall()
    require(intervals==[(tag,tag,'LAST_VENUE_ONLY','','NO',True,True)],'review any eligibility or exchange change')
    return dict(cik=cik,symbol=tag,id_sha256=p['id_sha256'],permanent_vendor_key_sha256=p['permanent_vendor_key_sha256'],
        original_accession=annual['accession'],observations=[v['accession'] for v in cross],filing_contexts=[v['context'] for v in cross],
        vendor_key_matched=True,venue_evidence='LAST_VENUE_ONLY',continuous_eligibility=None,security_id_at_cutoff_verified=False)
def raw(db,files,checks,s):
    result={}
    for name in ('stocks','actions'):
        condition=" where ticker=? and date between '2019-10-31' and '2020-11-27' order by all"
        cols='date,open,high,low,close,volume,closeadj,closeunadj,lastupdated' if name=='stocks' else 'date,action,value'
        labels='date' if name=='stocks' else 'date,action'
        rs=db.execute('select '+cols+' from read_parquet(?)'+condition,[files[name],s]).fetchall()
        versioned=db.execute('select '+labels+',revision,field_mask,vendor_first_available,eligible from read_parquet(?)'+condition,[checks[name],s]).fetchall()
        n=1 if name=='stocks' else 2
        require([r[:n] for r in rs]==[v[:n] for v in versioned] and all(v[n:]==('UNCHANGED',None,None,False) for v in versioned),'version change or first receipt evidence')
        result[name]=rs
    return result['stocks'],result['actions']
def pair(src):
    dm,right,sec,personal,filings,events,sessions,dates=base(src)
    files,checks,epochs=markets(src,dm)
    split=only((v for v in events if v['kind']=='split'),'disclosed split')
    combined=[]
    totals=Counter()
    with engine() as db:
        for p in personal:
            identity=assign(db,files,p,sec,filings)
            s=p['symbol']
            bars,wire=raw(db,files,checks,s)
            announcements=[e for e in events if e['symbol']==s]
            paired=event_pairs(s,announcements,wire)
            daily=cells(s,bars,dates,split)
            lanes={lane:check_lane(a,bars,wire,dates,sessions,daily,announcements) for lane,a in p['lines'].items()}
            missing=[r for r in daily if not r['exact_scaling']]
            require(all(r['half_thousandth_after_split'] for r in missing),'residual class')
            totals.update(daily_observations=len(daily),exact_close_scaling=len(daily)-len(missing),different_close_scaling=len(missing),
                 fractional_ratio_imputed_volume=sum(not r['inferred_volume_integral'] for r in daily),
                 volume_ratio_difference=sum(not r['price_inferred_volume_equals_split_implied'] for r in daily),
                 public_events_matched=len(paired),explicit_date_matches=sum(r['date_independently_matched'] for r in paired),
                 long_close_scaling_differences=len(lanes['long']['split_close_nonidentity_dates']),
                 short_close_scaling_differences=len(lanes['short']['split_close_nonidentity_dates']))
            combined.append(dict(identity=identity,lanes=lanes,actions=paired,daily_basis=daily))
    require(len(combined)==len({r['identity']['id_sha256'] for r in combined})==2,'counterparty identity')
    require((totals['daily_observations'],totals['public_events_matched'],totals['explicit_date_matches'])==(544,11,6),'new evidence')
    return dict(schema='02-subscriber-issuer-reconciliation/1',limits=LIMITS,access=right,archives=epochs,totals=dict(totals),records=combined,
            public_example=example(src),field_policy='Retain supplied decimal prices. Never substitute closeunadj, close, closeadj or imputed volume for one another.',
            policy_sha256=UNIT_SHA,snapshot=SNAP)
def produce():
    src=Sources()
    result=pair(src)
    summary=dict(version='02-issuer-personal-20261222-v1',scope='AAPL and MSFT, original personal pairs. Local active subscriber only.',
        sources_by_role=dict(issuer_v1=PUBLIC_SHA,personal=PKEY,sec=SEC_SHA,diagnostics=DKEY,entitlement=RIGHTS),counts=result['totals'],
        methods_validated=False,availability=None,limits=LIMITS,archive_only=True,
        unverified=['actual volume','source rounding policy','daily listing and exits','public timestamps','historical receipt','action version and beneficiary',
             'issuer ex date for Apple','independent price or tape','current rights','real risk level','live signal'])
    return src,{'checks.json':encode(result)},summary
if __name__=='__main__':
    storage()
    parser=argparse.ArgumentParser()
    parser.add_argument('--publish',action='store_true')
    args=parser.parse_args()
    src,files,summary=produce()
    print('diagnostic',summary['counts'],len(src.pins))
    if args.publish:
        ptr,state=release(MATCH,src,files,summary)
        print(state,ptr)
