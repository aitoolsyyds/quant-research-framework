"""Subscriber-local retrospective field checks for the predeclared SEC reference pair. No live or historic picks."""
from decimal import Decimal,localcontext
from source02 import *
import leaf02
from pathlib import Path
from collections import Counter
from verify_01 import EXPECTED
PLAN='7f405c9be8fa6c6f1bc5f6d370d64cb839f53d28412f0fa52678062578314fda'
RIGHTS='031bbfac13e98bf003001f1f3815a094bdc5d5a42dd10223352ee2080fa32525'
RECEIPT='ebf19e78b683dc7780f7ce8a4bd50b3bf576fac3e0b0bae5660d684b80b33061'
SCOPE=('personal_archive_arithmetic','historical_data_quality')
def personal_checks():
    storage()
    require(leaf02.SCOPES.setdefault('personal',SCOPE)==SCOPE,'purpose collision')
def permit(p,s):
    confirm=s['confirmation']
    grants=s['granted_scope']
    require(confirm['active_as_confirmed'] is True and confirm['statement']=='仅订阅人本人在本机作个人研究，订阅仍有效','subscriber confirmation unavailable')
    require(grants['subscriber_only'] and grants['local_only'] and grants['scope_at_user_confirmation'],'local use only')
    require(not any(grants[k] for k in ('current_candidate_permission','historical_signal_permission','public_distribution','organizational_use',
                          'export','cloud','model_upload','automatic_refresh','after_expiry_retention')),'scope expansion')
    require(set(grants['sources'])=={'stocks','actions','tickers','fundamentals'} and p['sources']['personal']==RIGHTS,'covered tables')
def bind_parent(src,kind,pin):
    root=DATA/kind
    ep=root/'current.json'
    parent=leaf02.checked(kind,pin,False)
    ptr=src.read(ep,digest(ep))
    require(ptr['sha256']==pin and ptr['batch_id']==parent['batch_id'],'upstream')
    path=src.pin(root/ptr['manifest'],pin)
    for f,h in parent['files'].items():src.pin(path.with_name(f),h)
    return parent,path
def reference(src,master,p):
    k='results/'+str(p.relative_to(ROOT))
    return src.pin(p,master['sources'][k])
def rights(src,plan,diag):
    current=src.read(DATA/'entitlement-personal.json',RIGHTS)
    permit(plan,current)
    record=src.read(DATA/'entitlement-evidence.json',current['prior_evidence']['sha256'])
    require(all(record['evidence'][k] for k in ('monthly','personal','full_history','payment','active_at_purchase')),'plan evidence')
    old=reference(src,diag,ADM/'quality-v2.1-r1/许可核实/20261213-条款与账户证据.json')
    sources=json.loads(old.read_bytes())['source_files']
    require(sorted(r['sha256'] for r in sources)==sorted(current['terms']['captured_document_sha256']),'terms evidence')
    for v in sources:src.pin(disk(v['file']),v['sha256'])
    receipt=src.read(MVP/'Framework/02-diagnostics-receipt-ed23cbc42efeb3d7.json',RECEIPT)
    require(receipt['rights']==RIGHTS and receipt['sha256']==plan['sources']['diagnostics'] and not receipt['rank'] and not receipt['current'],'receipt')
    return dict(scope='only the active individual subscriber, on this local machine, personal nonprofessional use',verified_on=current['reviewed_on'],
        active_at_confirmation=True,paid_through=None,renewal_assumed=False,source_url=current['terms']['url'],receipt=RIGHTS,
        stop_on='subscription ends, revocation, different audience or purpose, unresolved change',export=False,cloud=False,raw_quotes_in_artifact=False)
def context(src):
    plan=src.read(DATA/'personal-scope.json',PLAN)
    with locked(MVP,False):
        diag,dp=bind_parent(src,'diagnostics',plan['sources']['diagnostics'])
        sec,sp=bind_parent(src,'sec',plan['sources']['sec'])
        require(diag['summary']['primary']['sha256']==EXPECTED and diag['summary']['access']=='diagnostic_only','inherited permissions')
        scope=rights(src,plan,diag)
        reports=json.loads(sp.with_name('fields.json').read_bytes())['records']
        fields=json.loads(dp.with_name('fields.json').read_bytes())['columns']
        require([r['symbol'] for r in reports]==plan['scope']==['AAPL','MSFT'],'reference pair')
        for r in reports:
            require(r['share_class']=='common stock' and r['market']=='XNAS' and r['not_amendment'] and r['signal_available_at'] is None,'cover')
        source=src.read(DATA/'readback-sec-01.json','982efb722133b63559ac28da54e474aa6be8c39ef5a6f53e90e808db11315942')
        require(source['verification']['scope']['sha256']==plan['sources']['sec'],'receipt binding')
        for k in ('stocks','actions','tickers'):
            p=MARKET/k/SNAP/'manifest.json'
            meta=json.loads(reference(src,diag,p).read_bytes())
            reference(src,diag,RAW/ARCHIVES[k][0]/k/SNAP/(k+'.zip'))
            if k=='stocks':require(meta['sha256']==fields['closeadj']['snapshot_sha256']==fields['open_high_low_close']['snapshot_sha256'],'input metadata')
        reference(src,diag,DEFS)
    return plan,scope,reports,diag,dp,fields
def check_prices(items,sessions,rule):
    require([r[0] for r in items]==sessions and len(set(sessions))==len(sessions)==rule['required'],'full dates')
    require(sessions[0]==rule['first'] and sessions[-1]==rule['last'] and sessions[-1]<=rule['observation']<='2020-12-31','time limit')
    prices=[]
    for day,o,h,l,c,v,adj,updated in items:
        values=[Decimal(x) for x in (o,h,l,c,v,adj)]
        require(all(x.is_finite() and x>0 for x in values),'nonpositive or missing')
        op,hi,lo,cl,volume,ca=values
        require(lo<=min(op,cl)<=max(op,cl)<=hi,'OHLC')
        require(rule['field'] in ('close','closeadj') and updated,'basis')
        prices.append(ca if rule['field']=='closeadj' else cl)
    with localcontext() as ctx:
        ctx.prec=36
        val=prices[-1]/prices[0]-1
    return prices,val
def match_ratio(rule,prices,ratio,frozen):
    x,y,raw=frozen
    require(x==float(prices[0]) and y==float(prices[-1]),'spot')
    scale=100 if rule['rule']=='ROC10' else 1
    require(raw is not None and math.isclose(float(ratio),raw/scale,rel_tol=1e-10,abs_tol=1e-11),'units or archived ratio')
def pairs(src,plan,scope,reports,diag,dp,fields):
    db=duckdb.connect(':memory:',config={'threads':2,'memory_limit':'512MB','max_temp_directory_size':'0B','TimeZone':'America/New_York','temp_directory':str(DATA/'tmp')})
    def path(p):return str(reference(src,diag,p))
    try:
        mpath=path(MASTER/'master.parquet')
        tpath=path(MARKET/'tickers'/SNAP/'data.parquet')
        ppath=path(MASTER/'periods.parquet')
        fixed=path(Z/'开发段固定名单.parquet')
        files=[path(MARKET/'stocks'/SNAP/f'market=US/frequency=1D/year={yr}/data_0.parquet') for yr in (2019,2020)]
        eventfiles=[path(MARKET/'actions'/SNAP/f'market=US/frequency=event/year={yr}/data_0.parquet') for yr in (2019,2020)]
        out=[]
        for report in reports:
            ticker=report['symbol']
            # Select by unambiguous issuer + vendor security key, then check the SEC cover and ticker.
            sid,hint,perma,ccy,issuers,classes,linked=one(db.execute("""select m.security_id,m.ticker,m.permaticker,t.currency,m.issuers,m.classes,m.cik_size
             from read_parquet(?) m join read_parquet(?) t using(permaticker,ticker)
             where try_cast(m.cik as bigint)=? and m.price_role='stocks' and t."table"='stocks'""",[mpath,tpath,int(report['cik'])]).fetchall())
            require(ticker==hint and ccy=='USD' and issuers==classes==linked==1 and perma,'issuer / security identity')
            stable=sha(sid.encode())
            results={}
            for lane,rule in plan['lines'].items():
                daily=lane=='short'
                a=diag['summary']['lines'][lane]
                times=a['clock']
                days=times['input_sessions']
                obs=rule['observation']
                require(obs==times['observation'] and rule['rule']==a['rule'] and a['selection']=='blocked','clocks')
                require((daily and rule['field']=='close') or (not daily and rule['field']=='closeadj'),'field interpretation')
                require(one(db.execute('select ticker,outlier from read_parquet(?) where lane=? and sid=? and d=?',[fixed,lane,sid,obs]).fetchall())==(ticker,False),'frozen attribution')
                lock=times['cutoff'][:10]
                covered=one(db.execute("""select ticker,symbol_hint,venue_evidence,known_from,eligible,valid_from<=?,valid_to>?
                    from read_parquet(?) where security_id=? and valid_from<=? and valid_to>?""",[days[0],lock,ppath,sid,lock,days[0]]).fetchall())
                require(covered==(ticker,ticker,'LAST_VENUE_ONLY','','NO',True,True),'conflicting historical interval')
                values=json.loads(dp.with_name(lane+'.json').read_bytes())['keys']
                row=one(x for x in values if x['id_sha256']==stable)
                require(row['prices']['strict_window_diagnostic'] and row['scope']=='observation' and not row['eligible'] and not row['identity']['known_time'],'coverage')
                require(row['archive_delta']['stocks']=={'UNCHANGED':len(days)} and not row['events']['repeated_key'],'basis change')
                items=db.execute("""select date,open,high,low,close,volume,closeadj,lastupdated from read_parquet(?)
                   where ticker=? and date in (select unnest(?)) order by date""",[files,ticker,days]).fetchall()
                prices,ratio=check_prices(items,days,rule)
                col='roc_raw' if daily else 'momentum_raw'
                frozen=one(db.execute('select x,y,'+col+' from read_parquet(?) where d=? and sid=? and freq=?',
                   [path(Y/('每日诊断.parquet' if daily else '月末诊断.parquet')),obs,sid,lane]).fetchall())
                match_ratio(rule,prices,ratio,frozen)
                events=db.execute("""select date,action,value from read_parquet(?) where ticker=? and date between ? and ? order by all""",
                        [eventfiles,ticker,days[0],lock]).fetchall()
                require(all(e[1] in ('dividend','split') and e[2] for e in events),'event review')
                labels=Counter('cash_distribution' if e[1]=='dividend' else 'split' for e in events)
                require(dict(labels)==row['events']['categories'] and row['archive_delta']['actions']==({'UNCHANGED':len(events)} if events else {}),'unreconciled event')
                results[lane]=dict(rule=rule['rule'],version=a['definition'],observation=obs,input_sessions=days,
                   basis=rule['field'],unit='ratio',expression='last/first-1',snapshot_ratio=format(ratio,'.10f'),
                   sha256_input_rows=sha(encode(items)),sha256_event_rows=sha(encode(events)),observed_events=dict(labels),
                   full_ohlcv_check=len(items),volume_positive=True,snapshot_comparison='same in both examined archives',
                   archive_fetched=fields['closeadj']['snapshot_obtained_at'],updates_after_lock=sum(i[-1]>lock for i in items),
                   source_snapshot=SNAP,quoted_fields_distributed=False,
                   planned_lock=times['cutoff'],historical_available_at=None,first_public_at=None,historical_first_received_at=None,
                   signal_available_at=None,eligible=False,natr14='unknown',hold='undetermined',exit='undetermined')
            out.append(dict(symbol=ticker,id_sha256=stable,permanent_vendor_key_sha256=sha(perma.encode()),sec_reference=report['accession'],
                issuer=report['issuer'],cik=report['cik'],record_key=report['identity_key'],continuous_membership=False,
                membership='original SEC cover only, prior daily exchange not certified',lines=results))
        return out
    finally:db.close()
def build():
    personal_checks()
    src=Sources()
    for p in ['archive02.py','archive_view.py','source02.py','prepare.py','verify_01.py','refresh02.py']:src.code(p)
    plan,scope,reports,diag,dp,fields=context(src)
    output=pairs(src,plan,scope,reports,diag,dp,fields)
    summary=dict(schema='local-archive-arithmetic/1',checks=4,unique_symbols=2,expected_points=46,plan=PLAN,rights=scope,quality='C',
           inputs=plan['sources'],intended_use='retrospective snapshot arithmetic only',rank=False,not_a_list=True,
           temporal_status='unavailable at historical decision times on available evidence',method_status='unvalidated',live=False,
           alerts=['no proof of first receipt','continuous qualification unknown','action occurrence is not proof of full event history'])
    require(sum(t['full_ohlcv_check'] for r in output for t in r['lines'].values())==summary['expected_points'],'sample completeness')
    from archive_view import render
    return src,{'checks.json':encode(dict(summary,records=output)),'index.html':render(output,scope)},summary
if __name__=='__main__':
    import argparse
    pp=argparse.ArgumentParser()
    pp.add_argument('--publish-initial',action='store_true')
    args=pp.parse_args()
    src,files,summary=build()
    if args.publish_initial:print(leaf02.release('personal',src,files,summary))
    else: print('offline checks',summary['checks'],summary['expected_points'],len(src.pins))
