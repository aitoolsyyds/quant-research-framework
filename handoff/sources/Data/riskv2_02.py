"""No signals. Reconcile the real preselected pair, Wilder state and 20-session volume, plus whole denominator metadata."""
from archive02 import personal_checks,PLAN,RIGHTS,permit
from joint02 import CONTRACT,SIDE,PKEY,DKEY,SEC_SHA
from versions02 import VERSION,onlypin
from source02 import *
from leaf02 import checked
from decimal import Decimal,localcontext
from statistics import median
SEED='2018-01-02'
VER='PROJECT_STATE_SEED20180102_DAILY_v1'
SC='468dd87c303bfe34804b7aed11957abec8ee57697741f26e5a08147fee24ddd0'
def agree(src):
    src.pin(MVP/'Framework/01-scope-v1.md',CONTRACT)
    src.pin(DATA/'02-scope-v1.md',SIDE)
    doc=src.read(MVP/'Framework/scope-readback-v1.json',SC)
    require(doc['framework']==CONTRACT and doc['data']==SIDE and doc['status']=='design_only','contract')
    require(not any(doc[k] for k in ('positions','current','historical_picks','automatic_refresh')),'refuse signal')
    src.pin(MVP/'Framework/risk_window.py','fb4462d21ceb3926eacb3f8b7404da70a2e7809e06bb965d2afc68af8383572b')
    src.pin(PROJECT/'05_数据与运行支撑/Investment_OS_2.0/domains/quant/factors.py','b85f155cff7e009a4369217cc35c539e28a57aed3105314f448758d63bfa5cb8')
    src.pin(MVP/'Framework/formula.py','74f0044792f7a861314e65ae27ca3c609163fa6b82aa94ccc0a8956f6ff86ec7')
    # The frozen ranking code was a reference only. Resolve it in the receiver's immutable archive.
    src.pin(MVP/'Framework/events/versions/f74bbed8ccca8935fdbd104ea83bf0ff7cf47c411872c93c89572fcc3314169f','f74bbed8ccca8935fdbd104ea83bf0ff7cf47c411872c93c89572fcc3314169f')
    src.pin(PROJECT/'05_数据与运行支撑/Investment_OS_2.0/domains/quant/ranking.py','5c23bc5617af0c559f11d9ba2a4e9917690a0af1b4b59c05d2f429d683b90589')
    return doc
def get_parent(src,kind,pin):
    base=DATA/kind
    with locked(MVP,False):
        m=checked(kind,pin,False)
        path=base/'current.json'
        ptr=src.read(path,digest(path))
        require(ptr['sha256']==pin and ptr['batch_id']==m['batch_id'],'parent')
        p=src.pin(base/ptr['manifest'],pin)
        return m,p
def decimals(prices,expected):
    require([r[0] for r in prices]==expected and len(expected)==len(set(expected)) and len(expected)>=20 and expected[0]==SEED,'risk gap')
    volumes=[]
    true_ranges=[]
    previous=None
    with localcontext() as ctx:
        ctx.prec=48
        for d,o,h,l,c,v in prices:
            opening,high,low,close,shares=(Decimal(t) for t in (o,h,l,c,v))
            require(all(k.is_finite() for k in [opening,high,low,close,shares]),'non-finite')
            require(0<low<=min(opening,close)<=max(opening,close)<=high and shares==int(shares) and shares>=0,'OHLCV units')
            if previous is not None:
                tr=max(high,previous)-min(low,previous)
                require(tr==max(high-low,abs(high-previous),abs(low-previous)),'true range')
                true_ranges.append(tr)
            previous=close
            volumes.append(int(shares))
        state=sum(true_ranges[:14])/Decimal(14)
        for tr in true_ranges[14:]:state=(state*13+tr)/14
        pct=100*state/previous
        q=sorted(volumes[-20:])
        m=(Decimal(q[9])+Decimal(q[10]))/2
        require(m==Decimal(str(median(volumes[-20:]))),'20-session median')
        return state,pct,m,q.count(0),previous
def version(src,table,years):
    cfg=src.read(VERSION/'全表时点.json','dbae4bc80dfda21ea8816316ff48fc556658d84e9ac816a4697a1bd42697dc55')
    plan=src.read(VERSION/'范围.json',cfg['binding'])
    mapping=plan['tables'][table]
    src.pin(ROOT/mapping['old_file'],mapping['old_sha256'])
    src.pin(disk(mapping['new_file']),mapping['new_sha256'])
    paths=[]
    for year in years:
        file=VERSION/table/('year='+str(year))/'回读.json'
        meta=src.read(file,onlypin(cfg,file))
        require(meta['binding']==cfg['binding'] and not meta['eligible'],'version')
        paths.append(str(src.pin(file.with_name('版本影响.parquet'),meta['digest'])))
    return paths
def build_records():
    personal_checks()
    src=Sources()
    for k in ['riskv2_02.py','risk02.py','prepare.py','source02.py','archive02.py','leaf02.py','versions02.py','handoff.py','joint02.py']:src.code(k)
    config=agree(src)
    plan=src.read(DATA/'personal-scope.json',PLAN)
    permit(plan,src.read(DATA/'entitlement-personal.json',RIGHTS))
    pm,pp=get_parent(src,'personal',PKEY)
    dm,dp=get_parent(src,'diagnostics',DKEY)
    reports=src.read(pp.with_name('checks.json'),pm['files']['checks.json'])['records']
    require([t['symbol'] for t in reports]==plan['scope'],'scope')
    sessions,external=calendar(src)
    _,vr,_=read_sources(src)
    require(not vr.get('formal',False),'scope')
    def price_files(table,frequency):
        md=json.loads(pin_file(src,MARKET/table/SNAP/'manifest.json').read_bytes())
        return [getfile(src,{table:md},table,y,vr) for y in [2018,2019,2020]]
    stocks=price_files('stocks','1D')
    actions=price_files('actions','event')
    changes=version(src,'stocks',[2018,2019,2020])
    revisions=version(src,'actions',[2018,2019,2020])
    db=duckdb.connect(':memory:',config={'threads':2,'memory_limit':'768MB','max_temp_directory_size':'0B','TimeZone':'America/New_York','temp_directory':str(DATA/'tmp')})
    results={}
    cases=[]
    try:
        table(db,'pair',stocks,'ticker,date,open,high,low,close,volume',
              'where ticker in (select unnest(?)) and date between ? and ?',[plan['scope'],SEED,DATES['short']])
        table(db,'act',actions,'ticker,date,action,value','where ticker in (select unnest(?)) and date between ? and ?',
              [plan['scope'],SEED,dm['summary']['lines']['short']['clock']['cutoff'][:10]])
        for tbl,files,end in [('rev',changes,DATES['short']),('arev',revisions,dm['summary']['lines']['short']['clock']['cutoff'][:10])]:
            table(db,tbl,files,'ticker,date,revision,vendor_first_available,eligible','where ticker in (select unnest(?)) and date between ? and ?',[plan['scope'],SEED,end])
            require(db.execute(f"select count(*) from {tbl} where revision<>'UNCHANGED' or eligible or vendor_first_available is not null").fetchone()[0]==0,'new vintage')
        require(db.execute("select count(*) from ((select ticker,date from pair except all select ticker,date from rev) union all (select ticker,date from rev except all select ticker,date from pair))").fetchone()[0]==0,'bar identity')
        require(db.execute("select count(*) from ((select ticker,date from act except all select ticker,date from arev) union all (select ticker,date from arev except all select ticker,date from act))").fetchone()[0]==0,'action identity')
        for line,day in DATES.items():
            wanted=[d for d in sessions if SEED<=d<=day]
            clock=dm['summary']['lines'][line]['clock']
            ref=config['lines'][line]
            require(ref['sessions']==clock['input_sessions'] and ref['actual_signal'] is None and ref['local']['signal']==clock['cutoff'],'scope dates')
            for a,b in [('action','action'),('end','expires'),('signal','cutoff')]:
                require(et(ref['utc'][a])==et(clock[b]),'UTC mismatch')
            require(et(ref['local']['cutoff'])+timedelta(seconds=1)==et(clock['cutoff']),'close')
            natr=one(k for k in dm['sources'] if '/TALIB%3A%3ANATR/' in k and k.endswith(day[:7]+'.parquet'))
            np=src.pin(ROOT/natr.split('/',1)[1],dm['sources'][natr])
            src.pin(MASTER/'master.parquet',dm['sources']['results/'+str((MASTER/'master.parquet').relative_to(ROOT))])
            target=[]
            for r in reports:
                t=r['symbol']
                sid,perma,cik=one(db.execute("select security_id,permaticker,cik from read_parquet(?) where ticker=? and price_role='stocks'",[str(MASTER/'master.parquet'),t]).fetchall())
                require(sha(sid.encode())==r['id_sha256'] and sha(perma.encode())==r['permanent_vendor_key_sha256'] and int(cik)==int(r['cik']),'stable identity')
                req=one(db.execute("""select formula_version,strict_known_at_proven,seed_date,prefix_sessions,first_missing_day,atr,close,modeled_natr_pct,cutoff_utc
                    from read_parquet(?) where observation_date=? and security_id=?""",[str(np),day,sid]).fetchall())
                ver,known,seed,n,firstgap,atr,cl,value,cut=req
                require(ver==VER and not known and seed==SEED and n==len(wanted) and firstgap is None,'risk history')
                prices=db.execute('select date,open,high,low,close,volume from pair where ticker=? and date<=? order by date',[t,day]).fetchall()
                state,pct,med,zeros,closing=decimals(prices,wanted)
                match=all(math.isclose(float(a),b,rel_tol=1e-10,abs_tol=1e-11) for a,b in [(state,atr),(pct,value),(closing,cl)])
                require(match,'recomputed full prefix mismatch')
                ev=db.execute('select date,action,value from act where ticker=? and date<=? order by all',[t,clock['cutoff'][:10]]).fetchall()
                require(all(v[1] in ('split','dividend') for v in ev),'unverified action type')
                target.append(dict(id_sha256=r['id_sha256'],issuer_cover=r['sec_reference'],series_digest=sha(encode(prices)),
                    action_digest=sha(encode(ev)),vendor_actions=dict(Counter(z[1] for z in ev)),risk_window_count=len(wanted),
                    natr14_matches_original=match,lagged_source_cutoff=et(cut)>et(clock['cutoff']),source_cutoff=et(cut).isoformat(),
                    source_cutoff_utc=et(cut).astimezone(timezone.utc).isoformat(),risk_public_at=None,first_received_at=None,available_at=None,
                    volume_window_start=wanted[-20],liquidity_days=20,median_method_crosscheck=True,zero_days=zeros,
                    basis='same split-adjusted USD, vendor split-adjusted share count',eligible_for_risk=False,approval='field_check_only'))
                cases.append((prices,wanted))
            results[line]=dict(observation=day,seed=SEED,total_sessions=len(wanted),rule=ref['plan'],planned_clock=ref['local'],
              planned_utc=ref['utc'],observed_reference_pair=target,actual_risk_available_count=0,actual_signal_at=None,
              late_vs_plan=sum(v['lagged_source_cutoff'] for v in target),natr_checks=sum(v['natr14_matches_original'] for v in target))
    finally:db.close()
    return src,results,cases
def mutation_tests(cases):
    out=Counter()
    for original,days in cases:
        first=original[0]
        for what,bad in [('remove_seed',original[1:]),('missing_midpoint',original[:50]+original[51:]),
            ('repeat',original[0:1]+original),('wrong_order',[original[1],first]+original[2:]),
            ('wrong_unit',[(*first[:5],'0.25')]+original[1:]),('bad_close',[(*first[:4],'-1',first[5])]+original[1:])]:
            try:decimals(bad,days)
            except ValueError:out[what]+=1
            else:raise AssertionError(what)
        test=original[:-1]+[(*original[-1][:5],'0')]
        require(decimals(test,days)[3]==1,'zero-volume must not disappear')
        out['zero_kept']+=1
    return dict(out)
def main():
    data,results,cases=build_records()
    controls=mutation_tests(cases)
    old=data.read(DATA/'risk-evidence.json','93e42e622c78fa2e95a37591583f5ca4cc1cdbff0c4f9a89af5c482ff6bc6904')
    oldsource=dict(old['inputs'])
    prior=oldsource.pop('results/Windows-MVP/Framework/rules.py')
    oldsource['results/Windows-MVP/Framework/events/versions/'+prior]=prior
    require(all(data.pins[k]==h for k,h in oldsource.items()) and len(data.pins)==len(oldsource)+2,'source delta')
    require(results==old['results'] and controls==old['controls'] and not old['published_for_signal'],'recalculation drift')
    verify_sources(data.pins)
    proof=dict(schema='02-risk-evidence/2',previous_sha256=digest(DATA/'risk-evidence.json'),prior_role='superseded for local risk arithmetic only',
       rule_reference='original definition in 01 immutable code archive; no live ranking or signal rights',published_for_signal=False,reference_only=True,contract=CONTRACT,
       method='Wilder TR14 using previous close from second session onwards. Full seed and last 20 split-volume median independently recomputed.',
       numeric_display=False,inputs=data.pins,results=results,controls=controls,
       unresolved=['first publication and receipt','continuous qualification','corporate action coverage','permission for risk release'])
    with locked(MVP,False):
        dest=DATA/'risk-evidence-v2.json'
        if not dest.exists():put(dest,encode(dict(proof,checked=utc())))
        old=json.loads(dest.read_bytes())
        old.pop('checked')
        require(old==proof,'risk replay drift')
        print(digest(dest),[(k,r['total_sessions'],r['natr_checks'],r['late_vs_plan']) for k,r in results.items()],controls)
if __name__=='__main__':main()
