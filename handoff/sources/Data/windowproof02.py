"""Bounded eligibility and bar audit at two predeclared observations. Do not score, retime or remove any key."""
from riskv2_02 import *
from joint02 import CURRENT
from versions02 import VERSION
from collections import Counter
from pathlib import Path
import re,html
DOCS={'stocks':'2a717c025f1e8856f854b8640e713fa6bd3f9e463c738042614a0ca141f91a67',
      'actions':'b396575ab2653e5d507e51e3a633170664bac9d9542b59754c048544275bfdee',
      'tickers':'672f04d729a6500c6b212c6b39ec87dc0d3e20df7421659414feeda515d706c3'}
POLICY='e5eef190f2c14850bb616a7a05d344b9c7133186562007183450dab8cb3a6c5f'
RISKPIN='93e42e622c78fa2e95a37591583f5ca4cc1cdbff0c4f9a89af5c482ff6bc6904'
JOINT='f84e9eb2e09c4172b145597a296d5f1fcd3c843506f4eaa160b91d9c11a6b44b'
def dates_of_receipt(src):
    src.pin(PROJECT/'tools/金融数据中心/center.py','d20420a6d108682a459c98322e7047c274c3148907cc7da580d95068a8afb94b')
    src.pin(PROJECT/'tools/金融数据中心/watch_capture_dec16.py','19f2b35fa05a9bf6b5a5d8ebe27dc75a0c442e1d83da46ed39a0a4adccd0dfc1')
    limits=src.read(DATA/'provider-boundary.json',POLICY)
    require(not limits['access']['automatic_use_allowed'] and not limits['access']['permission_for_current_picks'],'limits')
    root=DEFS.parent
    base=src.read(root/'download_manifest.json','46e756ebf2ce2061e719b60b48fe272ee0b9412fca8ac1be1bf49d8c24910b63')
    require(not base['credential_included'],'source metadata')
    evidence=src.read(VERSION/'范围.json','12492fd7d79c285fa4d6a04081a9ec055fd8260621bc6786019d8ec21ad595b3')
    info={}
    for k,h in DOCS.items():
        doc=src.pin(root/'source_docs'/('docs_'+k+'.html'),h)
        plain=' '.join(html.unescape(re.sub(r'<[^>]+>',' ',doc.read_text())).split())
        require('17h30' in plain and '23h30' in plain and 'Eastern' in plain,'delivery times')
        rec=one(t for t in base['tables'] if t['table']==k)
        cfg=evidence['tables'][k]
        md=json.loads(pin_file(src,MARKET/k/SNAP/'manifest.json').read_bytes())
        require(rec['history']=='full' and rec['status']=='DOWNLOADED' and rec['sha256']==cfg['old_sha256'] and
                 md['sha256']==cfg['new_sha256'],'table version pair')
        require(et(rec['completed_at'])==et(cfg['first']) and et(md['fetched'])==et(cfg['last']) and
           et(rec['requested_at'])<et(cfg['first'])<et(cfg['last']) and et(cfg['first']).year>2020,'available archive bounds')
        src.pin(ROOT/cfg['old_file'],cfg['old_sha256'])
        src.pin(disk(cfg['new_file']),cfg['new_sha256'])
        info[k]=dict(older_local_archive=cfg['first'],newer_local_archive=cfg['last'],old_sha=cfg['old_sha256'],new_sha=cfg['new_sha256'],
             first_ever_receipt=None,first_publication=None,rule_available_at=None,eligible=False)
    return info
def get_sources(src):
    for name in ('windowproof02.py','riskv2_02.py','risk02.py','joint02.py','archive02.py','source02.py','leaf02.py','versions02.py','prepare.py','handoff.py'):
        src.code(name)
    cfg=agree(src)
    y,v,_=read_sources(src)
    sessions,cal=calendar(src)
    require(cfg['calendar']==digest(CALENDAR),'calendar')
    permit(src.read(DATA/'personal-scope.json',PLAN),src.read(DATA/'entitlement-personal.json',RIGHTS))
    risk=src.read(DATA/'risk-evidence.json',RISKPIN)
    review=src.read(DATA/'risk-evidence-v2.json','e86c3a1975464011b88a45a3f334bbdbbb365ed1f499002b54359ea11cf63593')
    require(not risk['published_for_signal'] and not review['published_for_signal'] and risk['results']==review['results'] and
            risk['controls']==review['controls'] and review['previous_sha256']==RISKPIN,'risk proof')
    old_rules=risk['inputs']['results/Windows-MVP/Framework/rules.py']
    src.pin(MVP/'Framework/events/versions'/old_rules,old_rules)
    independent=src.read(MVP/'Framework/01-risk-check-a824c97ddb761000.json','a824c97ddb7610008a80a271cbc41a2d2854a3e001f0401ffb52c0103cca3936')
    receipt=src.read(MVP/'Framework/01-risk-receipt-e3f7dd1dcc343ed5.json','b171b59f1f8df42b22cace8513c096b1b82f9071ea1fed30d3e0b06122e83924')
    require(receipt['audit']==digest(MVP/'Framework/01-risk-check-a824c97ddb761000.json'),'01 audit')
    require(receipt['lines']==independent['lines'] and receipt['evidence']==independent['evidence']==RISKPIN and
        len(set(receipt['refresh']))==2 and independent['controls']==32 and
        not any(receipt[k] or independent[k] for k in ('rank','signal','current','positions','numeric_display')),'risk readback')
    for lane,r in risk['results'].items():
        require(independent['lines'][lane]==dict(available=0,late=r['late_vs_plan'],observed=r['observation'],sessions=r['total_sessions'],windows=r['natr_checks']),'independent risk')
    joint=src.read(DATA/'joint-01.json',JOINT)
    counter=src.read(MVP/'Framework/joint-02-f84e9eb2e09c4172.json','01461b7c5b3747b15d11069c917a7de38e1361021a1ed65ed7c27e10dc205f14')
    require(counter['counter']==JOINT and not any(counter[k] for k in ['rank','current','positions','formal']),'counter')
    for role,ack in counter['uses'].items():
        paper=(joint['prior'] if role in joint['prior'] else joint['receipts'])[role]
        require([ack[k] for k in ('task','batch','manifest','events')]==[paper['task'],paper['batch_id'],paper['sha256'],len(paper['events'])],'joint confirmation')
    dm,dp=get_parent(src,'diagnostics',DKEY)
    # Calendar-only current checks are a separate purpose and cannot block the historical review.
    for name in ['master.parquet','periods.parquet']:
        p=MASTER/name
        src.pin(p,dm['sources']['results/'+str(p.relative_to(ROOT))])
    quotes=json.loads(pin_file(src,MARKET/'stocks'/SNAP/'manifest.json').read_bytes())
    files=[getfile(src,{'stocks':quotes},'stocks',year,v) for year in (2018,2019,2020)]
    times=dates_of_receipt(src)
    return cfg,sessions,dm,dp,files,times,None
def line_check(db,src,lane,cfg,sessions,dm,dp):
    srcname=lane+'.json'
    known=src.read(dp.with_name(srcname),dm['files'][srcname])
    stage=dm['summary']['lines'][lane]
    ref=cfg['lines'][lane]
    t=stage['clock']
    start,obs,lock=t['input_sessions'][0],t['observation'],t['cutoff'][:10]
    require(ref['sessions']==t['input_sessions'] and ref['actual_signal'] is None,'contract')
    days=[d for d in sessions if SEED<=d<=obs]
    full=[d for d in days if d>=start]
    require(len(full)>0 and days[-1]==obs and lock<='2020-12-31','range')
    table(db,'req',Z/'开发段固定名单.parquet','sid,ticker,outlier,scored','where lane=? and d=?',[lane,obs])
    rows={row['id_sha256']:row for row in known['keys']}
    expected=db.execute('select sid,ticker,outlier,scored from req order by sid').fetchall()
    require(len(expected)==len(rows)==len(known['keys']) and {sha(x[0].encode()) for x in expected}==set(rows),'expected keys')
    # Keep complete seed, the last 20 sessions, all days through observation and the lock as different intervals.
    db.execute('create or replace temp table rdays as select unnest(?) as day',[days])
    db.execute('create or replace temp table relevant as select unnest(?) as day',[sorted(set(full+[lock]))])
    db.execute('''create or replace temp table checks as
        select r.sid, u.day, count(p.security_id) n,
         countif(coalesce((p.venue_evidence='LAST_VENUE_ONLY'),false)) hist,
         countif(coalesce((p.exchange_hint<>'' and p.exchange_hint<>'NASDAQ'),false)) other,
         countif(coalesce(p.known_from,'')<>'' and coalesce(p.eligible,'')='YES') verified,
         countif(coalesce((p.symbol_hint<>r.ticker),false)) hint, count(distinct p.symbol_hint) names,
         countif(coalesce((c.cnt>1),false)) collides
        from req r cross join relevant u
        left join periods p on p.security_id=r.sid and p.valid_from<=u.day and p.valid_to>u.day
        left join collision c on c.day=u.day and c.name=p.symbol_hint
        where not r.outlier group by r.sid,u.day''')
    inside=[sid for sid,_,out,_ in expected if not out]
    identities=strict(db.execute('''select sid,count(*),countif(coalesce((n=0),false)),countif(coalesce((n>1),false)),countif(coalesce((hist>0),false)),countif(coalesce((other>0),false)),
       countif(coalesce((verified=1 and n=1),false)),countif(coalesce((hint>0),false)),countif(coalesce((collides>0),false)) from checks group by sid''').fetchall(),inside)
    # No raw price outside the seed-to-observation window. An absent bar stays in the denominator.
    prices=strict(db.execute('''with supplied as (
      select ticker,day,count(*) copies,
        bool_and(good) valid,bool_and(positive) liquid,bool_and(whole) shares,bool_and(zero) zero
      from bars where day<=? and ticker in (select ticker from req where not outlier)
      group by ticker,day)
      select r.sid,count(*),countif(coalesce((copies=1 and valid),false)),countif(coalesce((copies>1),false)),countif(coalesce((copies is null),false)),
      countif(coalesce((u.day>=? and copies=1 and valid and liquid),false)), countif(coalesce((u.day>=? and zero),false)),
      countif(coalesce((u.day>=? and copies is null),false)),countif(coalesce((u.day>=? and copies=1 and shares),false)),
      countif(coalesce((u.day>=? and copies=1 and zero),false)),countif(coalesce((copies=1 and zero),false)),
      list(u.day order by u.day) filter(where u.day>=? and copies=1 and zero),
      list(u.day order by u.day) filter(where u.day>=? and copies is null),
      list(u.day order by u.day) filter(where u.day>=? and copies>1),
      list(u.day order by u.day) filter(where u.day>=? and copies=1 and not zero and not (valid and liquid)),
      countif(coalesce((u.day>=? and copies=1 and valid and liquid and shares),false))
      from req r cross join rdays u left join supplied b on r.ticker=b.ticker and b.day=u.day
      where not r.outlier group by r.sid''',[obs,start,start,start,days[-20],days[-20],start,start,start,start,start]).fetchall(),inside)
    records=[]
    totals=Counter()
    for sid,ticker,outlier,scored in expected:
        k=sha(sid.encode())
        entry=rows[k]
        require((entry['scope']=='outside')==outlier and not entry['eligible'],'pool')
        if outlier:
            records.append(dict(id_sha256=k,reason='outside_original_pool',eligible=False))
            continue
        covered,gap,overlap,last_venue,other,verified,ticker_changed,collisions=identities[sid]
        seed,valid,dup,missing,allpositive,zero,nobar,twenty,z20,zero_seed,zeros,gaps,multi,other_bad,integers=prices[sid]
        anomalies=dict(zero= zeros or [],absent=gaps or [],duplicate=multi or [],invalid=other_bad or [])
        require(sum(len(v) for v in anomalies.values())+allpositive==len(full) and len(anomalies['zero'])==zero and len(anomalies['absent'])==nobar,'bar accounting')
        require(seed==len(days) and covered==len(set(full+[lock])) and not verified,'new eligibility clock')
        require(scored==entry['old_common_pool'],'old pool changed')
        if lane=='short':
            require(allpositive==entry['prices']['valid_adjusted_ohlcv'] and zero==entry['prices']['zero_volume'],'short window')
        states=dict(no_interval=gap,overlap=overlap,latest_venue_only=last_venue,non_nasdaq_hint=other,
                 symbol_hint_differs_from_master=ticker_changed,same_symbol_multiple_keys=collisions,qualified_at_close=False,
                 attested_eligibility_days=verified,observations_including_lock=covered)
        level=dict(full_bar_window=len(full),valid_positive=allpositive,integer_and_positive=integers,anomaly_dates=anomalies,absent=nobar,zero_volume=zero,seed_window=seed,
             structurally_valid_seed=valid,duplicate=dup,absent_seed=missing,zero_volume_seed=zero_seed,
             last20_share_counts=twenty,last20_zero=z20,actual_availability=None)
        flags=dict(identity_gap=gap>0,identity_overlap=overlap>0,latest_only_seen=last_venue>0,non_xnas_hint=other>0,
            symbol_hint_differs_from_master=ticker_changed>0,concurrent_symbol=collisions>0,
            full_ohlcv_through_observation=allpositive==len(full),valid_positive_integer_all=integers==len(full),positive_original_screen=entry['input_screen'] and allpositive==len(full),
            missing_ohlcv_through_observation=nobar>0,zero_volume_in_full_window=zero>0,
            full_seed_structural=valid==seed,complete_last20_adjusted_volume=twenty==20,zero_in_last20=z20>0,
            prior_screen_zero=entry['input_screen'] and zero>0,clock_verified=False)
        for field,value in flags.items():totals[field]+=int(value)
        records.append(dict(id_sha256=k,prior_reason=entry['reason'],diagnostics_row_sha256=sha(encode(entry)),prior_single=entry['input_screen'],prior_common=scored,
            eligibility=states,bars=level,qualified_for_selection=False,eligible=False))
    info=dict(denominator=stage['counts'],contract=ref['plan'],local=ref['local'],utc=ref['utc'],
              required_price_days=ref['sessions'],daily_sessions=full,required_ohlcv_in_screen=stage['counts']['single']-stage['prices']['old_screen_incomplete_ohlcv'],
              daily_positive_in_screen=totals['positive_original_screen'],zero_volume_days_in_screen=sum(v.get('bars',{}).get('zero_volume',0) for v in records if v.get('prior_single')),
              event_scope=stage['events'],archive_revisions=stage['delta'],risk=stage['risk'],all_days_to_observation=len(full),risk_prefix_days=len(days),
              volume_start=days[-20],identity_days=len(set(full+[lock])),findings=dict(totals),
              gate='blocked',actual_signal=None,candidate_count=None,firm_hold_or_exit=False,non_candidates_not_imputed=True)
    require(len(inside)==stage['counts']['observed'] and len(records)==len(inside)+stage['counts']['outside'],'totals')
    return info,records
def calculate():
    personal_checks()
    src=Sources()
    cfg,sessions,dm,dp,files,times,current=get_sources(src)
    db=duckdb.connect(':memory:',config={'threads':2,'memory_limit':'1250MB','max_temp_directory_size':'0B','TimeZone':'America/New_York','temp_directory':str(DATA/'tmp')})
    try:
        table(db,'periods',MASTER/'periods.parquet','security_id,symbol_hint,exchange_hint,venue_evidence,valid_from,valid_to,known_from,eligible',
          "where valid_from<='2020-11-27' and valid_to>'2019-10-31'")
        # Pointwise collisions include non-observed securities. A suspected alias is not a confirmed identity error.
        axis=[d for d in sessions if '2019-10-31'<=d<='2020-11-27']
        db.execute('''create temp table collision as select u.day,p.symbol_hint as name,count(distinct p.security_id) cnt
            from (select unnest(?) as day) u join periods p on p.valid_from<=u.day and p.valid_to>u.day
            group by u.day,p.symbol_hint having count(distinct p.security_id)>1''',[axis])
        table(db,'rawbars',files,'''ticker,date as day,try_cast(open as double) o,try_cast(high as double) h,
           try_cast(low as double) l,try_cast(close as double) c,try_cast(volume as double) v''',
           "where date between '2018-01-02' and '2020-11-25'")
        db.execute('''create temp table bars as select ticker,day,
           coalesce(isfinite(l) and isfinite(c) and isfinite(h) and isfinite(o) and l>0 and l<=least(o,c) and h>=greatest(o,c) and
                    isfinite(v) and v>=0,false) good,
           coalesce(v>0 and isfinite(v),false) positive,coalesce(v>=0 and trunc(v)=v and isfinite(v),false) whole,coalesce(v=0,false) zero
           from rawbars''')
        db.execute('drop table rawbars')
        results={};detail={}
        for lane in ['long','short']:
            results[lane],detail[lane]=line_check(db,src,lane,cfg,sessions,dm,dp)
    finally:db.close()
    return src,results,detail,times,current
if __name__=='__main__':
    src,results,detail,times,current=calculate()
    print([(k,v['all_days_to_observation'],v['findings']) for k,v in results.items()])
