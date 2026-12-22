"""Read the 84 pre-existing volume flags only. Corroborate symbol observations without treating FINRA as a consolidated tape."""
from issuer_v1.receipt import *
from issuer_v1.print_days import HEADER,PREFIX,DIR,MISSING,validate_file,HIST as FINRA
from source02 import Z,DATES
from archive02 import permit
STAMP_PINS={"20191031":"13b41035b48c1a6ff2b9aeff1587b28bf6ce903198a9b214323fa999e90da216","20191129":"18a0679305ca67c3f3e9b67d2932c260bb99476701394d225df510ff7f115cab","20191231":"ee79aa6696925847ae836597a74b6d7d958d7d557e8131d9ac928e32056f0fd4","20200228":"2c3fa0a4106b0feb4c21c8b18ee8b05b8a29b32b79d61b96d95468a9cdb48945","20201111":"7fb0a858ee94b6b8b831316a86b08ef4a262bb3dd3e76cb472c5ae257904b4cf","20201112":"abe639b356eece7b6d4ea3362658582987c30e80a9f67cce843ca9c5ff46b682","20201113":"9726bc691fcda253872fb8742af2db7836a4b12c46350bcd41de0c06e1f5adc8","20201116":"13bbb2dcaafe2b4f9697c5eb23d6532befb80b5eded88a7efe69a8d9a60fe6fa","20201117":"5b980707b3150afc2e03aff3899b939ca3f4c9624cce21241a10d2e4b18edaa2","20201118":"9425c6466665deedb6a8ec180901b65d7fccf90b4c37091c1b5302fc7cb56126","20201119":"d71f8a5beae70a7a8f19482e933a91883a2873f3ae69b217d595e53e52e648fc","20201120":"48d43a69cad82c9ef9463ecc8a801b3579b298fb0520430e3871effc9cc85259","20201123":"7f28a308955dc29f89f8aa5fa1c03aaf7ba3040b4376b395831097272c6c39a6","20201124":"f002cdcb23b5ebaaeac315f70bfdbbae34485e9304edf4634f4f81d4dbd87944","20201125":"b663dda496cd9bd769e48bdfebbe251add2fa01d410dbbda8b4e90c9ecb1b3df"}
WIREPIN='2db7bc9bbabd7e6e44b9faa2d28a02e97f1a636c53965b334ac846af0778a2c8'
def one_day(src,stamp):
    name='CNMSshvol'+stamp+'.txt'
    if stamp in MISSING:
        file=DIR/name
        doc=src.read(DIR/(stamp+'.json'),STAMP_PINS[stamp])
        require(doc['verified'] and doc['program']=='dfee17441870b481ee7febd9dee03506a2257789138f5a98f475db0ff6f1f98b' and not doc['auth'],'new FINRA receipt')
    else:
        file=FINRA/name
        doc=src.read(file.with_suffix('.json'),STAMP_PINS[stamp])
    require(doc['url']==PREFIX+name and datetime.fromisoformat(doc['at']).year>2020,'FINRA origin')
    lines=validate_file(src.pin(file,doc['sha256']).read_bytes(),stamp)
    return lines,dict(sha256=doc['sha256'],archive_at=doc['at'],source=doc['url'],records=len(lines),first_historical_receipt=None)
def flagged(src,db):
    personal_checks()
    src.code('issuer_v1/anomaly_days.py')
    src.pin(BASE/'print_days.py','dfee17441870b481ee7febd9dee03506a2257789138f5a98f475db0ff6f1f98b')
    src.pin(MVP/'Framework/01-调整股数接收-v1.md',UNIT_SHA)
    prior=src.read(DATA/'volume-check.json',WIREPIN)
    permit(src.read(DATA/'personal-scope.json',PLAN),src.read(DATA/'entitlement-personal.json',RIGHTS))
    def pin(p):
        return str(src.pin(p,prior['inputs']['results/'+str(p.relative_to(ROOT))]))
    fixed=pin(Z/'开发段固定名单.parquet')
    periods=pin(MASTER/'periods.parquet')
    master=pin(MASTER/'master.parquet')
    stock=[pin(MARKET/'stocks'/SNAP/('market=US/frequency=1D/year='+str(y)+'/data_0.parquet')) for y in [2019,2020]]
    picks=[]
    for lane,b in prior['lines'].items():
        require(b['unit']=='split_adjusted_shares' and b['eligible_as_raw_shares'] is False and b['signal_qualified']==0,'prior limits')
        for key,days in b['review'].items():
            for d,tags in days:
                if not {'below_one_unit','zero'}.intersection(tags):continue
                require(d in b['dates'] and '2019-10-31'<=d<=DATES[lane] and ('zero' in tags)!=('below_one_unit' in tags),'original dates')
                picks.append([lane,key,d,'zero' if 'zero' in tags else 'below_one',DATES[lane]])
    require(Counter((r[0],r[3]) for r in picks)=={('long','below_one'):4,('short','below_one'):74,('short','zero'):6},'all pre-existing flags')
    require(len(picks)==len(set(tuple(v[:3]) for v in picks))==84 and len({r[1] for r in picks})==12,'owner count')
    require({r[2].replace('-','') for r in picks}==set(STAMP_PINS),'session inventory')
    db.execute("set preserve_insertion_order=false")
    db.execute("""create temp table by_day as select lane,d,sid,ticker from read_parquet(?)
      where not outlier and ((d=date '2020-10-30' and lane='long') or (d=date '2020-11-25' and lane='short'))""",[fixed])
    db.execute('create temp table scope(lane varchar,h varchar,day varchar,flag varchar,obs varchar)')
    db.executemany('insert into scope values(?,?,?,?,?)',picks)
    db.execute("""create temp table focus as select a.*,r.ticker,m.permaticker,lpad(m.cik,10,'0') cik,m.issuers,m.classes,m.cik_size,
           p.symbol_hint,p.venue_evidence,p.known_from,p.eligible,p.valid_from,p.valid_to
      from scope a join by_day r on r.lane=a.lane and cast(r.d as varchar)=a.obs and sha256(r.sid)=a.h
      join read_parquet(?) m on r.sid=m.security_id and m.price_role='stocks'
      join read_parquet(?) p on p.security_id=m.security_id and p.valid_from<=a.day and p.valid_to>a.day""",[master,periods])
    count=db.execute("""select count(*),count(distinct (lane,h,day)),count(distinct cik),count(distinct permaticker),
         countif(issuers=1 and classes=1 and symbol_hint=ticker and known_from='' and eligible='NO' and length(cik)=10) from focus""").fetchone()
    require(count==(84,84,12,12,84),'identity unresolved or changed')
    require(db.execute("""select count(*) from focus f join read_parquet(?) p on p.symbol_hint=f.ticker
        and p.valid_from<=f.day and p.valid_to>f.day and sha256(p.security_id)<>f.h""",[periods]).fetchone()==(0,),'concurrent ticker')
    wire=db.execute("""select f.lane,f.h,f.day,f.flag,b.volume from focus f join read_parquet(?) b on b.ticker=f.ticker and b.date=f.day
           where b.date between '2019-10-31' and '2020-11-25' and b.ticker in (select ticker from focus)
           order by 1,2,3""",[stock]).fetchall()
    require([list(r[:4]) for r in wire]==sorted(v[:4] for v in picks),'volume row missing')
    hashes={}
    for lane,k,d,flag,value in wire:
        v=Decimal(value)
        require(v.is_finite() and (v==0 if flag=='zero' else 0<v<1),'value changed')
        hashes[lane,k,d]=sha(encode([k,d,value,'split_adjusted_shares']))
    timeline=src.read(CLOCK/'回读.json','c6bcfb1f2c4d528d5f6061627be6c52570a84cb21872d3121a85ca89afec81c7')
    path=str(src.pin(CLOCK/'时序.parquet',timeline['digest']))
    db.execute("""create temp table limited as select cik,form,accession,filed,amended,subjects,clock_conflict,received_from,valid_from
       from read_parquet(?) where filed between '2019-07-01' and '2020-11-25' and form in ('10-K','10-Q','10-K/A','10-Q/A') and cik in (select cik from focus)""",[path])
    db.execute("""create temp table evidence as select f.*,m.accession,m.form,m.filed,m.amended,m.subjects,m.clock_conflict,m.received_from,
            cast(m.valid_from as varchar) period_end
        from focus f left join limited m on f.cik=m.cik and m.form in ('10-Q','10-K','10-Q/A','10-K/A')
        and m.filed<f.day and m.filed>='2019-07-01' and cast(cast(m.received_from as date) as varchar)<f.day
        qualify row_number() over(partition by f.h,f.lane,f.day order by m.received_from desc,m.accession desc)=1""")
    db.execute("""create temp table same_day as select f.lane,f.h,f.day,count(*) n
           from focus f join limited m on f.cik=m.cik and m.form in ('10-Q','10-K','10-Q/A','10-K/A') and m.filed=f.day group by all""")
    res=db.execute('select e.*,coalesce(s.n,0) same_day from evidence e left join same_day s using(lane,h,day) order by lane,h,day')
    names=[v[0] for v in res.description]
    cases=[dict(zip(names,r)) for r in res.fetchall()]
    require(len(cases)==84 and all(row['subjects']==1 and not row['clock_conflict'] and row['accession'] for row in cases),'SEC audit sample')
    receipts={}
    tapes={}
    for stamp in STAMP_PINS:
        tapes[stamp],receipts[stamp]=one_day(src,stamp)
    for row in cases:
        stamp=row['day'].replace('-','')
        fin=tapes[stamp].get(row['symbol_hint'])
        row['finra_line_sha256']=fin['line_sha256'] if fin else None
        row['finra_status']='no_symbol_row' if fin is None else 'positive_off_exchange' if fin['positive'] else 'no_positive_field'
        row['raw_volume_hash']=hashes[row['lane'],row['h'],row['day']]
    return cases,receipts
if __name__=='__main__':
    storage()
    src=Sources()
    with engine() as db:rows,receipts=flagged(src,db)
    print('same-day supplemental',sum(bool(v['same_day']) for v in rows),'identifiers',len(set(v['h'] for v in rows)),'files',len(receipts))
    print(Counter((v['flag'],v['finra_status']) for v in rows))
