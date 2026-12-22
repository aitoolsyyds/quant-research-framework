"""Evidence on GP fifth benchmark gaps, with no revision to frozen observations."""
from pathlib import Path
from tempfile import TemporaryDirectory
from math import fsum,isclose
from statistics import fmean
from datetime import date,datetime
from zipfile import ZipFile
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,inputs
from gp_months_v40 import OUT as Z,bind,Y,G,E,X,rows,save
from venue_dates_v40 import RAW,verify_doc,compact,clean,filings,PACKAGE,RECEIPT
from sec_snapshot import verify
from event_history import ROOT,tape
CODE=Path(__file__).resolve()
OUT=X/('关键月权益核对-'+sha(CODE)[:12])
NOTE='仅延后一天的盈利前20%探索，固定原费用。现金收购按权利估价，拆分按原股单位，场外仅作同代码情景。非实际交割、开盘成交或完整回报。'
FILES=["867773/000119312520231907/d36710d8k.htm","1420302/000119312520235656/d137287d8k.htm","1356104/000119312520119847/d921927d8k.htm","714284/000121390020012428/ea121876-8k_sorlautoparts.htm","320193/000032019320000062/aapl-20200627.htm","851205/000085120517000016/cgnx-1012017x10q.htm","320193/000032019320000060/a8-kexhibit991q3202062.htm","1796898/000119312520231817/d74228d6k.htm"]
AUDIT=[
('SPWRQ','8-K','on august 26, 2020, sunpower completed','one maxeon solar share for every eight sunpower','dc6526d37f699e6fa58255ef1f508706538f5b2799fa5f93470878a4b8494bac'),
('LOGM','8-K','on august 31, 2020, logmein','$86.05 in cash','ced97748dac62b41059cc8700569f9130095351e2c22c431b1668299f7304ca4'),
('MLNX','8-K','on april 27, 2020, mellanox','$125.00 per share in cash','f3cd449162d00f80afad4172c5ec9c49eb0da221f7ac6082e582d1be6caadb8f'),
('SORL','8-K','on may 15, 2020, sorl','$4.72 per share in cash','599e34290ea63d1dac986329398f0777f41963c86555013442f9e7bad47ac41e'),
('AAPL','10-Q','four-for-one split','on august 31, 2020','847e188670d261dcf9e332672cc1c5204587fcd325d0952db6c07965a7c20844'),
('CGNX','10-Q','two -for-one split','$0.09 per share','8265b42c13b3a9c0f8e5d5424d889be7ddafbf43c6731d2c8766790f7ec9df1f'),
('AAPL','8-K','cash dividend of $0.82','payable on august 13, 2020','f7a7ef1f55ab8b1a55fe22c40d770edbacd1331d085c2c35e97a8ef8902e99ad'),
('MAXNQ','6-K','on august 26, 2020','under the symbol “maxn','c2647f314d4b38dcdad92bbcb27a9d781164f4eaf264081f7bcae09a2dd27f83')]
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    bind(pins,Z,'be9649077707d2cf2c9d32935e9c2145700734a96c6ed623e8808d33d057d1ac','逐月盈亏来源.csv','关键月逐股.csv')
    for p,h in read(Z/'复验.json')['pins'].items():
        if p.endswith(('逐股情景.csv','剩余132项.csv','一日延迟逐股.parquet')):
            check(sha(Path(p))==h,p)
            pins[p]=h
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','index')
    pins[str(RECEIPT)]=sha(RECEIPT)
    q=db.execute
    docs=[]
    with ZipFile(PACKAGE) as z:
        for rel,(sym,form,d1,d2,h) in zip(FILES,AUDIT,strict=True):
            cik,acc,doc=rel.split('/')
            [r]=[x for x in filings(z,cik.zfill(10),form) if x[0].replace('-','')==acc and x[1]==form]
            check(r[6]==doc or (doc.startswith('a8-kexhibit991') and r[6]=='aapl-20200730.htm'),'accession')
            [(perm,link)]=q("""select permaticker,secfilings from tickers where "table"='stocks' and ticker=?""",[sym]).fetchall()
            p=RAW/rel
            info=verify_doc(rel)
            s=compact(clean(p.read_text(errors='replace')))
            check(d1 in s and d2 in s and info['sha256']==h and link.endswith(cik.zfill(10)),sym)
            pins[str(p)]=h
            pins[str(p.with_suffix('.htm.json'))]=info['receipt']
            docs.append(dict(ticker=sym,permaticker=perm,cik=cik,form=form,accepted=r[5],accession=r[0],
                url='https://www.sec.gov/Archives/edgar/data/'+rel,sha256=h))
    save(td/'申报依据.csv',docs)
    reported=[]
    for day,feed,names in [('2020-04-02','CNMS',['TRNX','QBAK']),('2020-04-30','FORF',['QBAK']),
                ('2020-05-01','CNMS',['TRNX']),('2020-05-04','FORF',['TRNX','QBAK']),('2020-06-02','FORF',['TRNX'])]:
        m,records=tape(day,feed,[0])
        path=Path(m['source']['path'])
        pins[str(path)]=m['source']['sha256']
        pins[str(path.with_suffix('.json'))]=m['meta']
        for ticker in names:
            item=records[ticker]
            check(item['positive'],'reporting')
            reported.append(dict(day=day,feed=feed,ticker=ticker,row=item['line'],shares=item['raw'][4],file=str(path)))
    save(td/'转板报送.csv',reported)
    db.read_parquet(str(Y/'一日延迟逐股.parquet')).create_view('p')
    cur=q("""select d::varchar as sig,sid,ticker,start2::varchar as en,end2::varchar as ex,a,b,scored_n n,
       (scored_n+4)//5 k,cg,new_price px,new_extra inc,outcome from p
       where lane='long' and (new_price is null or new_extra is null) order by d,sid""")
    names=[x[0] for x in cur.description]
    gaps=[dict(zip(names,r)) for r in cur.fetchall()]
    months=rows(Z/'逐月盈亏来源.csv')
    focus={r['sig'] for r in months if int(r['both_lo_rank'])<=3}
    check(len(gaps)==353 and sum(r['sig'] in focus for r in gaps)==8,'scope')
    prev={(r['d'],r['sid']):float(r['trial']) for r in rows(G/'逐股情景.csv') if r['trial']}
    prev.update({(r['d'],r['sid']):float(r['right_price']) for r in rows(E/'剩余132项.csv') if r['right_price']})
    check(len(prev)==225,'prior')
    def bar(sym,dt):
        [z]=q("""select open::double,close::double,closeunadj::double,volume::double,low::double,high::double
                 from stocks where ticker=? and date=?""",[sym,dt]).fetchall()
        op,cl,raw,v,lo,hi=z
        check(0<lo<=op<=hi and 0<cl and 0<raw and v>0,(sym,dt))
        return op,cl,raw,v
    def action(sym,act,dt):
        [(val,)]=q("select value::double from actions where ticker=? and action=? and date=?",[sym,act,dt]).fetchall()
        return val
    terms={'MLNX':('2020-04-24','2020-04-27',125.),'LOGM':('2020-08-28','2020-08-31',86.05),'SORL':('2020-05-14','2020-05-15',4.72)}
    divs={'CGNX':('2017-11-16','2017-12-04',2,.09),'AAPL':('2020-08-07','2020-08-31',4,.82)}
    detail=[]
    for r in gaps:
        if r['sig'] not in focus and r['px'] is None:continue
        t,d,en,ex=r['ticker'],r['sig'],r['en'],r['ex']
        check(r['cg']>r['k'] and r['inc'] is None,'benchmark only')
        op,cl,raw,_=bar(t,en)
        check(isclose(op,r['a']),'entry')
        z=dict(r,category='',source_day='',event_day='',unit='',amount='',trial='',prior='',delta_pp='',new_pp='')
        key=d,r['sid']
        if key in prev:z['prior']=prev[key]
        if t in terms:
            vd,sd,cash=terms[t]
            check(en<vd<=sd<=ex and action(t,'acquisitioncash',vd)==cash and raw==cl,'cash')
            z.update(category='CASH_CLAIM',source_day=vd,event_day=sd,unit='USD/share',amount=cash,trial=cash/op-1)
        elif t=='SPWRQ':
            check(en<'2020-08-17'<'2020-08-26'<ex and raw==cl,'spinoff record')
            factor=action(t,'spinoff','2020-08-27')
            check(factor==action('MAXNQ','spunofffrom','2020-08-27')==.125,'ratio')
            a,c,u,_=bar('MAXNQ',ex)
            parent,c0,u0,_=bar(t,ex)
            check(c0==u0 and parent==r['b'] and c/u==100,'basis')
            check(q("""select count(*) from actions where ticker in ('MAXNQ','SPWRQ') and date between ? and ?
                      and action like '%split%'""",[en,ex]).fetchone()==(0,),'child units')
            # Value the distributed share once. Fractional-share cash settlement is unknown.
            z.update(category='SPIN_PRO_RATA',source_day='2020-08-27',event_day='2020-08-26',
                  unit='USD/child',amount=a*u/c,trial=(parent+factor*a*u/c)/op-1)
        elif t in ('QBAK','TRNX'):
            end,_,_,_=bar(t,ex)
            day='2020-04-30' if t=='QBAK' else '2020-05-04'
            check(end==r['b'] and q("select contraname from actions where ticker=? and action='exchangeto' and date=?",
                                     [t,day]).fetchone()==('OTC',),'venue')
            z.update(category='ENTRY_OTC' if en==day else 'TRANSFER_OTC',source_day=day,unit='price ratio',trial=end/op-1)
        elif t in divs:
            dist,sd,factor,cash=divs[t]
            check(en<dist<sd<=ex and action(t,'split',sd)==factor and action(t,'dividend',dist)==cash/factor,'dividend')
            check(isclose(raw/cl,factor,rel_tol=1e-4),'split ratio')
            z.update(category='CASH_NOT_REINVESTED',source_day=dist,event_day=sd,amount=cash/factor,unit='USD/adjusted share',
                trial=cash/factor/op)
        else:
            check(t=='KEQU' and q("select volume::double from stocks where ticker='KEQU' and date='2016-06-09'").fetchone()==(0.,),'KEQU')
            z.update(category='ZERO_VOLUME_PENDING')
        if z['trial']!='':
            z['delta_pp']=-100*z['trial']/r['n']
            if key in prev:check(isclose(prev[key],z['trial'],abs_tol=1e-12),'duplicate')
            else:z['new_pp']=z['delta_pp']
        detail.append(z)
    check(len(detail)==10 and sum(x['new_pp']!='' for x in detail)==3,'additional')
    save(td/'权益逐股.csv',detail)
    for m in months:
        m['new_pp']=fsum(z['new_pp'] for z in detail if z['sig']==m['sig'] and z['new_pp']!='')
        m['claim_only']=fsum(z['delta_pp'] for z in detail if z['sig']==m['sig'] and z['category'] in
            ('CASH_CLAIM','SPIN_PRO_RATA','CASH_NOT_REINVESTED'))
        m['all_trials']=float(m['trial_pp'])+m['new_pp']
    data=[]
    for base in ('both','free_pool'):
        for b in ('lo','hi'):
            key=base+'_'+b
            for col in ('original','claim_only','all_trials'):
                def value(m):return float(m[key])+(m[col] if col!='original' else 0.)
                ranking=sorted(months,key=value,reverse=True)
                for tag,part in [('all',months),('focus',[m for m in months if m['sig'] in focus]),
                     ('rest',[m for m in months if m['sig'] not in focus]),('ex_best3_again',ranking[3:]),
                     ('first',months[:35]),('last',months[35:])]+[('exclude_'+y,[m for m in months if m['sig'][:4]!=y])
                                                         for y in sorted({m['sig'][:4] for m in months})]:
                    data.append(dict(base=base,bound=b,scenario=col,part=tag,periods=len(part),pp=fmean(value(x) for x in part),
                        wins=sum(value(x)>0 for x in part),highest=','.join(x['sig'] for x in ranking[:3])))
    save(td/'逐月权益试算.csv',months)
    save(td/'三月及逐年敏感度.csv',data)
    return pins,dict(gaps=len(gaps),documented=len(docs),supported_scenarios=len(prev)+3,missing=125,changed=3,
       prior=225,unpriced=124,pending_distribution=1,additional_mean_pp=fsum(m['new_pp'] for m in months)/70)
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

