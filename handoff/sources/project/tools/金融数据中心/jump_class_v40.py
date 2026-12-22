"""Filing-based class checks on 2020 reversal windows; preserve every frozen position."""
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime
from zipfile import ZipFile
import re
from returns_v40 import M,F,guard,check,external_output_lock,connect,read,write,now,sha,inputs
from gp_months_v40 import X,bind,save,rows
from short_clock_report_v40 import OUT as R
from short_pair_v40 import OUT as S
from short_reprice_v40 import OUT as N
from venue_dates_v40 import RAW,verify_doc,clean,compact,PACKAGE,filings,RECEIPT
from sec_snapshot import verify
from same_jump_v40 import OUT as J
CODE=Path(__file__).resolve()
OUT=X/('大涨证券类别证据-'+sha(CODE)[:12])
DOCS=["1675634/000110465920038474/tm2013851d1_8k.htm","1449488/000144948815000013/compressco2014123110k.htm","1449488/000144948816000090/cclp2015123110k.htm","1449488/000144948817000004/cclp2016123110k.htm","1449488/000144948818000002/cclp2017123110k.htm","1449488/000144948819000004/cclp2018123110k.htm","1449488/000144948820000005/cclp2019123110k.htm","1449488/000144948820000018/tti-20200930.htm"]
NOTE='仅按冻结席位核查申报与合伙份额错分，不改原池或重排。SEC登记线索不能证明实际开盘竞价、成交或当日未停牌。'
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    bind(pins,R,'b3aa88f0301c4374d8a1afb11d78d2eaa3146857767e1bcd87ecdce228d9a192','反转大涨与原成交压力.csv','逐年及分段.csv')
    bind(pins,J,'1fc157114cf05ca148cd651a6e639b0c900b323e1ec1b60a8e6d8470de68755a','同一交易窗口.csv')
    bind(pins,S,'7bc4ef4855a4b5f3d89b8aef06c017c6059506349e24662c92a273abfb891a18','短线同码两端.parquet')
    bind(pins,N,'4b3ed97984e9a4c03919463fc62d8eda893cf91a1e5523e816368f95b5a78d9f','短线费用情景.csv')
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','SEC data')
    pins[str(RECEIPT)]=sha(RECEIPT)
    q=db.execute
    targets=[r for r in rows(R/'反转大涨与原成交压力.csv') if r['d'].startswith('2020')]
    reference={(x['sid'],x['en'],x['ex']):x for x in rows(J/'同一交易窗口.csv')}
    symbols=sorted({r['ticker'] for r in targets})
    check(len(targets)==35 and len(symbols)==23,'seat list')
    registration=[]
    def verify_filing(rel,v):
        check(rel.endswith('/'+v[0].replace('-','')+'/'+v[6]),'filing ID')
        meta=verify_doc(rel)
        p=RAW/rel
        pins[str(p)]=meta['sha256']
        pins[str(p.with_suffix('.htm.json'))]=meta['receipt']
        s=compact(clean(p.read_text(errors='replace')))
        record=dict(accepted=v[5],form=v[1],accession=v[0],url='https://www.sec.gov/Archives/edgar/data/'+rel,sha256=meta['sha256'])
        return s,record
    with ZipFile(PACKAGE) as z:
        indexes={}
        for ticker in symbols:
            rd=[x for x in targets if x['ticker']==ticker]
            (cik,cat,sid),=q("""select right(secfilings,10),category,'SHARADAR:'||permaticker from tickers
                              where ticker=? and "table"='stocks'""",[ticker]).fetchall()
            check(all(r['sid']==sid for r in rd) and cat.startswith('Domestic Common Stock'),'map')
            by=sorted([v for v in filings(z,cik,'') if v[1] in ('10-K','10-Q','8-K') and v[5]<'2021'],key=lambda v:v[5])
            indexes[ticker]=by
            first=min(x['d'] for x in rd)
            v=max([a for a in by if a[1] in ('10-K','10-Q') and a[5][:10]<=first],key=lambda a:a[5])
            if ticker=='PIXY':v,=[a for a in by if a[0].replace('-','')==DOCS[0].split('/')[1]]
            rel=str(int(cik))+'/'+v[0].replace('-','')+'/'+v[6]
            txt,doc=verify_filing(rel,v)
            if ticker=='CCLP':
                anchor='common units representing limited partnership interests cclp nasdaq'
                check(rel==DOCS[-2] and anchor in txt,'CCLP')
            elif ticker=='GDEN':
                anchor='nasdaq global market under the ticker symbol gden'
                check(anchor in txt and 'common stock, $0.01 par value the nasdaq stock market' in txt,'GDEN')
            else:
                s=txt[txt.index('trading symbol'):][:380]
                check('common stock' in s or 'common shares' in s,ticker)
                term=re.search(r'\b'+ticker.lower()+r'\b(?: uswsw)?(?: the)? nasdaq',s)
                check(term is not None,ticker)
                anchor=term.group()
            for r in rd:
                (ct,rank),=q("""select cutoff,down_r from pool join w using(lane,d,en,ex)
                     where lane='short' and sid=? and ticker=? and d=?""",[sid,ticker,r['d']]).fetchall()
                check(datetime.fromisoformat(v[5])<ct and rank==int(r['down_r']),'clock')
                prior=reference[sid,r['dt1'],r['dt2']]
                check(prior['signal'+r['t']]==r['d'] and abs(float(prior['px'])-float(r['r']))<1e-10,'window')
                registration.append(dict(shift=r['t'],ticker=ticker,sid=sid,signal=r['d'],cutoff=ct.isoformat(),
                    entry=r['dt1'],exit=r['dt2'],rank=rank,vendor=cat,classification='LP_UNIT_CONFLICT' if ticker=='CCLP' else 'COMMON_FILING_ONLY',
                    anchor=anchor,**doc,price_comparison=r['flag'],price_return=r['scenario'],
                    adv1=float(r['peak_adv'])>.01,entry_feed=prior['feed_in'],exit_feed=prior['feed_out'],
                    reported_both=all(prior[k] and float(prior[k])>0 for k in ['reported_in','reported_out']),
                    auction_verified=False))
        dated=[]
        for rel in DOCS[1:]:
            v,=[v for v in indexes['CCLP'] if v[0].replace('-','')==rel.split('/')[1]]
            txt,doc=verify_filing(rel,v)
            check('common units representing limited partnership interests' in txt and
                 ('cclp nasdaq' in txt or 'nasdaq exchange under the symbol “cclp' in txt),'history')
            dated.append(doc)
    save(td/'逐席登记与成交依据.csv',registration)
    save(td/'合伙份额历年申报.csv',dated)
    db.read_parquet(str(S/'短线同码两端.parquet')).create_view('paired')
    check(q("""select count(*),count(distinct sid),countif(lane='long'),countif(up_r<=20),countif(down_r<=20)
        from pool where ticker='CCLP'""").fetchone()==(1279,1,0,28,45),'all frozen')
    ledger=[]
    for d,ct,up,down,n in q("""select p.d,w.cutoff,p.up_r,p.down_r,w.scored_n from pool p
          join w using(lane,d,en,ex) where p.sid='SHARADAR:193351' and p.lane='short' order by d""").fetchall():
        latest=max((f for f in dated if datetime.fromisoformat(f['accepted'])<ct),key=lambda f:f['accepted'])
        ledger.append(dict(d=d,sid='SHARADAR:193351',ticker='CCLP',cutoff=ct.isoformat(),evidence=latest['accession'],
               pool_size=n,up=up,down=down,issuer_class='LIMITED_PARTNERSHIP_UNIT',ordinary_allowed=False,
               treatment='ISOLATE_FOR_ORDINARY_RESEARCH',frozen_preserved=True))
    check(len(ledger)==1279 and len({r['evidence'] for r in ledger})==7,'dated evidence')
    save(td/'普通股资格冲突逐日.csv',ledger)
    result=[]
    fees=rows(N/'短线费用情景.csv')
    for m in ('up_r','down_r'):
        for t in (0,1):
            v,=[a for a in fees if (a['method'],a['scope'],a['shift'],a['segment'],a['baseline'])==(m,'top20',str(t),'all','both')]
            count,k,px,inc,base,net=q(f"""select count(*),countif({m}<=20),fsum(if({m}<=20,r*5,0))/1507,
              fsum(if({m}<=20,cash*5,0))/1507,fsum((r+cash)*100/n)/1507,fsum((if({m}<=20,.05,0)-1/n)*(r+cash))*100/1507
              from paired where t=? and ticker='CCLP' and r is not null and cash is not null and delta is null""",[t]).fetchone()
            check(count==1278 and abs(net-(px+inc-base))<1e-10,'contribution')
            result.append(dict(method=m,t=t,days=1507,affected_days=count,top=k,selected_price_pp=px,selected_cash_pp=inc,
                pool_pp=base,net_pp=net,prior_lo=v['other25_pp_lo'],prior_hi=v['other25_pp_hi'],
                other_lo=float(v['other25_pp_lo'])-net,other_hi=float(v['other25_pp_hi'])-net))
    save(td/'合伙份额贡献.csv',result)
    return pins,dict(seats=len(registration),symbols=len(symbols),windows=len(set((r['sid'],r['entry'],r['exit']) for r in registration)),
       ordinary_clues=sum(r['classification']=='COMMON_FILING_ONLY' for r in registration),lp_days=len(ledger),auction_proven=0)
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

