"""Bind evidence to the actual filing, distinguish timing and instrument scope."""
from split_filings import *
from decimal import Decimal
cases={
'HCYT':('000149315222017007',1000,'EFFECTIVE','1,000-1 reverse stock split','effectuated on June 13, 2022'),
'KALRQ':('000149315222036277',100,'PROPOSAL','100-for-1','Reverse Stock Split Proposal'),
'LICT':('000108877105000075',100,'SCHEDULED','one-for-one hundred reverse stock split','on or about November 10, 2005'),
'MCOM':('000107997323001689',150,'TRADING_CONFIRMED','1-for-150','post-reverse split basis on December 4, 2023'),
'MHUAF':('000121390025112090',100,'RESOLUTION','one hundred (100)','consolidated into one'),
'PCOA':('000129993317001212',100,'SCHEDULED','effected a 1-for-100','on or about December 5, 2017'),
'RITR':('000121390026118258',250,'COMPOUND','1-for-250','November 12, 2026','two separate, sequential share consolidations'),
'RSLS1':('000155837019011067',120,'AFTER_CLOSE','1-for-120','became effective after the close of market'),
'SING':('000147793224004896',100,'OPEN_DATE','1-for-100','open of business on August 15, 2024'),
'VIVK':('000182912626004048',200,'EFFECTIVE','On March 24, 2026, the Company effected a 1-for-200'),
'WBUY':('000121390025031265',120,'COMPOUND_DATE_REVIEW','aggregate 1-for-120','April 10, 2025'),
'ZCAR':('000121390024088548',100,'SCHEDULED','(1:100) reverse stock split','market opens on October 22, 2024'),

'AIM':('000164117225014899',100,'AMENDMENT_ONLY','one for 100 basis','June 10, 2025'),
'BINI':('000182912625007611',250,'TRADING_CONFIRMED','every 250 shares','began trading on a split-adjusted basis when the Nasdaq Stock Market opened for trading on September 22, 2025'),
'CERO':('000121390025001156',100,'EFFECTIVE','January 8, 2025','effected a 1-for-100 reverse stock split'),
'DCTH1':('000119312517331967',350,'SCHEDULED','1-for-350','will take effect at the open of business on November 6, 2017'),
'DIAL1':('000095012309038171',200,'TIMING_REVIEW','200 to 1 reverse stock split','occurred on August 3, 2009'),
'DVXE1':('000095013400009841',156,'RECAPITALIZATION','reverse stock split of every 156 outstanding shares of common stock into one share',),
'ELOX':('000114420413061794',100,'SCHEDULED','1:100 reverse stock split','to take effect on October 21, 2013'),
'ELVR':('000110465925092149',150,'ORDINARY_VS_ADS','every 150 Sayona Shares held by a Sayona Shareholder into 1 Sayona Share','22 September 2025'),
'GIBO':('000164117225024768',200,'SCHEDULED','two hundred (200)-for-one (1)','opening of trading on August 20, 2025'),
}
def verify():
    meta=read(index)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(ref['path']))==meta['catalog']==ref['sha256'],'catalog')
    result=[]
    with connect() as d:
        q=d.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        for e in meta['events']:
            if not e['priority']:continue
            t=e['ticker']
            p=Q/('Q09_priority_'+t+'_'+e['date']+'.json')
            rec=read(p)
            check(rec['event']==e and rec['index_sha256']==sha(index),'event')
            r=dict(ticker=t,date=e['date'],value=e['value'],action=e['action'],file_hash=sha(p),scope='NEEDS_REVIEW',eligibility='HOLD')
            result.append(r)
            if t in cases:
                acc,n,scope,*terms=cases[t]
                doc,=[x for x in rec['docs'] if acc in x['path']]
                raw,body=fetch(doc['path'])
                check(raw==doc['raw'] and all(term in body for term in terms),'filing mismatch '+t)
                val=Decimal(e['value'])
                exact=Decimal(1)/Decimal(n)
                r.update(scope=scope,old_shares=n,new_shares=1,source=raw,terms=terms,ratio_within_display_precision=abs(val-exact)<=Decimal(1).scaleb(val.as_tuple().exponent)/2)
                if t=='ELVR':
                    check(e['action']=='adrratiosplit' and all(x in body for x in ['each previously representing 1,500 Sayona Shares','each Sayona ADS now represents 10 Sayona Shares','no changes to the number of Sayona ADSs issued and outstanding']),'ADS evidence')
                    check(1500==n*10,'underlying conversion')
                    r.update(underlying_per_ads_before=1500,underlying_per_ads_after=10,ads_units_multiplier=1,scope='ADS_UNITS_UNCHANGED',ratio_applies_to='underlying only')
            if t=='KEGX':
                proof=read(Q/'Q03_issuer.json')
                check(proof['catalog']==meta['catalog'],'KEGX')
                r.update(scope='SUCCESSOR_EQUITY',evidence=sha(Q/'Q03_issuer.json'))
            bars=q("""select date,closeunadj,close from src.candidate.stocks where ticker=? and date<=? order by date desc limit 2""",[t,e['date']]).fetchall()
            if len(bars)==2 and bars[0][0]==e['date'] and all(Decimal(v)>0 for b in bars for v in b[1:]):
                r['observations']=bars
                r['implied_ratio']=str(Decimal(bars[0][2])*Decimal(bars[1][1])/(Decimal(bars[1][2])*Decimal(bars[0][1])))
    check(len(result)==27 and set(cases)<=set(x['ticker'] for x in result),'coverage')
    write(Q/'Q08_filing_review.json',dict(status='PARTIAL',catalog=meta['catalog'],at=now(),events=result,usage='Price ratios are same provider checks. Scheduled, effective and traded dates differ. No automatic amendment.'))
    check(read(Q/'Q08_filing_review.json')['events']==json.loads(json.dumps(result)),'readback')
    print([(r['ticker'],r['scope'],r.get('ratio_within_display_precision'),r.get('implied_ratio','')[:10]) for r in result if r['scope']!='NEEDS_REVIEW'])
if __name__=='__main__':
    guard()
    with external_output_lock(M/'申报.lock'):verify()
