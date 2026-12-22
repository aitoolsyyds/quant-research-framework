"""Test two opposing filing interpretations after extension of the transfer-only screen."""
from pathlib import Path
from center import O,M,V,guard,read,sha,check
from governance import WORK,PLAN,RULE
from evidence import save_new
from review_amounts import clean
from listing_opening_check import OUT as CLASS
from listing_report import OUT as TAPE,POLICY as BASE
from transfer_opening_check import original
from governance import SNAP
from evidence import acquisition
from center import external_output_lock
from sec_snapshot import PACKAGE,RECEIPT
from listing_impact import OUT as LINKS
import json, zipfile, time
files={'CABR':('2020737/000149315225023919/form8-k.htm','commenced trading on the Nasdaq on November 13, 2025'),
       'NOMA':('1994214/000149315225024710/form10-q.htm','On October 31, 2025 the Company completed the direct listing of its Class A common stock')}
base=O/'01_原始数据源/SEC/原始申报文件'
def issuer_rows():
 with zipfile.ZipFile(PACKAGE) as z:
  for symbol,(rel,phrase) in files.items():
   cik,accession,filename=rel.split('/')
   member='CIK'+cik.zfill(10)+'.json'
   f=json.loads(z.read(member))
   index=f['filings']['recent']
   i,=[i for i,a in enumerate(index['accessionNumber']) if a.replace('-','')==accession]
   check(index['primaryDocument'][i]==filename,'附件')
   yield symbol,dict(cik=cik.zfill(10),member=member,ordinal=i,**{k:index[k][i] for k in ['form','acceptanceDateTime','primaryDocument','filingDate','accessionNumber']})

SCRIPT=Path(__file__)
OUT=WORK/'新增证券发行人复核'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='用两个相反交易日案例检测把新增记录或外部日线当作交易日的误报风险。',
    范围='CABR 的 8-K 与 NOMA 的 10-Q。仅报告原文对应的市场、日期与主体。不能推广到其他案例。',
    业务边界='发行人确认日期均在其后披露，不能用于伪造历史已知时刻。直接上市日、开始交易日及实际收盘价属于不同证据。',
    输入='SEC 原文及提交索引、Nasdaq 证券新增行、监管报送、外部报价和原试算键。',
    判断规则='原文必须指明事件类型及日历日，按主档候选核对 CIK、申报号和文件。记录原文定位及申报接收时刻。保留未确认的价格、上市首日、身份和日表输入。')
DATES={'CABR':('2025-11-12','2025-11-13','8-K','NO_REPORT','NASDAQ_TRADING_START'),
       'NOMA':('2025-10-31','2025-10-31','10-Q','OBSERVED','DIRECT_LISTING')}
DIGEST={'CABR':'1f42d1567ca0950867f3ba3325114605249edc2cdc1eda89741ade6e575d96a7','NOMA':'77c48c879fe73128ba6ff9bbc9359d1ecf16d4eaaa409b13fe06ae923f0dcf9c'}
def verify():
    guard(OUT,2<<30)
    check(sha(PACKAGE)==read(RECEIPT)['digest']=='6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31','申报索引')
    pins=[(TAPE/'trial/成交复核.json','510f0beb7729d2e2d19d9fa195964936b100fd5d274d681220f5d2e50622f99c'),
          (CLASS/'独立复核.json','7343b9b1a2813552fb26ac299816dd435e2b6671e4d0dc0365ad752941c07de8'),
          (LINKS/'用途复核.json','b1164016f1e610ee92cd68ace8296d36e5c2ffb48d5edc318306d04b5b652922')]
    check(all(sha(p)==h for p,h in pins) and sha(LINKS/'逐日线索.json')==read(pins[2][0])['source']
        and sha(CLASS/'原件类型和隔离.json')==read(pins[1][0])['files']['原件类型和隔离.json'],'线索')
    master=Path(read(SNAP)['tickers']['path'])
    check(sha(master)==acquisition()['tables']['tickers']['sha256'],'原始身份')
    roles={i:r for i,r in original(master) if r['table']=='stocks' and r['ticker'] in files}
    result={}
    for t,header in issuer_rows():
        rel,claim=files[t]
        file=base/rel
        receipt=file.with_suffix(file.suffix+'.json')
        meta=read(receipt)
        check(meta['sha256']==sha(file)==DIGEST[t] and meta['url']=='https://www.sec.gov/Archives/edgar/data/'+rel
            and meta['bytes']==file.stat().st_size,'来源')
        text=clean(file.read_text(errors='replace'))
        day,event_date,typ,expected,label=DATES[t]
        obs,=[r for r in read(LINKS/'逐日线索.json') if r['ticker']==t and r['day']==day]
        item,=[r for r in read(CLASS/'原件类型和隔离.json') if r['source']==obs['event']]
        identity=roles[item['role'][0]]
        check(t in text and claim in text and header['form']==typ and identity['secfilings'].endswith('CIK='+header['cik'])
              and identity['ticker']==t and 'SHARADAR:'+identity['permaticker']==item['hint']
              and item['hint']==obs['candidate'] and header['acceptanceDateTime'][:10]>event_date,'主体与日期')
        d=TAPE/'trial'/(day+'.json')
        tape=read(d)['checks'][t]
        check(sha(d)==read(pins[0][0])['days'][day] and tape['state']==expected,'报送')
        first=identity['firstpricedate']
        if t=='CABR':
            check(day<first==event_date,'挂牌交易起点')
            state='DO_NOT_BACKFILL_EARLIER_NASDAQ_SESSION'
        else:
            check(day==event_date<first and tape['receipt']['positive'],'挂牌日与报送')
            state='LISTED_AND_REPORTED_PRICE_AND_IDENTITY_TO_VERIFY'
        result[t]=dict(url=meta['url'],file=str(file),digest=sha(file),receipt=sha(receipt),header=header,
            filing_event=label,event_date=event_date,normalized_offset=text.index(claim),nasdaq_event=item['source'],
            nasdaq_added=item['date'],test_day=day,first_quote=first,report=tape,decision=state,
            prior_candidate=obs['qualification'],eligible=False,historical_availability=None)
    OUT.mkdir(parents=True,exist_ok=True)
    p=OUT/'披露边界.json'
    print(p,save_new(p,dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,
          inputs={str(f):h for f,h in pins},master=sha(master),edgar=sha(RECEIPT),cases=result,eligible=False)),list(result))
if __name__=='__main__':
    with external_output_lock(M/'新增证券披露复核.lock'):verify()
