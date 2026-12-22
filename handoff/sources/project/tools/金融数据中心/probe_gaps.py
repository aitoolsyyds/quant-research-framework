"""Request narrow, read-only endpoint slices for every internal price date gap."""
from center import M,O,V,guard,now,sha,write,read,check,external_output_lock,A
from quality import Q
from pathlib import Path
from datetime import date,timedelta
import urllib.request,urllib.parse,urllib.error,json,hashlib
from acquire import retry
from normalize import connect

def audit(edges=False):
    guard()
    key=(Path.home()/'.config/quant-research/sharadar.key').read_text().strip()
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(ref['path']))==ref['sha256'],'catalog')
    with connect() as d:
        d.execute(f"""attach '{ref['path']}' as archive (read_only)""")
        for t in ['stocks','funds']:
            if edges:
                differences=d.execute(f"""with p as (select ticker,min(date) a,max(date) b from archive.candidate.{t} group by ticker),
                    m as (select ticker,firstpricedate,lastpricedate from archive.candidate.tickers where "table"='{t}')
                    select ticker,a,firstpricedate,b,lastpricedate from p full join m using(ticker)
                    where a is distinct from firstpricedate or b is distinct from lastpricedate order by ticker""").fetchall()
                gaps=dict(catalog=ref['sha256'],checked=now(),status='REVIEW',differences=differences,
                    missing=[[symbol,x] for symbol,a,f,b,l in differences for x,y in [(f,a),(l,b)] if x and x!=y])
                write(Q/('Q05_'+t+'_edges.json'),gaps)
            else:
                gaps=read(Q/('Q05_'+t+'_gaps.json'))
            check(gaps['catalog']==ref['sha256'],'drift')
            for ticker in sorted({s for s,_ in gaps['missing']}):
                target=Q/('Q05_'+t+('_edge_'+ticker if edges else '')+'_query.json')
                check(target.parent==Q,'unsafe ticker')
                if target.exists():
                    prior=read(target)
                    check(prior['catalog']==ref['sha256'] and prior['summary']['ticker']==ticker,'query mismatch')
                    print(prior['summary'])
                    continue
                days=[date.fromisoformat(day) for s,day in gaps['missing'] if s==ticker]
                lo=(min(days)-timedelta(days=7)).isoformat()
                hi=(max(days)+timedelta(days=1)).isoformat()
                params={'ticker':ticker,'from':lo,'to':hi,'format':'json'}
                def query():
                    url=A+'data/'+t+'?'+urllib.parse.urlencode(dict(params,api_key=key))
                    with urllib.request.urlopen(url,timeout=40) as response:
                        result=response.read(1000000)
                        check(key.encode() not in result and response.status==200,'unexpected payload')
                        return result
                payload=retry(query)
                raw=json.loads(payload)
                rows=raw['data']
                check(raw['count']==len(rows) and all(x['ticker']==ticker and lo<=x['date']<=hi for x in rows),'scope')
                bulk=d.execute(f'select date,closeunadj,volume from archive.candidate.{t} where ticker=? and date between ? and ?',[ticker,lo,hi]).fetchall()
                dates={x[0] for x in bulk}
                observed={x['date'] for x in rows}
                summary=dict(ticker=ticker,bulk_count=len(bulk),api_count=len(rows),common_days=len(observed&dates),api_only=sorted(observed-dates),bulk_only=sorted(dates-observed),unresolved=[x.isoformat() for x in days if x.isoformat() not in observed])
                print(summary)
                write(target,dict(checked=now(),params=params,payload_sha256=hashlib.sha256(payload).hexdigest(),catalog=ref['sha256'],summary=summary,rows=rows,source='same provider',status='REVIEW'))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'日历.lock'):
        import sys
        try:audit('--edges' in sys.argv)
        except urllib.error.URLError as e:raise SystemExit(type(e).__name__+' '+str(getattr(e,'code','')))
