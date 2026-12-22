"""Capture verified provider deltas separately from the unmodified snapshot."""
from probe_gaps import *
from decimal import Decimal
import csv,io,os
def capture(edges=False):
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(ref['path']))==ref['sha256'],'catalog drift')
    key=(Path.home()/'.config/quant-research/sharadar.key').read_text().strip()
    with connect() as d:
        d.execute(f"""attach '{ref['path']}' as archive (read_only)""")
        for t in ['stocks','funds']:
            for path in sorted(Q.glob(f'Q05_{t}_edge_*_query.json')) if edges else [Q/f'Q05_{t}_query.json']:
                j=read(path)
                params=dict(j['params'],format='csv')
                check(j['catalog']==ref['sha256'],'probe mismatch')
                def get():
                    url=A+'data/'+t+'?'+urllib.parse.urlencode(dict(params,api_key=key))
                    with urllib.request.urlopen(url,timeout=40) as response:
                        raw=response.read(1000000)
                        check(response.status==200 and key.encode() not in raw,'response')
                        return raw
                payload=retry(get)
                fields=read(M/'冻结任务.json')[t]['fields']
                reader=csv.DictReader(io.StringIO(payload.decode('utf-8-sig')))
                check(reader.fieldnames==fields,'CSV schema')
                rows=list(reader)
                compare={x['date']:x for x in j['rows']}
                check(len(rows)==len(compare)==len({x['date'] for x in rows}),'coverage drift')
                alerts=[]
                additions=[]
                for row in rows:
                    when=row['date']
                    check(row['ticker']==params['ticker'] and when in compare,'unexpected key')
                    def same(a,b):
                        return all(a[c]==b[c] if c in ('date','ticker','lastupdated') else Decimal(str(a[c]))==Decimal(str(b[c])) for c in fields)
                    check(same(row,compare[when]),'response drift')
                    result=d.execute(f'select * from archive.candidate.{t} where ticker=? and date=?',[row['ticker'],when]).fetchall()
                    if result:
                        if not same(row,dict(zip(fields,result[0]))):alerts.append(when)
                        continue
                    check(when in j['summary']['api_only'],'missing key')
                    op,hi,lo,cl,vol,adj,raw=[Decimal(row[k]) for k in ['open','high','low','close','volume','closeadj','closeunadj']]
                    check(0<lo<=min(op,cl)<=max(op,cl)<=hi and vol>=0 and adj>0 and raw>0,'bar integrity')
                    additions.append(dict(**row,state='HOLD_HISTORY',zero_volume=vol==0,source='Sharadar incremental',snapshot=V))
                check(len(additions)==len(j['summary']['api_only']),'delta size')
                out=path.with_name(path.name.replace('_query.json','_supplement.json'))
                record=dict(at=now(),source=sha(path),csv_sha256=hashlib.sha256(payload).hexdigest(),params=params,rows=additions,common_drift=alerts,independent_source=False,published=False)
                if out.exists():
                    prev=read(out)
                    check(prev['rows']==additions and prev['source']==sha(path),'supplement drift')
                else:write(out,record)
                check(read(out)['rows']==additions,'readback')
                print(t,len(additions),alerts)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'日历.lock'):
        import sys
        try:capture('--edges' in sys.argv)
        except urllib.error.URLError as e:raise SystemExit(type(e).__name__+' '+str(getattr(e,'code','')))
