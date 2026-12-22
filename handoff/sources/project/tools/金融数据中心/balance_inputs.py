"""Recover only same-accession, same-instant USD balance sheet data."""
from vintages import *
def collect():
    guard(Q)
    v=read(Q/'Q13_vintages.json')
    c=read(Q/'Q21_balance_overlay.json')
    check(c['source']==sha(Q/'Q13_vintages.json') and digest(source)==v['inputs'][str(source.resolve())],'vintages')
    batches=defaultdict(dict)
    facts={}
    concepts=['AssetsCurrent','AssetsNoncurrent','LiabilitiesCurrent','LiabilitiesNoncurrent','StockholdersEquity','Assets','Liabilities']
    with zipfile.ZipFile(source) as z:
        for acc,d in v['documents'].items():
            if d['ticker']=='EVRL':continue
            doc=json.loads(z.read('CIK'+d['cik']+'.json'))
            check(int(doc['cik'])==int(d['cik']),'identity')
            ids=[(acc,d['filing']['filingDate'])]
            if d['ticker']=='ASBP':ids.append(('0001641172-25-023566','2025-08-13'))
            for a,f in ids:
                quarter=f[:4]+'q'+str((int(f[5:7])-1)//3+1)
                batches[quarter][a.encode()]=d['period'].replace('-','')
                values={}
                for tag in concepts:
                    vals=doc['facts']['us-gaap'].get(tag,{}).get('units',{}).get('USD',[])
                    values[tag]=sorted({x['val'] for x in vals if x['end']==d['period'] and not x.get('start') and x['accn']==a and x['filed']==f})
                facts[a]=dict(facts=values,cik=d['cik'],filed=f,period=d['period'],ticker=d['ticker'])
    for quarter,targets in sorted(batches.items()):
        path=source.parent/'fsds'/(quarter+'.zip')
        check(digest(path)==v['inputs'].get(str(path.resolve()),c['quarter_sha256']),'quarter')
        info=fsds(path,targets,concepts)
        for code in targets:
            a=code.decode()
            row=facts[a]
            check(int(info[a]['cik'])==int(row['cik']),'issuer')
            row['fsds']=info[a]['values']
            verified={}
            for k,vals in row['facts'].items():
                if len(vals)==1 and set(map(Decimal,row['fsds'].get(k,[])))=={Decimal(vals[0])}:verified[k]=vals[0]
            row['verified']=verified
        print(quarter,flush=True)
    write(Q/'Q11_components.json',dict(at=now(),catalog=v['catalog'],status='PARTIAL',original=sha(Q/'Q13_vintages.json'),overlay=sha(Q/'Q21_balance_overlay.json'),documents=facts,unit='USD',scope='SEC Companyfacts and FSDS concordance only, not independent issuers.'))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'金额复核.lock'):collect()
