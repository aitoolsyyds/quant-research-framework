"""Reconcile original balance-sheet values by issuer, accession, period, unit and tag."""
from quality import Q,old
from center import O,M,ROOT,read,write,guard,now,sha,check,external_output_lock
from dividend_facts import source
from split_filings import archive
from normalize import connect
from pathlib import Path
from collections import defaultdict,Counter
from decimal import Decimal
import zipfile,json,csv
tags={'assets':'Assets','liabilities':'Liabilities','equity':'StockholdersEquity'}
extra=['LiabilitiesCurrent','MinorityInterest','StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest','LiabilitiesAndStockholdersEquity']
def digest(p):
    v=sha(p)
    check(v==read(Path(str(p)+'.meta.json'))['sha256'],p.name)
    return v
def submissions(z,cik):
    data=json.loads(z.read('CIK'+cik+'.json'))
    check(int(data['cik'])==int(cik),'issuer')
    out={}
    for a in [data['filings']['recent']]+[json.loads(z.read(x['name'])) for x in data['filings']['files']]:
        for i,acc in enumerate(a['accessionNumber']):
            out[acc]={k:a[k][i] for k in ['form','filingDate','acceptanceDateTime','primaryDocument']}
    return out
def fsds(path,targets,additional=()):
    report={}
    with zipfile.ZipFile(path) as z:
        for name in ('sub.txt','num.txt'):
            with z.open(name) as f:
                fields=f.readline().decode().strip().split('\t')
                for line in f:
                    if line[:20] not in targets:continue
                    row=dict(zip(fields,line.decode('utf-8',errors='replace').rstrip('\r\n').split('\t')))
                    acc=row['adsh']
                    if name=='sub.txt':
                        report[acc]=dict(cik=row['cik'],form=row['form'],accepted=row['accepted'],values={})
                    elif (row['tag'] in list(tags.values())+extra+list(additional) and row['uom']=='USD' and row['qtrs']=='0'
                          and not row.get('coreg') and not row.get('segments') and row['ddate']==targets[line[:20]] and row['value']):
                        report[acc]['values'].setdefault(row['tag'],[]).append(str(Decimal(row['value']).normalize()))
    return report
def run():
    guard(Q)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(ref['path']))==ref['sha256'],'database')
    previous=Q/'候选更正复查.json'
    first=read(previous)
    fixes=old/'amount_fixes.parquet'
    check(sha(fixes)==first['summary']['fixes_sha256'],'suggestions')
    inputs={str(p.resolve()):digest(p) for p in (source,archive)}
    with connect() as db:
        documents=dict(db.execute('select distinct accession,url from read_parquet(?)',[str(fixes)]).fetchall())
    batches=defaultdict(dict)
    evidence={}
    with zipfile.ZipFile(source) as facts,zipfile.ZipFile(archive) as subs:
        for item in first['rows']:
            acc=item['accession']
            if acc in evidence:continue
            ticker,dimension,day,period=item['key']
            path=old/'originals'/(acc+'.html')
            if not path.exists():path=ROOT/'因子历史库/公共输入/财报/差异更正-v1'/(acc+'.html')
            check(sha(path)==item['doc_sha256'],'filing')
            url=documents[acc]
            cik=url.split('/')[-3].zfill(10)
            mapping=submissions(subs,cik)
            filing=mapping[acc]
            check(url.endswith('/'+acc.replace('-','')+'/'+filing['primaryDocument']),'document identity '+ticker)
            raw=json.loads(facts.read('CIK'+cik+'.json'))
            check(int(raw['cik'])==int(cik),'fact issuer')
            matched={}
            for concept in list(tags.values())+extra:
                values=raw['facts'].get('us-gaap',{}).get(concept,{}).get('units',{}).get('USD',[])
                matched[concept]=[dict(value=x['val'],accession=x['accn'],filed=x['filed'],form=x['form'],accepted=mapping.get(x['accn'],{}).get('acceptanceDateTime')) for x in values if x['end']==period and not x.get('start')]
            info=dict(cik=cik,ticker=ticker,period=period,url=url,source_sha256=item['doc_sha256'],filing=filing,facts=matched)
            evidence[acc]=info
            f=filing['filingDate']
            batch=f[:4]+'q'+str((int(f[5:7])-1)//3+1)
            batches[batch][acc.encode()]=period.replace('-','')
    for batch,targets in sorted(batches.items()):
        p=source.parent/'fsds'/(batch+'.zip')
        inputs[str(p.resolve())]=digest(p)
        data=fsds(p,targets)
        for acc in targets:
            item=evidence[acc.decode()]
            result=data.get(acc.decode())
            if result:check(int(result['cik'])==int(item['cik']),'FSDS issuer')
            item['fsds']=result
        print(batch,len(data),flush=True)
    rows=[]
    for item in first['rows']:
        acc=item['accession']
        ticker,dimension,day,period=item['key']
        doc=evidence[acc]
        for col,tag in tags.items():
            v=item['fields'][col]
            candidate=v['candidate']
            facts=doc['facts'][tag]
            exact=set(x['value'] for x in facts if x['accession']==acc)
            extracted=set(Decimal(a) for a in (doc['fsds'] or {}).get('values',{}).get(tag,[]))
            later=sorted(set(x['accession'] for x in facts if x['filed']>doc['filing']['filingDate'] and x['value']!=candidate))
            if exact-{candidate} or extracted-{candidate}:state='CONFLICT'
            elif not exact or not extracted:state='MISSING_EXACT_TAG'
            elif not v['matching_rows'] or not v['old_matches']:state='SOURCE_REVIEW'
            else:state='ORIGINAL_MATCH'
            if dimension.startswith('MR'):scope='REVIEW_RESTATEMENT'
            elif day!=doc['filing']['filingDate']:scope='DATE_REVIEW'
            elif state=='ORIGINAL_MATCH':scope='SUPPORTED_ORIGINAL'
            else:scope=state
            rows.append(dict(key=item['key'],field=col,accession=acc,old=v['latest'],candidate=candidate,unit='USD',tag=tag,
                state=state,scope=scope,other_later_values=later,eligibility='HOLD'))
    check(len(rows)==132 and len({(*x['key'],x['field']) for x in rows})==132,'scope')
    report=dict(at=now(),catalog=ref['sha256'],status='PARTIAL',prior=sha(previous),inputs=inputs,documents=evidence,rows=rows,
        counts=dict(Counter(x['scope'] for x in rows)),limits='SEC renderings of same filing. Later values may relate to a predecessor or different context. No original-to-restated copy, no provider availability assumption.')
    dest=Q/'Q13_vintages.json'
    write(dest,report)
    check(read(dest)==report,'readback')
    print(report['counts'])
if __name__=='__main__':
    guard()
    with external_output_lock(M/'金额复核.lock'):run()
