"""Compare the previous suggestions to labeled filing rows, never to unlabeled digit matches."""
from quality import Q,old
from center import guard,sha,write,now,O,M,read,ROOT,external_output_lock
from normalize import connect
from pathlib import Path
import re,html,sys,zipfile,csv,io
from decimal import Decimal
def clean(h):
    return ' '.join(html.unescape(re.sub('<[^>]+>',' ',h)).replace(chr(8203),'').split())
def rows(p):
    body=p.read_text(errors='replace')
    return [clean(s) for s in re.findall(r'<tr\b[^>]*>(.*?)</tr\s*>',body,re.S|re.I)]
def audit():
    guard(Q)
    plan=read(M/'冻结任务.json')
    p=Path(plan['fundamentals']['path'])
    from acquire import download
    download('fundamentals',plan['fundamentals'],True)
    fixes=old/'amount_fixes.parquet'
    with connect() as d:
        cur=d.execute('select * from read_parquet(?)',[str(fixes)])
        cols=[x[0] for x in cur.description]
        suggestions=[dict(zip(cols,line)) for line in cur.fetchall()]
    key=('ticker','dimension','date','reportperiod')
    target={tuple(x[k] for k in key):x for x in suggestions}
    assert len(target)==44
    results=[]
    labels=[r'total assets',r'total (?:current )?liabilities',r'(?:total )?(?:share|stock)holders?.{0,3} (?:equity|deficit)']
    cache={}
    with zipfile.ZipFile(p) as z,z.open(z.namelist()[0]) as f:
        for n,row in enumerate(csv.DictReader(io.TextIOWrapper(f)),1):
            k=tuple(row[c] for c in key)
            if k not in target:continue
            x=target[k]
            acc=x['accession']
            doc=old/'originals'/(acc+'.html')
            if not doc.exists():doc=ROOT/'因子历史库/公共输入/财报/差异更正-v1'/(acc+'.html')
            if doc not in cache:cache[doc]=(sha(doc),rows(doc))
            digest,lines=cache[doc]
            assert digest==x['sha256']
            item=dict(key=k,source_row=n,accession=acc,doc_sha256=digest,decision='HOLD',reason='MR_REQUIRES_VINTAGE' if k[1].startswith('MR') else 'CHECK_LABEL_UNIT_AND_PERIOD',fields={})
            for label,c in zip(labels,['assets','liabilities','equity']):
                val=int(x[c+'_new'])
                display=abs(val)//(1000 if k[0]=='CNTM' else 1)
                hits=[s[:180] for s in lines if re.match(label+r'\b',s,re.I) and re.search(r'(?<![\d,])'+format(display,',')+r'(?![\d,])',s)]
                item['fields'][c]=dict(latest=row[c],old_matches=Decimal(row[c])==x['old_'+c],candidate=val,matching_rows=hits[:3])
            if k[0]=='CNTM':
                item.update(reason='CHECK_NCI_AND_ROUNDING',residual_usd=x['assets_new']-x['liabilities_new']-x['equity_new']-1311000)
            results.append(item)
    summary=dict(at=now(),input_sha256=sha(p),fixes_sha256=sha(fixes),matched=len(results),missing=sorted(set(target)-{x['key'] for x in results}),mr=sum(x['key'][1].startswith('MR') for x in results),labeled=sum(bool(c['matching_rows']) for x in results for c in x['fields'].values()),same_old=sum(c['old_matches'] for x in results for c in x['fields'].values()),applied=0)
    print(summary,flush=True)
    write(Q/'候选更正复查.json',dict(summary=summary,rows=results))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'金额复核.lock'):audit()
