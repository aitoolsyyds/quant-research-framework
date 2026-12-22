"""Reconcile all cumulative disclosures including an SEC ZIP fallback; keep the original HTTP failure."""
import hashlib,json,re,zipfile
from pathlib import Path
from collections import Counter
from decimal import Decimal
from datetime import datetime
from zoneinfo import ZoneInfo
from center import M,V,guard,check,read,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from symbol_filings import RAW
from symbol_documents import clean
from filing_usage_terms import BIND,OUT as BASE_DIR,SCOPE,BRIDGE,AUDIT,path,inspect_one,POLICY as BASE
from filing_cross_timeline import bill
SCRIPT=Path(__file__)
OUT=WORK/'累计原件全件与时点复查'/sha(SCRIPT)[:16]
PROOF=OUT/'复核.json'
PRIOR=BASE_DIR/'累计原件-114-3370c32c5db95651.json'
K='0001275187-17-000008'
POLICY=dict(BASE,目标='保留三次网关超时，从官方完整压缩包恢复该次申报的只读解析副本。回查所有相关原件的提交、时间与使用日。',判断规则='保留压缩包、官方索引、原始成员和可逆换行依据，逐成员核对 CRC 与目录。每项金额组合按最晚的申报及接收日期核对。',业务边界='直接 TXT 仍缺失。压缩包和申报页同源。仅作跨版本差额回查，绝不反写历史。')
def digest(b):return hashlib.sha256(b).hexdigest()
def recover(cfg):
    t=cfg['tasks'][K];f=path(t);p=f.with_name(K+'-index.htm');z=f.with_suffix('.zip')
    check(sha(p)=='9cfe04bffb50b4a33512c50fc7ada361f03f412870b5f135a4ca1cafbfc4a105' and
        sha(z)=='c18f3b2b4bf370705fe22a544d221ee891e9b56947ea4af92fc1ef5b7720999c','官方目录')
    evidence={}
    for a in (p,z):
        m=Path(str(a)+'.json');r=read(m);link='/Archives/edgar/data/'+str(a.relative_to(RAW))
        check(sha(a)==r['sha256'] and a.stat().st_size==r['bytes'] and r['url']=='https://www.sec.gov'+link,'来源')
        evidence[str(a)]=sha(a);evidence[str(m)]=sha(m)
    errors=sorted(BASE_DIR.glob('网关-'+K+'-*.json'))
    check(len(errors)==3 and all(read(x)['code']==504 and read(x)['binding']==sha(BIND) for x in errors),'网关')
    evidence.update({str(x):sha(x) for x in errors})
    index=clean(p.read_text());check('href="'+link+'"' in p.read_text() and 'Complete submission files archive '+z.name+' 1346512' in index
        and 'Documents 77 Period of Report 2017-02-28' in index and K+'.txt '+str(t['size']) in index,'目录链接')
    with zipfile.ZipFile(z) as archive:
        names=set(archive.namelist());check(len(names)==len(archive.infolist())==80 and archive.testzip() is None,'压缩校验')
        hashes={a.filename:[a.CRC,a.file_size,digest(archive.read(a))] for a in archive.infolist()}
        info=json.loads(archive.read(K+'-index.json'));h=info['filing-info'];docs=info['filing-docs']['document']
        received=datetime.fromisoformat(t['acceptanceDateTime']).astimezone(ZoneInfo('America/New_York')).strftime('%Y%m%d%H%M%S')
        check((h['accession-number'],h['type'],h['filer']['company-data']['cik'],h['acceptance-datetime'],h['filing-date'],h['period'])==
            (K,t['form'],t['cik'],received,t['filingDate'].replace('-',''),t['reportDate'].replace('-','')),'原始目录')
        original=archive.read(K+'.txt');raw=original.replace(b'\r\n',b'\n')
        check(len(raw)==t['size'] and raw.replace(b'\n',b'\r\n')==original,'换行可逆')
        blocks=raw.split(b'<DOCUMENT>')[1:]
        display,=[d for d in docs if d['filename']=='FilingSummary.html']
        check(display['sequence']=='77' and "href='xsl/FilingSummary.xml'" in display['file-href'] and
            archive.read('FilingSummary.xml').replace(b'\r\n',b'\n') in blocks[docs.index(display)],'显示名、链接与原始成员')
        docs=[dict(d,filename='FilingSummary.xml') if d is display else d for d in docs]
        check(len(docs)==len(blocks)==int(h['public-document-count'])==77 and names=={a['filename'] for a in docs}|{K+'.txt',K+'-index.htm',K+'-index.json'},'成员')
        for n,(a,b) in enumerate(zip(docs,blocks,strict=True)):
            head=b.partition(b'<TEXT>')[0].decode()
            check(all('\n<'+key+'>'+val+'\n' in head for key,val in [('TYPE',a['type']),('FILENAME',a['filename']),('SEQUENCE',a['sequence'])]),'附件')
            if n<11:
                text=archive.read(a['filename']).replace(b'\r\n',b'\n')
                check(text in b'<DOCUMENT>'+b and ' '.join([a['filename'],a['type'],str(len(text))]) in index,'原件位置')
            else:check(a['description']=='IDEA: XBRL DOCUMENT' and 'IDEA: XBRL DOCUMENT' in head,'附加件')
    out=OUT/'标准换行'/f.name;out.parent.mkdir(exist_ok=True,parents=True)
    if not out.exists():
        with out.open('xb') as w:w.write(raw)
    check(sha(out)==digest(raw),'副本')
    meta=out.with_suffix('.txt.json')
    save_new(meta,dict(program=sha(SCRIPT),archive=str(z),sha256=sha(out),original=digest(original),bytes=len(raw),conversion='CRLF_TO_LF',direct_download=False))
    ref=dict(path=str(out),digest=sha(out),source=sha(meta),bytes=len(raw),same_length=True)
    items=[x for x in cfg['facts'].values() if x['acc']==K]
    d=inspect_one(K,t,ref,items);d['source']=sha(BIND)
    check(d['state']=='READ' and all(d['checks'].values()) and len(d['results'])==1 and d['results'][0]['status']=='MATCH','申报核对')
    return d,hashes,evidence
def run():
    guard(OUT,3<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=read(BIND);a=read(PRIOR);scope=read(SCOPE);rows=read(BRIDGE)['rows']
    check(sha(PRIOR)=='b0dcf9ffb0ff1f1b551d1ca08ed156dd100a5823b4869fc5ad3064007d23a8d2' and
        sha(BIND)==a['source'] and a['pending']==[K] and cfg['scope']==sha(SCOPE) and sha(BRIDGE)==read(AUDIT)['bridge'] and cfg['source']==sha(AUDIT),'来源')
    alt,members,evidence=recover(cfg);states={};docs={};flags={}
    for k,t in cfg['tasks'].items():
        if k==K:d=alt
        else:
            p=BASE_DIR/(k+'.json');check(sha(p)==a['files'][k],'回执');d=read(p)
        f=Path(d['receipt']['path'])
        check(sha(f)==d['receipt']['digest'] and sha(f.with_suffix('.txt.json'))==d['receipt']['source'] and
            d['source']==sha(BIND) and d['checks']['timestamp'],'原件关联')
        docs[k]=d['receipt']
        if d['flags']:flags[k]=d['flags']
        for r in d['results']:
            rid=r['rid'];check(rid not in states and cfg['facts'][rid]['acc']==k,'位置')
            states[rid]=r['status']
    check(states.keys()==cfg['facts'].keys() and set(states.values())=={'MATCH'},'完整性')
    links=[];spans=Counter();refs=set()
    for j,c,ar,mr in cfg['groups']:
        for side,choices in [('ar',ar),('mr',mr)]:
            for prior in choices:
                x,y=[cfg['facts'][f'{j}_{n}'] for n in (c,prior)]
                check(Decimal(x['raw_value'])-Decimal(y['raw_value'])==Decimal(rows[j][side]),'独立差额')
                for n in rows[j]['reads']:
                    obs=scope['uses'][n]['key'][2];refs.add(n);when=[]
                    for v in (x,y):
                        when.append(bill(dict(filed=v['filed'],stamp=cfg['tasks'][v['acc']]['acceptanceDateTime']),obs))
                    status='AFTER' if 'AFTER' in when else 'AT' if 'AT' in when else 'BEFORE'
                    spans[status]+=1;links.append([j,c,prior,side,n,status])
    check(len(refs)==131,'实际引用')
    obj=dict(program=sha(SCRIPT),policy=POLICY,version=RULE,snapshot=V,plan=sha(PLAN),prior=sha(PRIOR),binding=sha(BIND),source=sha(SCOPE),alternate=alt,
       members=members,evidence=evidence,receipts=docs,states=states,flags=flags,links=links,spans=dict(spans),uses=sorted(refs),eligible=False,applied=0)
    print(save_new(PROOF,obj),len(docs),len(states),len(flags),spans);check(read(PROOF)==obj,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
