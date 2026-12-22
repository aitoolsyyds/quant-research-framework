"""Rebuild evidence from primary inline XBRL, SEC document sections and the two original vendor archives."""
import csv,hashlib,re,zipfile
from pathlib import Path
from datetime import datetime,timezone
from decimal import Decimal
from zoneinfo import ZoneInfo
from center import M,V,read,sha,check,external_output_lock,guard
from governance import RULE,PLAN,SNAP,WORK
from evidence import save_new
from merger_filings_review import REPORT as REVIEW,sources
from merger_lineage_check import REPORT as CLAIM,POLICY as BASE,SCRIPT as MAIN
from review_amounts import clean as clean_text
def clean(b):return clean_text(b.decode("utf8","replace"))
from symbol_sources import archives
SCRIPT=Path(__file__)
OUT=WORK/'合并财报独立复验'/sha(SCRIPT)[:16]
PROOF=OUT/'回读.json'
POLICY=dict(BASE,独立验收='重读两个原始ZIP的物理行、SEC申报头与附件、内联标签、原件的跨期对照列，拆开上下半年的收入及成本再推算滚动毛利。头部计数有差异的申报继续标记。')
def inline(b,t,x):
    ctx=x['context']
    facts=[(dict((k.decode().lower(),v.decode()) for k,v in re.findall(rb'(\w+)="([^"]*)"',attr)),val)
        for attr,val in re.findall(rb'(?is)<ix:nonfraction\b([^>]*)>(.*?)</ix:nonfraction>',b) if b'us-gaap:Assets"' in attr]
    (tag,val),=[p for p in facts if p[0]['contextref']==ctx]
    amt=Decimal(clean(val).replace(',',''))*Decimal(10)**int(tag.get('scale','0'))
    check(tag.get('sign','')=='' and tag['decimals']==x['decimals'] and amt==Decimal(x['value']),'内联资产')
    def instance(kind,identifier):
        pattern=rb'(?is)<xbrli:'+kind+rb'\b[^>]*\bid="'+re.escape(identifier.encode())+rb'"[^>]*>(.*?)</xbrli:'+kind+rb'>'
        z,=re.findall(pattern,b)
        return z
    unit=instance(b'unit',tag['unitref'])
    context=instance(b'context',ctx)
    check(re.fullmatch(rb'\s*<xbrli:measure>iso4217:USD</xbrli:measure>\s*',unit,re.I)
        and t['cik'].encode() in context and b'segment' not in context.lower() and b'scenario' not in context.lower()
        and ('<xbrli:instant>'+x['period']+'</xbrli:instant>').encode() in context and x['period']==t['reportDate'],'资产身份时点')
    return [x['period'],int(amt)]
def documents(d,r):
    tasks,refs=sources()
    assets={};texts={};docs=0;indices=0
    for k,t in tasks.items():
        ref=refs[k]
        f=Path(ref['path'])
        meta=f.with_suffix('.txt.json')
        url=read(meta)['url']
        check(sha(f)==ref['digest']==read(meta)['sha256'] and sha(meta)==ref['source'] and
            url.startswith('https://www.sec.gov/Archives/edgar/data/'+str(int(t['cik']))+'/'+k.replace('-','')+'/'),'SEC归档')
        h=r['headers'][k]
        data=f.read_bytes()
        header=data[:data.index(b'</SEC-HEADER>')].decode('ascii','replace')
        stamp=datetime.strptime(h['received_new_york'],'%Y%m%d%H%M%S').replace(tzinfo=ZoneInfo('America/New_York'))
        check(stamp.astimezone(timezone.utc)==datetime.fromisoformat(t['acceptanceDateTime']) and
            '<ACCEPTANCE-DATETIME>'+h['received_new_york'] in header and len(data)==t['size'] and
            t['cik'] in header and k in header and t['filingDate'].replace('-','') in header,'时间或身份')
        n=int(re.search(r'PUBLIC DOCUMENT COUNT:\s*(\d+)',header)[1])
        parts=re.findall(rb'(?ms)^<DOCUMENT>\s*(.*?)^</DOCUMENT>',data)
        check(len(parts)==len(h['docs'])==data.count(b'</DOCUMENT>') and (n!=len(parts))==(k in r['counts']),'原件')
        if k in r['counts']:
            ix=r['counts'][k]
            p=Path(ix['path'])
            check(sha(p)==ix['digest']==read(p.with_suffix('.htm.json'))['sha256'] and
                ix['reported']==n and ix['actual']==len(parts) and set(ix['listed'])|set(ix['other'])==set(h['docs']),'目录')
            body=clean(p.read_bytes())
            for s,name in ix['listed'].items():
                check(name in body and h['docs'][s]['name']==name,'公开目录')
                indices+=1
        seqs=set()
        for b in parts:
            seq=re.search(rb'(?m)^<SEQUENCE>(\d+)',b)[1].decode()
            item=h['docs'][seq]
            check(seq not in seqs and b'<FILENAME>'+item['name'].encode() in b and b'<TYPE>'+item['kind'].encode() in b,'文件')
            seqs.add(seq)
            raw=b[b.index(b'<TEXT>')+6:].split(b'</TEXT>',1)[0]
            check(hashlib.sha256(raw).hexdigest()==item['body_sha256'],'附件')
            docs+=1
            if seq=='1':
                check(item['kind']==t['form'] and item['name']==Path(t['primaryDocument']).name,'主件')
                if r['assets'].get(k):assets[k]=inline(raw,t,r['assets'][k][0])
                if k in d['prospectus'].values():texts[k]=clean(raw)
            if k in r['claims'] and seq==r['claims'][k]['sequence']:
                q=r['claims'][k]
                text=clean(raw)
                check(q['phrase'].lower() in text.lower() and (not q['date'] or q['date'] in text) and item['body_sha256']==q['body'],'原件表述')
    check(len(assets)==21 and docs==1402 and indices==177,'申报分母')
    for y in d['mixed']:
        f=next(x for x in d['lines'] if x['key']==y['key'])
        check(assets[y['old_asset']]==(['2025-06-30',168908363] if y['key'][0]=='EVRL' else ['2025-05-31',73502321]) and
            int(f['values']['assets'])==assets[y['old_asset']][1] and int(f['values']['gp'])==(535000 if y['key'][0]=='EVRL' else 6028),'前身和经营方')
    return dict(assets=assets,numbered=indices,documents=docs,headers=len(tasks),count_pending=sorted(r['counts'])),texts
def operating(d,texts):
    a=texts['0001213900-26-106542']
    b=texts['0001829126-26-010292']
    label='(in thousands, except share and per share data) '
    h=label+'(unaudited) Six Months Ended June 30, 2026 2025 Net Revenues $ 6,320 $ 8,546 Cost of Revenues $ (5,949 ) $ (8,011 ) Gross Profit $ 371 $ 535'
    y=label+'Year ended December 31, 2025 Period from January 4, 2024 to December 31, 2024 Net Revenues $ 16,679 $ 13,531 Cost of Revenues $ (15,578 ) $ (11,784 ) Gross Profit $ 1,101 $ 1,747'
    check(h in a and y in a and 'TOTAL ASSETS $ 11,979 $ 8,517' in a and
      'Three Months Ended June 30, 2026 2025 Revenue Revenue $ - $ 6,028 Costs of goods sold - - Gross Profit - 6,028' in b and
      'Total assets $ 93,861 $ 144,178' in b,'经营报表')
    h2_sales=16679-8546
    h2_cost=15578-8011
    second=h2_sales-h2_cost
    first=6320-5949
    derived=dict(gp=(second+first)*1000,revenue=(h2_sales+6320)*1000,cor=(h2_cost+5949)*1000)
    check({tuple(x['key']) for x in d['roll']}=={('EVRL','ART','2026-11-23','2026-06-30'),('EVRL','MRT','2026-06-30','2026-06-30')} and
        d['roll_control']==[['EVRL','ART','2026-08-13','2026-06-30']],'分开版本')
    for x in d['roll']:
        check(derived==x['historical_operating_ttm'] and {k:int(v)-derived[k] for k,v in x['present'].items()}==
            dict(gp=535000,revenue=8546000,cor=8011000),'跨期差额')
    return dict(gp_2025_h2=second*1000,gp_2026_h1=first*1000,derived=derived)
def original(d):
    spec=read(SNAP)['fundamentals']
    counts={}
    for ver,codes,num in [('base',{'MACI','BKHA'},105),('snapshot',{'EVRL','VESI'},101)]:
        z=archives('fundamentals')[ver]
        file=Path(z['path'])
        check(sha(file)==z['digest'],'原包版本')
        expected={x['line']:x for x in d['lines'] if x['key'][0] in codes}
        check(len(expected)==num,'版本行数')
        symbols={q.encode() for q in codes}
        with zipfile.ZipFile(file) as archive,archive.open('fundamentals.csv') as stream:
            fields=next(csv.reader([stream.readline().decode('utf-8-sig')]))
            check(fields==spec['fields'] and fields[0]=='ticker','字段')
            for n,line in enumerate(stream,2):
                if line.partition(b',')[0].strip(b'"') not in symbols:continue
                x=expected.pop(n)
                values=next(csv.reader([line.decode()]))
                row=dict(zip(fields,values))
                check(len(values)==len(fields) and [row[k] for k in spec['pk']]==x['key']
                    and hashlib.sha256('\x1f'.join(values).encode()).hexdigest()==x['hash'] and
                    all(row[k]==v for k,v in x['values'].items()),'供应商原行')
        check(not expected,'缺行')
        counts[ver]=dict(hash=z['digest'],matched=num,total=n-1)
    return counts
def run():
    guard(OUT,3<<30)
    d=read(CLAIM)
    check(sha(CLAIM)=='77fe2c06e70b3ab05729e9c1563d1c92a93ef37847b38d510f7b6e819da2ddb8' and d['program']==sha(MAIN)
       and d['plan']==sha(PLAN) and all(sha(Path(k))==v for k,v in d['sources'].items()),'绑定')
    docs,texts=documents(d,read(REVIEW))
    calc=operating(d,texts)
    print('SEC',docs['documents'],calc,flush=True)
    data=original(d)
    OUT.mkdir(exist_ok=True,parents=True)
    proof=dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,source=sha(CLAIM),
       review=sha(REVIEW),physical=data,filings=docs,operating=calc,eligible=False,corrected=0)
    print(save_new(PROOF,proof),data)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
