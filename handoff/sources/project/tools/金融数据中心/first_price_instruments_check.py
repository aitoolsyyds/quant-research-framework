"""Independent physical read of disclosure headers, SEC listings, instruments and dated statements."""
import hashlib,re,subprocess
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
from pathlib import Path
from html.parser import HTMLParser
from collections import Counter
from center import M,V,read,sha,guard,check,external_output_lock
from governance import RULE,PLAN,WORK
from evidence import save_new
from first_price_instruments import REPORT,FILES,SCRIPT as MAIN,POLICY as BASE,QUOTES
from first_price_filings import REPORT as SOURCE
from first_price_disclosure_check import clean,canon
SCRIPT=Path(__file__)
OUT=WORK/'首价原件独立核验'/sha(SCRIPT)[:16]
PROOF=OUT/'独立回读.json'
POLICY=dict(BASE,独立验收='按原始字节重新切分每份申报。独立解析表内行，对照附件摘要、证书文字、日期与 SEC 目录。保留原头部和实件计数差异。')
class Grid(HTMLParser):
    def __init__(self):
        super().__init__()
        self.groups=[]
        self.row=None
        self.cell=None
    def handle_starttag(self,tag,attrs):
        if tag=='table':self.groups.append([])
        if tag=='tr':self.row=[]
        if tag in ('td','th'):self.cell=[]
    def handle_data(self,txt):
        if self.cell is not None:self.cell.append(txt)
    def handle_endtag(self,tag):
        if tag in ('td','th') and self.cell is not None and self.row is not None:
            val=canon(' '.join(self.cell))
            if val:self.row.append(val)
            self.cell=None
        if tag=='tr' and self.row is not None:
            if len(self.row)==3 and 'nasdaq' in self.row[2]:self.groups[-1].append(self.row)
            self.row=None

def details(f,url,n,docs):
    index=f.with_name(f.stem+'-index.htm')
    meta=read(index.with_suffix('.htm.json'))
    check(meta['sha256']==sha(index) and meta['url']==url.rsplit('/',1)[0]+'/'+index.name,'SEC源')
    raw=index.read_bytes()
    body=clean(raw)
    check('Documents '+str(n)+' ' in body and f.name+' '+str(f.stat().st_size) in body and f.stem in body,'整件')
    listed={}
    for tr in re.findall(rb'<tr\b[^>]*>(.*?)</tr>',raw,re.I|re.S):
        cells=[clean(b) for b in re.findall(rb'<td\b[^>]*>(.*?)</td>',tr,re.I|re.S)]
        if not cells or not cells[0].isdigit():continue
        check(len(cells)==5,'索引结构')
        seq=cells[0]
        check(seq not in listed and docs[seq]['name']==cells[2].split()[0] and docs[seq]['kind']==cells[3],'目录')
        listed[seq]=docs[seq]['name']
    # Exact set equality including presentation artifacts, independent of filing length.
    support={'R1.htm','FilingSummary.xml','MetaLinks.json','Show.js','report.css',f.stem+'-xbrl.zip','Financial_Report.xlsx'}
    check(set(listed)=={s for s,d in docs.items() if d['name'] not in support} and {'1','2'}<=listed.keys(),'逐件覆盖')
    return dict(reported=n,found=len(docs),listed=listed,source=meta['url'],index=str(index),digest=sha(index),
        total_bytes=f.stat().st_size,status='UNRESOLVED_COUNT')

def run():
    guard(OUT,3<<30)
    doc=read(REPORT)
    check(sha(REPORT)=='52a8e992ab782f703763e2384ae703d38ecfbc4fc98dff719e6d0deb9aeed5d1'
        and doc['plan']==sha(PLAN) and sha(MAIN)==doc['program'] and all(sha(Path(k))==v for k,v in doc['sources'].items()),'绑定')
    orig=read(SOURCE)
    check(sha(SOURCE)==read(FILES/'原件范围.json')['source'],'原索引')
    refs={k:r for f in ('CERT','EVENT') for k,r in read(FILES/(f+'.json'))['docs'].items()}
    candid={x['id']:x for x in read(QUOTES)['rows'] if x['group'] in ('solo','prior')}
    selected={c['id']:c for c in doc['cases']}
    targets={v['id']:[k for k in v['files'] if orig['tasks'][k]['form'] in ['CERT','6-K','8-K','6-K/A','8-K/A']] for v in orig['records'] if v['id'] in candid}
    check(set(candid)==set(selected)==set(targets) and set(refs)=={k for items in targets.values() for k in items},'范围')
    grids={};texts={};issues={};totals=Counter()
    for k,ref in refs.items():
        t=orig['tasks'][k]
        f=Path(ref['path'])
        meta=f.with_suffix('.json' if t['form']=='CERT' else '.txt.json')
        r=read(meta)
        check(sha(f)==ref['digest']==r['sha256'] and sha(meta)==ref['source'] and
            r['url'].startswith('https://www.sec.gov/Archives/edgar/data/'+str(int(t['cik']))+'/'+t['accessionNumber'].replace('-','')+'/'),'原件')
        if t['form']=='CERT':
            body=canon(subprocess.check_output(['/opt/homebrew/bin/pdftotext','-raw',str(f),'-'],text=True))
            check(all(canon(b) in body for b in [*doc['certificates'][k].values(),'approved by the Exchange','Nasdaq Stock Market']),'证书')
            totals['certificates']+=1
            continue
        h=doc['headers'][k]
        data=f.read_bytes()
        header=data[:data.index(b'</SEC-HEADER>')].decode('ascii','replace')
        stamp=datetime.strptime(h['received_new_york'],'%Y%m%d%H%M%S').replace(tzinfo=ZoneInfo('America/New_York'))
        check(stamp.astimezone(timezone.utc)==datetime.fromisoformat(t['acceptanceDateTime']) and
            '<ACCEPTANCE-DATETIME>'+h['received_new_york'] in header and len(data)==t['size'] and
            t['cik'] in header and t['accessionNumber'] in header and t['filingDate'].replace('-','') in header,'时间或身份')
        n=int(re.search(r'PUBLIC DOCUMENT COUNT:\s*(\d+)',header)[1])
        parts=re.findall(rb'(?ms)^<DOCUMENT>\s*(.*?)^</DOCUMENT>',data)
        check(len(parts)==len(h['docs'])==data.count(b'</DOCUMENT>'),'原始件')
        seqs=set()
        for b in parts:
            seq=re.search(rb'(?m)^<SEQUENCE>(\d+)',b)[1].decode()
            item=h['docs'][seq]
            check(seq not in seqs and b'<FILENAME>'+item['name'].encode() in b and b'<TYPE>'+item['kind'].encode() in b,'文件')
            seqs.add(seq)
            raw=b[b.index(b'<TEXT>')+6:].split(b'</TEXT>',1)[0]
            check(hashlib.sha256(raw).hexdigest()==item['body_sha256'],'附件')
            if seq=='1':
                check(item['kind']==t['form'] and item['name']==Path(t['primaryDocument']).name,'主件')
                parser=Grid()
                parser.feed(raw.decode('utf8','replace'))
                parser.close()
                grids[k]=parser.groups
            if any(y['event'] and y['event']['key']==k and y['event']['seq']==seq for y in selected.values()):
                texts[k,seq]=clean(raw)
        if n!=len(parts):
            data=details(f,r['url'],n,h['docs'])
            data['not_numbered_on_index']={s:v['name'] for s,v in h['docs'].items() if s not in data['listed']}
            issues[k]=data
            totals['listed']+=len(data['listed'])
        totals['reports']+=1
        totals['attachments']+=len(parts)
    distinct=[];anchors=[];exceptions=[]
    for i,c in selected.items():
        check(set(targets[i])==set(c['reports']+c['certificates']) and set(c['problems'])==set(issues).intersection(targets[i]),'分母')
        s=canon(c['symbol'])
        want=[(k,g) for k in c['reports'] for g in grids[k] if any(line[1]==s for line in g)]
        got=[(v['key'],[[canon(line[key]) for key in ('title','symbol','market')] for line in v['table']['lines']]) for v in c['tables']]
        check(sorted(want)==sorted(got),'表格 '+c['symbol'])
        pairs=[k for k,g in want if k not in issues and any(line[1]==s and 'units' in line[0] for line in g)
            and any(line[1]!=s and ('ordinary' in line[0] or 'common' in line[0]) and 'warrant' not in line[0] for line in g)]
        check(bool(pairs)==(c['finding']=='SEPARATE_LINES'),'类别 '+c['symbol'])
        if pairs:distinct.append(i)
        if c['problems']:exceptions.append(i)
        e=c['event']
        if e:
            body=canon(texts[e['key'],e['seq']])
            pos=body.index(canon(e['anchor']))
            window=body[max(0,pos-310):pos+260]
            check(e['key'] in c['reports'] and e['key'] not in issues and canon(e['calendar']) in window and s in window
                and 'nasdaq' in window and (e['forecast']==('willbegin' in canon(e['anchor']))),'日期及场所')
            check(e['date']==datetime.strptime(e['calendar'],'%B %d, %Y').date().isoformat(),'日期')
            v=candid[i]
            check(e['date']<v['day'] if e['relation']=='earlier' else v[e['relation']]==e['date'],'日期位置')
            anchors.append(i)
    check(len(issues)==17 and len(exceptions)==8 and len(selected)==74 and len(anchors)==6 and len(distinct)==25,'对照范围')
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,dict(plan=sha(PLAN),program=sha(SCRIPT),version=RULE,snapshot=V,policy=POLICY,source=sha(REPORT),
        totals=dict(totals),issues=issues,affected=exceptions,anchors=anchors,separate=distinct,corrected=0,eligible=False)),totals)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
