"""Read certificate text in raw order and verify SEC SGML sections without the primary parser."""
import hashlib, re, subprocess
from collections import Counter
from datetime import date,datetime,timezone
from html.parser import HTMLParser
from pathlib import Path
from zoneinfo import ZoneInfo
from center import M,V,guard,sha,check,read,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from fiscal_headers import location
from first_price_disclosure import REPORT,INDEX, POLICY as BASE
from first_price_clocks import OUT as CLOCK

SCRIPT=Path(__file__)
OUT=WORK/'首价披露独立复核'/sha(SCRIPT)[:16]
PROOF=OUT/'申报复核.json'
POLICY=dict(BASE,目标='独立验证证券类别、真实成交措辞、前瞻反例、四项接收时刻差异和申报附件数量。只判明原件可证明的事项。')

class Reader(HTMLParser):
    def __init__(self):
        super().__init__()
        self.words=[]
    def handle_data(self,text):
        self.words.append(text)

def clean(data):
    p=Reader()
    p.feed(data.decode('utf8','replace'))
    p.close()
    return ' '.join(' '.join(p.words).split())

def canon(s):
    return ''.join(c.lower() for c in s if c.isalnum())

def details(f,expected,n,files):
    index=f.with_name(f.stem+'-index.htm')
    evidence=read(index.with_suffix('.htm.json'))
    check(sha(index)==evidence['sha256'] and evidence['url']==expected.rsplit('/',1)[0]+'/'+index.name,'目录')
    raw=index.read_bytes()
    text=clean(raw)
    check('Documents '+str(n)+' ' in text and f.name+' '+str(f.stat().st_size) in text,'公告字节或目录')
    listed={}
    for tr in re.findall(rb'<tr\b[^>]*>(.*?)</tr>',raw,re.I|re.S):
        cells=[clean(b) for b in re.findall(rb'<td\b[^>]*>(.*?)</td>',tr,re.I|re.S)]
        if len(cells)==5 and cells[0].isdigit():
            num=cells[0]
            name=cells[2].split()[0]
            check(num not in listed and name==files[num]['name'] and cells[3]==files[num]['kind'],'目录原件')
            listed[num]=name
    check('1' in listed and '2' in listed and len(listed)>=6,'目录覆盖')
    return dict(reported=n,found=len(files),listed=listed,source=evidence['url'],index=str(index),digest=sha(index),
                total_bytes=f.stat().st_size,status='UNRESOLVED_COUNT')

def verify():
    guard(OUT,3<<30)
    check(sha(REPORT)=='939a825e0b07a27b0eabfb547c07ae4cda9f34347034386cbd50d478f79310c2','判定')
    input_doc=read(REPORT)
    tasks=read(INDEX)['tasks']
    check(input_doc['plan']==sha(PLAN) and input_doc['scope']==sha(INDEX),'任务')
    texts={}
    discrepancies={}
    totals=Counter()
    utc=ZoneInfo('America/New_York')
    for k,ref in input_doc['raw'].items():
        t=tasks[k]
        f=Path(ref['path'])
        check(sha(f)==ref['digest'] and ref['url'].startswith('https://www.sec.gov/Archives/edgar/data/'+str(int(t['cik']))+'/'+t['accessionNumber'].replace('-','')+'/'),'源件')
        if t['form']=='CERT':
            text=subprocess.check_output(['/opt/homebrew/bin/pdftotext','-raw',str(f),'-'],text=True)
            item=input_doc['certificates'][k]
            check(all(canon(w) in canon(text) for w in [item['name'],item['security'],'approved by the Exchange','Nasdaq Stock Market']),'认证函 '+k)
            totals['certificates']+=1
            continue
        data=f.read_bytes()
        head=data[:data.index(b'</SEC-HEADER>')].decode('ascii','replace')
        original=input_doc['headers'][k]
        clock=datetime.strptime(original['received_new_york'],'%Y%m%d%H%M%S').replace(tzinfo=utc)
        check(clock.astimezone(timezone.utc)==datetime.fromisoformat(t['acceptanceDateTime']) and
              '<ACCEPTANCE-DATETIME>'+original['received_new_york'] in head and t['accessionNumber'] in head and
              t['cik'] in head and len(data)==t['size'],'申报时刻或长度')
        count=int(re.search(r'PUBLIC DOCUMENT COUNT:\s*(\d+)',head)[1])
        parts=re.findall(rb'(?ms)^<DOCUMENT>\s*(.*?)^</DOCUMENT>',data)
        check(len(parts)==len(original['docs'])==data.count(b'</DOCUMENT>'),'附件计数')
        for part in parts:
            seq=re.search(rb'(?m)^<SEQUENCE>(\d+)',part)[1].decode()
            info=original['docs'][seq]
            check(b'<FILENAME>'+info['name'].encode() in part and b'<TYPE>'+info['kind'].encode() in part,'附件名')
            body=part[part.index(b'<TEXT>')+6:]
            if b'</TEXT>' in body:body=body[:body.index(b'</TEXT>')]
            check(hashlib.sha256(body).hexdigest()==info['body_sha256'],'附件摘要 '+k+' '+seq)
            if any(c['evidence'] and c['evidence']['key']==k and c['evidence']['seq']==seq for c in input_doc['cases']):
                texts[k,seq]=clean(body)
        if count!=len(parts):
            discrepancies[k]=details(f,ref['url'],count,original['docs'])
        totals['reports']+=1
        totals['attachments']+=len(parts)
    proof={}
    for c in input_doc['cases']:
        symbol=c['symbol']
        e=c['evidence']
        if not e:continue
        t=texts[e['key'],e['seq']]
        day=date.fromisoformat(e['date']).strftime('%B %d, %Y').replace(' 0',' ')
        check(canon(e['anchor']) in canon(t) and canon(day) in canon(t) and 'nasdaq' in t.lower(),'正文 '+symbol)
        if c['state']=='G':
            check(e['date']==c['date'] and symbol in t and c['same_name'] and not c['problems']
                and re.search(r'(?i)\b(began|commenced) trading\b',t)
                and e['disclosed'][:8]>=c['date'].replace('-',''),'已交易 '+symbol)
        if c['event']=='FORECAST':
            check('expect' in e['anchor'].lower() and c['state']=='D','预期')
        if c['event']=='UNITS':
            check('units' in t.lower() and symbol in t and symbol[:-1]+'W' in t,'拆分')
        proof[symbol]=dict(kind=c['event'],date=e['date'],key=e['key'],seq=e['seq'],accepted=e['disclosed'])
    check(set(discrepancies)=={k for c in input_doc['cases'] for k in c['problems']} and len(discrepancies)==3,'异常分母')
    time_file=CLOCK/'接收时差.json'
    check(sha(time_file)=='76500ea632d3e252276a98179d635040c7d5ac5f9da6ad8485c8884930035325','时差来源')
    clocks={}
    for k,e in read(time_file)['entries'].items():
        point=e['job']
        raw,ptr,url=location(point)
        check(sha(raw)==e['verification']['file'] and sha(ptr)==e['verification']['metadata'],'时差摘要')
        head=raw.read_bytes()
        wall,=re.findall(rb'<ACCEPTANCE-DATETIME>(\d{14})',head)
        stamp=datetime.strptime(wall.decode(),'%Y%m%d%H%M%S').replace(tzinfo=utc).astimezone(timezone.utc)
        check(stamp==datetime.fromisoformat(point['old']) and stamp!=datetime.fromisoformat(point['new']) and
            e['verification']['status']=='OLD_NY' and point['acc'].encode() in head,'时差差异')
        clocks[k]=dict(raw=wall.decode(),if_ny=stamp.isoformat(),vendor_time=None)
    check(len(clocks)==4 and len(proof)==21 and totals['reports']==60 and totals['certificates']==32,'总计')
    OUT.mkdir(exist_ok=True,parents=True)
    info=dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,
        source=sha(REPORT),clock_source=sha(time_file),clocks=clocks,details=discrepancies,totals=dict(totals),
        proof=proof,eligible=False,corrected=0)
    print(PROOF,save_new(PROOF,info),totals,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'首价原件独立核对.lock'):
        verify()
