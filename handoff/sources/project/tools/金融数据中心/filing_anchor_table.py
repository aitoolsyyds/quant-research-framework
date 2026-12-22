"""Independent check of raw HTML table cells for the archived denominator review."""
import re
from datetime import datetime
from decimal import Decimal
from collections import Counter
from pathlib import Path
from hashlib import sha256
from center import M,V,sha,check,guard,read,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_anchor_display import REPORT,FULL,PROOF as TRACE,POLICY as BASE
from merger_filings_review import clean
SCRIPT=Path(__file__)
OUT=WORK/'已引用资产原表单元复核'/sha(SCRIPT)[:16]
PROOF=OUT/'独立复核.json'
POLICY=dict(BASE,目标='独立从报表原始行和单元格验证资产合计、比较列与日期。',
 判断规则='固定HTML行号。依资产段末行及随后负债标题认定合计，按原始单元格次序读列。保留可见标题、表内列序和附注中的不同日期。',
 独立验收='以单元格数值对照正文读数和旧版输入。不允许比较列、误读单位和不明倍率取得相等结论。日期矛盾保留。')
A={468:252,485:414,459:57,517:442,520:56,560:70,552:47,635:183,650:1369,632:569,655:93,659:56,681:248,675:396,688:55,698:179,732:67,762:153,823:99,827:93,780:56,825:122,809:73,786:33,808:353,847:60,859:60,869:85,877:79,891:56,934:193,948:370,951:78}
def text(b):
    return ' '.join(clean(b).replace('\u200b',' ').replace('\ufeff',' ').split())

def verify(i,v,r,h):
    f=Path(v['file'])
    doc=h['docs'][h['primary'][0]]
    raw=f.read_bytes()
    check(sha256(raw).hexdigest()==v['raw'] and doc['name']==v['doc'] and r['acc']==v['acc'],'原件')
    b=raw.split(b'<DOCUMENT>')[doc['position']].split(b'<TEXT>',1)[1].split(b'</TEXT>',1)[0]
    check(sha256(b).hexdigest()==v['body'],'主文件')
    j=A[int(i)]
    m=list(re.finditer(rb'(?is)<tr\b[^>]*>(.*?)</tr\s*>',b))[j]
    prefix=text(b[max(0,m.start()-160000):m.start()])
    start=list(re.finditer(r'(?i)balance sheets?|statements? of financial position',prefix))[-1]
    before=prefix[start.start():]
    head=re.split(r'\bassets\b',before,1,flags=re.I)[0]
    check(len(before)<1200 and len(head)<260 and text(b[m.end():m.end()+7200]).lower().startswith('liabilities'),'资产段 '+i)
    cells=[text(y) for y in re.findall(rb'(?is)<t[dh]\b[^>]*>(.*?)</t[dh]\s*>',m[1])]
    row=[[n,c] for n,c in enumerate(cells) if c and c!='$']
    tick=r['ticker']
    if tick=='BTBD':
        check(before.endswith('Total assets'),'跨行合计')
    elif tick not in ('JACK','SYNA'):
        check(row.pop(0)[1].lower() in ('total assets','total assets (a)'),'总项')
    first,other=[Decimal(x[1].replace(',','')) for x in row[:2]]
    check(first!=other and first==Decimal(v['first']) and other==Decimal(v['second']),'比较列')
    dates=re.findall(r'[A-Z][a-z]+ \d+,|\d+/\d+/\d+|\b\d{4}\b',head)
    status='HEADER_DAY'
    if tick=='SYNA':
        title=re.search(r'(September|December) June 2020 2020',head)[1]
        day=re.search(r'Balance Sheets—([A-Z][a-z]+ \d+, \d{4})',text(b))[1]
        check(day.startswith(title+' ') and 'week periods ended '+day in text(b),'财年附注')
        status='FISCAL_NOTE'
    elif tick=='PEP':
        day=datetime.strptime(dates[0],'%m/%d/%Y').strftime('%B %d, %Y')
    else:
        day=dates[0]+' '+next(x for x in dates if x.isnumeric())
    dt=datetime.strptime(day,'%B %d, %Y').date().isoformat()
    unit=[factor for word,factor in [('thousands',1000),('millions',1000000)] if word in head.lower()]
    amount=Decimal(r['amount'])
    if tick=='BTBD':
        check(not unit and dt=='2024-12-31' and r['day']=='2024-12-29' and first==amount and
              'Fiscal 2024 was the 52 weeks ending on December 29, 2024' in text(b),'财年冲突')
        status='DATE_CONFLICT'
        scale=None
    else:
        scale,=unit
        check(dt==r['day'] and first*scale==amount and other*scale!=amount and
              first*(10**9//scale)!=amount,'日期或单位 '+i)
    check(scale==v['scale'] and v['matches'] is (True if scale else None) and r['observations']==v['observations'],'对照')
    return dict(row=j,start=m.start(),end=m.end(),columns=row,head=head,day=dt,scale=scale,
                status=status,acc=v['acc'],ticker=tick,uses=len(r['observations']))

def run():
    guard(OUT,4<<30)
    report=read(REPORT)
    check(sha(REPORT)=='23b475d837e7a6c0d26c5826c00e3fbe151577eef7f16bd72aea4ef82d1dd4cb' and
          sha(FULL)==report['headers'] and sha(TRACE)==report['source'],'报告')
    fields=read(TRACE)['fields']
    check(set(map(int,fields))==set(A) and fields.keys()==report['records'].keys(),'字段')
    refs=read(FULL)['items']
    rows={i:verify(i,v,fields[i],refs[v['acc']]['header']) for i,v in report['records'].items()}
    unique=Counter(r['status'] for r in rows.values())
    uses=Counter()
    for r in rows.values():uses[r['status']]+=r['uses']
    check(len(rows)==33 and sum(uses.values())==68,'范围')
    result=dict(version=RULE,plan=sha(PLAN),snapshot=V,policy=POLICY,program=sha(SCRIPT),source=sha(REPORT),
                records=rows,filings=dict(unique),uses=dict(uses),eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),unique,uses)
    check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
