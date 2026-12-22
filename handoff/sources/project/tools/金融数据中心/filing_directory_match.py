"""Reconcile SEC index tables with complete submissions and the embedded rendering manifest."""
from collections import Counter
import hashlib,re
from pathlib import Path
from center import M,V,check,read,guard,sha,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from filing_shift_indexes import BOUND,INDEX,FULL,POLICY as BASE
from merger_filings_review import REPORT as MERGER,clean
from filing_dual_review import REPORT as DUAL
SCRIPT=Path(__file__)
OUT=WORK/'原件目录实际构成'/sha(SCRIPT)[:16]
REPORT=OUT/'逐件对照.json'
POLICY=dict(BASE,目标='逐项核对主件和官方页面展示的文件类型、顺序、文件名及完整申报总字节。分开公开目录、内部报表展示件与无法解释的申报头差额。',
 范围='原期间审查全部176件和先前币种与合并审查中目录数量不符的33件，按唯一申报去重。保留与未报警对照组的差别。',
 判断规则='申报头和官方页面的文档数均与完整申报和公开目录单独比较。只有逐项匹配、目录序号齐全、剩余文件均有对应展示名或配套文件类型依据时才将差数归结为附加展示件。计数少于头部、多个解释或未知文件留待查。时钟只按原始字符串比较，不擅自修正时区。',
 独立验收='按完整文本的SGML序号、名称和标签复查，再以HTML表格解析重复目录比对。只有结构和同源完整性信息，不确认真实金额、可用时点和主体。')
def inputs():
    c=read(INDEX)
    check(c['scope']==sha(BOUND) and len(c['files'])==176 and sha(FULL)==read(BOUND)['source']
       and sha(DUAL)=='27d59e6b506c5a42e2f74b14659be21e987be282a6a698fa71a1a8e886e8ab6c'
       and sha(MERGER)=='56471738f1127de9aa661b88b4aaa252df2bb5c370128259dfc8886695c615ec','来源')
    rows={}
    for k,v in read(FULL)['items'].items():
        r=c['files'][k];p=Path(r['path'])
        check(sha(p)==r['hash'] and sha(p.with_suffix('.htm.json'))==r['receipt'],'页面')
        rows[k]=(p,v['header'])
    for other in (MERGER,DUAL):
        s=read(other)
        for k,row in s['counts'].items():
            p=Path(row['path'])
            check(sha(p)==row['digest'] and (k not in rows or rows[k]==(p,s['headers'][k])),'交集')
            rows[k]=(p,s['headers'][k])
    check(len(rows)==208,'去重')
    return rows
def compare(k,p,h):
    f=p.with_name(k+'.txt')
    check(sha(f)==read(f.with_suffix('.txt.json'))['sha256'] and
       read(p.with_suffix('.htm.json'))['url']==read(f.with_suffix('.txt.json'))['url'].rsplit('/',1)[0]+'/'+p.name,'路径')
    page=p.read_bytes();body=clean(page)
    raw=f.read_bytes()
    declared=int(re.search(rb'PUBLIC DOCUMENT COUNT:\s*(\d+)',raw)[1])
    stamp=re.search(r'Accepted\s+(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)',body)[1]
    check(int(re.search(r'Documents (\d+)',body)[1])==declared and f.name+' '+str(len(raw)) in body
        and k in body and k==h['submission'],'目录头 '+k)
    parts=raw.split(b'<DOCUMENT>')
    docs=h['docs']
    check(len(parts)==len(docs)+1,'申报内容')
    listed={};issues=[];renders=set();inputs=set()
    for tr in re.findall(rb'(?is)<tr\b.*?</tr>',page):
        cells=[clean(b) for b in re.findall(rb'(?is)<td\b.*?</td>',tr)]
        if not cells or not cells[0].isdigit():continue
        seq=cells[0]
        check(len(cells)==5 and seq not in listed,'序号 '+k)
        listed[seq]=[cells[2].split()[0],cells[3]]
        if seq not in docs or [docs[seq]['name'],docs[seq]['kind']]!=listed[seq]:issues.append(seq)
    names={d['name'] for d in docs.values()}
    for seq,x in docs.items():
        block=parts[x['position']].partition(b'<TEXT>')[2].partition(b'</TEXT>')[0]
        check(hashlib.sha256(block).hexdigest()==x['body_sha256'],'文档内容 '+k)
        if x['name']=='FilingSummary.xml':
            renders={v.decode() for v in re.findall(rb'<(?:Html|Xml)FileName>(R\d+\.(?:htm|xml))</',block)}
            inputs={v.decode().strip() for v in re.findall(rb'<File(?:\s[^>]*)?>([^<>]+)</File>',block)}
    extra={}
    for seq,x in docs.items():
        if seq in listed:continue
        name,kind=x['name'],x['kind']
        if kind=='XML' and name in renders:why='REFERENCED_RENDER'
        elif (kind=='XML' and name in {'Show.js','FilingSummary.xml','defnref.xml','report.css'} or
              kind=='EXCEL' and name in {'Financial_Report.xls','Financial_Report.xlsx'} or
              kind=='JSON' and name=='MetaLinks.json' or kind=='ZIP' and name==k+'-xbrl.zip'):why='SUPPORT'
        else:why='UNCONFIRMED'
        extra[seq]=[name,kind,why]
    diff=sorted(inputs-names);missing=sorted(renders-names)
    flags=Counter(x[2] for x in extra.values())
    if issues or not set(h['primary'])<=set(listed) or not h['primary']:state='LISTING_CONFLICT'
    elif flags['UNCONFIRMED'] or diff or missing:state='MANIFEST_REVIEW'
    elif declared==len(docs):state='HEADER_EQUALS_CONTAINER'
    elif declared==len(listed) and set(map(int,listed))==set(range(1,declared+1)):state='HEADER_EQUALS_DIRECTORY'
    else:state='COUNT_REVIEW'
    return dict(page=sha(p),raw=sha(f),meta=sha(p.with_suffix('.htm.json')),source=sha(f.with_suffix('.txt.json')),
       state=state,declared=declared,container=len(docs),listed=listed,extra=extra,extra_roles=dict(flags),issues=issues,
       missing_renders=missing,unmatched_inputs=diff,stamp=stamp,header_agrees=re.sub(r'\D','',stamp)==h['received_new_york'],
       json_clock_agrees=h['checks']['timestamp'])
def run():
    guard(OUT,4<<30)
    reviews={k:compare(k,p,h) for k,(p,h) in inputs().items()}
    states=Counter(v['state'] for v in reviews.values())
    matrix=Counter(('MISMATCH' if v['declared']!=v['container'] else 'SAME',v['state']) for v in reviews.values())
    result=dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,binding=sha(INDEX),source=sha(FULL),
       old=[sha(MERGER),sha(DUAL)],items=reviews,counts=dict(states),cross=[[*k,n] for k,n in sorted(matrix.items())],
       eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,result),states,result['cross'],flush=True)
    check(read(REPORT)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
