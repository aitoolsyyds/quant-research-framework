"""Reconcile all periods with both parsers. Only rejoin the twenty pinned syntax breaks in memory."""
import argparse,copy,hashlib,re
from collections import Counter
from pathlib import Path
from xml.etree import ElementTree as ET
from center import M,V,guard,check,read,sha,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from filing_shift_facts import TRIAL,FULL,SCOPE,decode,extract,compare,SCRIPT as TREE
from filing_shift_check import FIRST,parse,labels,SCRIPT as EVENTS,POLICY as BASE
from filing_shift_resume import accepted,path
SCRIPT=Path(__file__)
OUT=WORK/'申报期间原始报表全组'/sha(SCRIPT)[:16]
OLD=OUT.parent/'45d4795ef717de08'/'原始语境.json'
BOUND=OUT/'复查范围.json'
REPORT=OUT/'原始语境.json'
PROOF=OUT/'独立核对.json'
POLICY=dict(BASE,范围='176份申报的994个字段引用，逐一复验全部优先组。两套算法从原件独立读取，另保留各自程序的绑定。',
 业务边界='五份文件中20处旧式1023字节换行打断XML实体或结束标签。保留原件和原始摘要，仅对固定断点做内存投影，不改标识、日期和数值。独立程序用原始错误位置交叉验证。',
 失败恢复='任意摘要、断点、标签结构或内容差异均停止。按主程序和独立程序分别重验，不发布。')
FIX={
 '0000950123-10-070183':['abd12dbee8c62072877963c2cc1639a3b936dadcdc217dca32d721f14c296676',[49880,61388]],
 '0001047469-11-001088':['bd44b184d6c65271a16d86703c5462cc45f4ce14f82d504e975701b7ca4a7ec7',[873977,1522825,1526428,6224726]],
 '0001144204-11-003411':['d821f435e5f48ca496b32c19c52cdc6d409fbfbad49e82117b9fea5d4f15c265',[84904,142664,212405,277714]],
 '0001193125-10-265708':['38aec7191386b2f606b1f6892349c4445d1ef9e20a119829bd58c4c0367e5b7d',[1354619,3878487,3891649,4201735,5407253,5423648]],
 '0001437749-09-001934':['7b697243ef4c2fc1656ea69ea8dc239c71ffeedd9898f728e4d32c84fdd3654f',[154806,641628,881744,1445487]]}
def digest(x):return hashlib.sha256(x).hexdigest()
def project(raw,h,k,independent):
    if k not in FIX:return raw,h
    seq,x=extract(raw,h)
    expected,positions=FIX[k]
    check(digest(x)==expected and raw.count(x)==1,'故障文件定位')
    y=x
    if independent:
        offsets=[]
        for _ in range(len(positions)+1):
            try:ET.fromstring(y);break
            except ET.ParseError as exc:
                n,col=exc.position
                lines=y.split(b'\n')
                stop=n if col else n-1
                check(len(lines[stop-1])==1023,'非包装换行')
                offset=len(b'\n'.join(lines[:stop]))
                offsets.append(offset+len(offsets))
                y=y[:offset]+y[offset+1:]
        check(offsets==positions,'解析异常不符')
    else:
        for i in reversed(positions):
            check(x[i]==10 and i-x.rfind(b'\n',0,i)==1024,'原始行长')
            token=x[i-150:i+151]
            check(re.search(rb'&(?:am\np|amp\n|\namp|a\nmp|l\nt|\nlt|\ngt|g\nt);|</[\w:-]+\n[\w:-]+>',token),'禁止重接金额或正文')
            y=y[:i]+y[i+1:]
    updated=raw.replace(x,y)
    other=copy.deepcopy(h)
    doc=other['docs'][seq]
    body=updated.split(b'<DOCUMENT>')[doc['position']].split(b'<TEXT>',1)[1].split(b'</TEXT>',1)[0]
    doc['body_sha256']=digest(body)
    return updated,other

def run(independent):
    guard(OUT,4<<30)
    check(sha(FULL)=='cb8872316040c458f1529e9839ce40c2d45e87e30c99e3ce1f6524edaf1b30b8'
       and sha(FIRST)=='53ac8f2993ca9ba69a32b8f3b2ffefac4a945939b7c70ad765a702205d0acb82'
       and read(FIRST)['source']==sha(TRIAL) and read(FULL)['scope']==sha(SCOPE)==read(TRIAL)['scope'],'来源')
    cfg=read(SCOPE);all_docs=read(FULL)['items']
    check(sha(PLAN)==cfg['plan'] and len(all_docs)==176 and cfg['tasks'].keys()==all_docs.keys(),'范围')
    OUT.mkdir(exist_ok=True,parents=True)
    bind=save_new(BOUND,dict(plan=sha(PLAN),snapshot=V,version=RULE,scope=sha(SCOPE),docs=sha(FULL),trial=sha(TRIAL),proof=sha(FIRST),
       program=sha(SCRIPT),parser=sha(TREE),checker=sha(EVENTS),policy=POLICY,projections=FIX,eligible=False))
    prior=read(FIRST if independent else TRIAL)
    if independent:
        base=read(REPORT)
        check(base['binding']==bind,'主程序')
    check(sha(OLD)=='5af73a5f6e4a5cb53865772b2d0214fafd9834cef2379786a875004bde43b7b2','初次原件读回')
    previous=read(OLD)
    whitespace=[]
    docs={};matrix=Counter();summary=Counter();rows={};states=Counter();dups=Counter();positions=set()
    for k,v in all_docs.items():
        t=cfg['tasks'][k]
        check(accepted(t)==v['file'],'原件 '+k)
        raw,h=project(path(t).read_bytes(),v['header'],k,independent)
        d=parse(raw) if independent else decode(raw,h)
        if not independent:
            for fact in d['facts']:
                original=fact['day']
                if original!=original.strip():
                    whitespace.append([k,fact['ordinal'],original])
                    fact['day']=original.strip()
                check(re.fullmatch(r'\d{4}-\d{2}-\d{2}',fact['day']),'实际日期格式')
        if independent:check(d==base['docs'][k],'事实元素 '+k)
        elif k in prior['docs']:check(d==prior['docs'][k],'原件变化')
        docs[k]=d
    for i,x in enumerate(cfg['fields']):
        n=str(i);d=docs[x['possible_id']]
        if independent:
            ref,ev=labels(d,x)
            check(base['results'][n]==ref,'结果 '+n)
            summary.update(u for u,w in ev.items() if w is True)
            dups[ev['duplicate']]+=1
            rows[n]=ev
        else:
            ref=compare(x,d)
            rows[n]=ref
        if n in prior['results']:check(rows[n]==prior['results'][n],'优先组 '+n)
        matrix[ref['scope'],ref['state']]+=1
        states[ref['state']]+=1
        positions.add((x['pack'],x['num_line']))
    check(len(rows)==994 and len(positions)==449 and len(docs)==176 and set(FIX)<=set(docs),'覆盖')
    result=dict(program=sha(SCRIPT),binding=bind,plan=sha(PLAN),snapshot=V,version=RULE,source=sha(REPORT if independent else FULL),
       locators=len(positions),counts=dict(states),cross=[[*k,v] for k,v in sorted(matrix.items())],results=rows,eligible=False,corrected=0)
    if independent:
        check(base['counts']==result['counts'] and base['cross']==result['cross'],'汇总')
        result.update(indicators=dict(summary),duplicates=dict(dups))
    else:
        check(Counter(x[0] for x in whitespace)=={'0001144204-12-027467':6,'0001213900-12-004472':4},'原件空格范围')
        changes={i:[previous['results'][i]['state'],r['state']] for i,r in rows.items() if r!=previous['results'][i]}
        check(all(cfg['fields'][int(i)]['possible_id'] in {s[0] for s in whitespace} for i in changes),'异常范围')
        result.update(docs=docs,previous=sha(OLD),whitespace=whitespace,changes=changes)
    dest=PROOF if independent else REPORT
    print(save_new(dest,result),states,dups,summary,flush=True)
    check(read(dest)==result,'读回')
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--verify',action='store_true')
    args=p.parse_args()
    with external_output_lock(M/'中心.lock'):run(args.verify)
