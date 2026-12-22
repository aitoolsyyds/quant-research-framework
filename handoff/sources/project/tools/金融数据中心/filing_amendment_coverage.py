"""Snapshot only committed SEC files. Recompute the entire denominator, including incomplete families."""
import io,re,hashlib
from decimal import Decimal
from xml.etree import ElementTree as ET
from pathlib import Path
from collections import Counter,defaultdict
from center import M,V,guard,read,check,sha,external_output_lock
from governance import PLAN,WORK,RULE
from filing_amendment_family import SCOPE,FS,ATT,path,accepted,structure
from filing_amendment_timeline import OUT as PRIOR,POLICY as BASE
from symbol_documents import parse
from filing_shift_facts import extract
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'修订全版本分批核对'/sha(SCRIPT)[:16]
FIRST=PRIOR/'时序-94.json'
POLICY=dict(BASE,目标='从独立原件检查全体事实按版本覆盖情况。保留缺失前件，避免单件故障阻塞其他组。',判断规则='每次冻结已经原子提交的原件集合，重验原件摘要、索引长度及出处。直接用 XML 标签构造分组并对照首批顺序解析。未取得、无唯一实例、单值不符分别计数。',范围='全部 660 份申报和 758 个候选。每个锚点均向前回查同期间前件，不按文件存在缩小范围。',完成条件='仅报告覆盖和具体证据。完整性未达到和语义未确认时不发布。')
def facts(t,ref,requests):
    h,_=parse(t,ref);k=t['accessionNumber']
    check(all(v for key,v in h['checks'].items() if key not in ('timestamp','documents')),'申报身份 '+k)
    xml=[s for s,r in h['docs'].items() if r['kind']=='EX-101.INS' or r['name'].lower().endswith('_htm.xml')]
    base=dict(checks=h['checks'],instances=xml)
    if len(xml)!=1:return dict(base,state='NO_UNIQUE_INSTANCE',values={})
    seq,raw=extract(Path(ref['path']).read_bytes(),h);index=defaultdict(list)
    try:
        events=ET.iterparse(io.BytesIO(raw),events=('start-ns','end'))
        prefixes={ns[0] for ev,ns in events if ev=='start-ns' and ns[1]=='http://www.xbrl.org/2003/iso4217'}
    except ET.ParseError:return dict(base,state='PARSE_REVIEW',values={})
    tree=events.root;units={};periods={}
    for u in tree.findall('{*}unit'):
        if len(u)!=1 or not u[0].tag.endswith('}measure'):continue
        prefix,_,unit=(u[0].text or '').strip().partition(':')
        if prefix in prefixes:units[u.get('id')]=unit
    for ctx in tree.findall('{*}context'):
        if ctx.find('.//{*}segment') is not None or ctx.find('.//{*}scenario') is not None:continue
        e=ctx.find('{*}entity/{*}identifier')
        if e is None or (e.text or '').strip()!=t['cik'] or e.get('scheme') not in ('http://www.sec.gov/CIK','https://www.sec.gov/CIK'):continue
        dates=tuple(ctx.findtext('{*}period/{*}'+name,'').strip() for name in ('startDate','endDate'))
        periods[ctx.get('id')]=dates
    for pos,e in enumerate(tree):
        ctx=e.get('contextRef');unit=e.get('unitRef')
        if ctx not in periods or unit not in units:continue
        uri,_,name=e.tag[1:].partition('}')
        if not re.fullmatch(r'https?://(?:fasb\.org/us-gaap/[^/]+|xbrl\.us/us-gaap/[^/]+|xbrl\.ifrs\.org/taxonomy/[^/]+/ifrs-full)',uri):continue
        key=('us-gaap' if '/us-gaap/' in uri else 'ifrs-full',name,*periods[ctx],units[unit])
        index[key].append([pos,ctx,(e.text or '').strip() or None,e.get('decimals'),uri])
    values={}
    for r in requests:
        hits=index[tuple(r[i] for i in ('ns','tag','begin_day','reportperiod','currency'))]
        nums={Decimal(v[2]) for v in hits if v[2] is not None}
        amount=str(next(iter(nums))) if len(nums)==1 and all(x[2] for x in hits) else None
        values[str(r['rid'])]=dict(hits=hits,amount=amount)
    return dict(base,state='READ',values=values,instance=hashlib.sha256(raw).hexdigest())
def run():
    guard(OUT,4<<30);cfg=read(SCOPE);src=read(FS);first=read(FIRST)
    check(sha(FIRST)=='fc700de8feef4f344512ee5b83ba3acde4a708bfe280c9bc3b2b2f1e53929d3c'
      and sha(SCOPE)==first['scope'] and sha(PLAN)==cfg['plan'] and sha(FS)==cfg['facts'] and sha(ATT)==cfg['source'],'上游')
    tasks=cfg['tasks'];queue=defaultdict(list)
    for v in src['rows']:
        for k in cfg['groups'][v['acc']]:queue[k].append(v)
    check(set(queue)==set(tasks) and len(queue)==660,'应有申报')
    available=[k for k in cfg['order'] if path(tasks[k]).is_file()]
    OUT.mkdir(exist_ok=True,parents=True)
    files={};states=Counter();data={}
    for k in available:
        t=tasks[k];ref=accepted(t);f=OUT/(k+'.json')
        check(ref['same_length'] and structure(Path(ref['path']).read_bytes(),k),'长度或封装 '+k)
        if not f.exists():save_new(f,dict(scope=sha(SCOPE),program=sha(SCRIPT),ref=ref,eligible=False,**facts(t,ref,queue[k])))
        d=read(f)
        check(d['scope']==sha(SCOPE) and d['program']==sha(SCRIPT) and ref==d['ref'],'断点')
        files[k]=sha(f);states[d['state']]+=1;data[k]=d
    def value(k,rid):return data.get(k,{}).get('values',{}).get(str(rid),{}).get('amount')
    for v in first['series']:
        check([value(k,v['rid']) for k in v['chain']]==v['values'],'对照差异 '+str(v['rid']))
    results=[];counts=Counter()
    for v in src['rows']:
        rid=v['rid'];family=cfg['groups'][v['acc']];target=v['revised']
        b=value(v['acc'],rid);a=value(target,rid)
        missing=[k for k in family if k not in data];absent=[k for k in family if k in data and value(k,rid) is None]
        if missing:status='PENDING_DOCUMENT'
        elif a is None or b is None:status='UNRESOLVED_ENDPOINT'
        elif Decimal(a)!=Decimal(v['candidate']) or Decimal(b)!=Decimal(v['raw_value']):status='CONFLICT'
        elif absent:status='OBSERVED_WITH_GAP'
        else:status='FULL_TRACE'
        counts[status]+=1
        results.append(dict(rid=rid,status=status,missing=missing,absent=absent,values=[value(k,rid) for k in family]))
    groups={tuple(x) for x in cfg['groups'].values()}
    complete=sum(all(k in files for k in g) for g in groups)
    check(len(groups)==308 and sum(counts.values())==758 and files.keys()<=tasks.keys(),'完整分母')
    doc=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,binding=sha(SCOPE),first=sha(FIRST),
       files=files,missing=sorted(tasks.keys()-files.keys()),states=dict(states),groups=complete,total_groups=len(groups),counts=dict(counts),results=results,applied=0,eligible=False)
    key=hashlib.sha256('\n'.join(available).encode()).hexdigest()[:16]
    report=OUT/f'覆盖-{len(files)}-{key}.json'
    print(report.name,save_new(report,doc),states,complete,counts,flush=True);check(read(report)==doc,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
