"""Bind every priority filing field to its source, verified tags, status and downstream reads."""
from collections import Counter,defaultdict
from pathlib import Path
from decimal import Decimal
import re
from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from filing_flow_xml import SCOPE,REPORT as XML,OUT as DOCS,path,accepted
from filing_flow_fragments import PROOF as FRAGS,OUT as LEGACY
from filing_flow_statement import PROOF as CONTROL,POLICY as BASE
from filing_flow_patterns import ROWS,REPORT as DETAILS,USES
from filing_flow_patterns_check import PROOF as MATCHES
from filing_flow_retry import REPORT as FULL,ALL,PROOF as SOURCE
SCRIPT=Path(__file__)
OUT=WORK/'数量级和符号逐字段回查'/sha(SCRIPT)[:16]
REPORT=OUT/'回查.json'
POLICY=dict(BASE,目标='逐字段绑定优先项的原申报、结构化值、主表、旧引用和同标签后续披露。引导剩余原件复核。',
 范围='全部 315 个方向与数量级线索、218 份原报。例外文件仅核对未被修改的原位置，不视为整件解析通过。',
 判断规则='以原始完整键和申报号对应历史读取，原文未核对的全部待查。历史引用优先，未使用的保留，列明币种、版本、申报头计数、同一申报多个字段和多个对照的重叠。')
def run():
    guard(OUT,5<<30)
    sources={str(f):sha(f) for f in (CONTROL,XML,FRAGS,MATCHES,FULL)}
    check(list(sources.values())==['a546740ef3a8f000878f270b6192b1f11a6ab62f1564c138c59c1336b5cbdf96',
      '6d694cf1f35a4badc3ebf132387492e14e1123266789015d5d88e2b4cd3f2541','69069ea9991d8ae9a284da74552fbfca69a132aec293a0f158bcb5c7fcf64000',
      '2faa82a188256aabaa4aebf596b3b7a871766f9ed81c792716977ba4fa7d9174','a9fb7000ed42c7836b67304177d6e3599b9740c9267eb77e639e4bbec64793ed'],'依据')
    check(read(FULL)['source']==sha(SOURCE) and read(SOURCE)['source']==sha(ALL) and read(ALL)['binding']==sha(SCOPE)
        and read(MATCHES)['source']==sha(DETAILS) and sha(ROWS)==read(DETAILS)['files'][str(ROWS)],'引用')
    base=read(SCOPE);raw=read(ALL)['files'];xml=read(XML);frags=read(FRAGS);ctl=read(CONTROL)
    controls={v['ordinal']:v for row in ctl['records'].values() for v in row['items']}
    with connect() as db:
        db.read_parquet(str(ROWS)).create_view('r');db.read_parquet(str(USES)).create_view('u')
        fields={t[:5]:t[5:] for t in db.execute("""select ticker,dimension,date,reportperiod,item,acc,ar,amount,priority,historic_reads,
               later_ar,later_sec,first_later_ar from r where priority is not null""").fetchall()}
        hist=defaultdict(list)
        for t in db.execute("""select ticker,dimension,date,reportperiod,item,u.security_id,u.observation_date,u.ordinal
          from u join r using(ticker,dimension,date,reportperiod,item) where r.priority is not null order by all""").fetchall():
            hist[t[:5]].append(list(t[5:]))
    records={};by_field={};header=Counter()
    for k in base['order']:
        row=base['tasks'][k];p=DOCS/(k+'.json');ref=accepted(row)
        check(sha(p)==xml['files'][k] and ref==raw[k]==read(p)['ref'],'申报')
        d=read(p)
        if 'exception' in d:
            sub=LEGACY/p.name;rec=read(sub)
            check(sha(sub)==frags['files'][k] and rec['source']==sha(p),'片段')
            checks=rec['detail']['checks']
            for e in rec['detail']['facts']:by_field[e['ordinal']]=(k,'RAW_FRAGMENT',e['value'])
        else:
            checks=d['detail']['header']['checks']
            for x,y in zip(d['detail']['matches'],d['replay']['items'],strict=True):
                check(y['ordinal']==x['request']['ordinal'] and y['status'] in ('SINGLE_EQUAL','REPEATED_EQUAL'),'标签')
                by_field[y['ordinal']]=(k,y['status'],x['candidates'][0]['value'])
        b=path(row).read_bytes();pre=b.split(b'<DOCUMENT>',1)[0]
        declared=int(re.search(rb'(?m)^PUBLIC DOCUMENT COUNT:\s*(\d+)',pre)[1]);actual=b.count(b'<DOCUMENT>')
        check(actual==b.count(b'</DOCUMENT>') and (declared==actual)==checks['documents'],'申报头')
        header['EQUAL' if declared==actual else 'REVIEW']+=1
        records[k]=dict(name=row['primaryDocument'],ref=ref,declared=declared,actual=actual,checks=checks,
           xml_flags=d.get('detail',{}).get('flags'),exception=d.get('exception'),eligible=False)
    out=[];pending=defaultdict(list);impact=set();unseen=set();states=Counter()
    for i,r in enumerate(base['rows']):
        key=tuple(r[j] for j in ('ticker','dimension','date','reportperiod','item'))
        k,x,y,category,n,later,sec,first=fields.pop(key)
        doc,state,v=by_field.pop(i)
        check(k==r['acc']==doc and Decimal(v)==Decimal(r['raw_value'])==y and x==r['ar'] and
          category==r['priority'] and len(hist[key])==n,'字段对应')
        months={tuple(t[:2]) for t in hist[key]};impact.update(months)
        if i not in controls:
            pending[k].append(i);unseen.update(months)
        else:check(controls[i]['ar']==x and Decimal(controls[i]['xml'])==y,'主表')
        states[state]+=1
        out.append(dict(ordinal=i,key=list(key),cik=r['cik'],security_id=r['security_id'],acc=k,currency=r['currency'],
          version_state=r['status'],tag=r['tag'],begin=r['begin_day'],priority=category,ar=x,mr=r['mr'],xml=v,position=state,
          later_ar=later,later_sec=sec,first_later_ar=first,uses=hist[key],control=controls.get(i),eligible=False))
    check(not fields and not by_field and len(records)==218 and len(out)==315 and sum(map(len,pending.values()))==290,'全清单')
    order=sorted(pending,key=lambda k:(not any(out[j]['uses'] for j in pending[k]),k))
    counts=dict(positions=dict(states),header=dict(header),pending=len(pending),pending_fields=sum(map(len,pending.values())),
      priority_users=sum(bool(v['uses']) for v in out),uses=sum(len(v['uses']) for v in out),months=len(impact),pending_months=len(unseen),
      used_pending=sum(any(out[j]['uses'] for j in pending[k]) for k in order))
    result=dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,sources=sources,docs=records,fields=out,
      order=order,pending=dict(pending),counts=counts,eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,result),counts);check(read(REPORT)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
