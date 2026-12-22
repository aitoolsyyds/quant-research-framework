"""Check quarterly and year-to-date evidence inside the original SEC instance documents."""
from pathlib import Path
import hashlib,re
from xml.etree import ElementTree as ET
from decimal import Decimal
from collections import Counter,defaultdict
from center import M,V,guard,read,sha,external_output_lock,check
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_revision_sources import SCOPE,PRIORITY,ALL,accepted,path,POLICY as BASE
from symbol_documents import parse
from filing_shift_facts import extract
SCRIPT=Path(__file__)
OUT=WORK/'负数原件期间标签'/sha(SCRIPT)[:16]
REPORT=OUT/'优先核查.json'
POLICY=dict(BASE,目标='对优先负数样本按字段读回季度及年度、前九个月实际 XBRL 语境和原始主件，单独保留附件与申报号检查。',
 范围='全部 20 个负数直接标签及已匹配的累计对。取件按申报号去重。日期、主体、单位、精度和标签校验独立于原值大小。',
 判断规则='限定与申报候选同一 CIK、期间、币种、标签且无细分维度的原表值。保留同标签全部计数，分开标识无单一标签和附件计数问题。原文关键词仅作定位。',
 独立验收='对更正范围另行读取单独下载的申报主件，按内联原始符号、单位、缩放及期末复算，未核实的不更改。')
def requests(cfg):
    targets=defaultdict(list)
    for row in cfg['selected']:
        if row['old_value']>=0:continue
        key=(row['ordinal'],row['item'])
        def add(k,role,start,end,value):
            targets[k].append(dict(ordinal=key[0],item=key[1],code=row['code'],tag=row['tag'],ns=row['taxonomy_ns'],cik=row['cik'],
              role=role,unit=row['unit'],start=start,end=end,reference=value))
        add(row['acc'],'direct',row['begin_day'],row['reportperiod'],row['raw_value'])
        for v in cfg['earlier']:
            if (v['ordinal'],v['item'])==key:
                add(row['acc'],'annual',v['start_day'],row['reportperiod'],v['annual_sec'])
                add(v['interim_acc'],'interim',v['start_day'],v['previous_period'],v['interim_sec'])
    return targets
def inspect(row,ref,goals):
    check(accepted(row)==ref,'原件变化')
    h,docs=parse(row,ref)
    seq,x=extract(path(row).read_bytes(),h)
    tree=ET.fromstring(x)
    units={v.get('id'):v[0].text.strip() for v in tree.findall('{*}unit') if len(v)==1 and v[0].tag.endswith('}measure')}
    ctx={}
    for e in tree.findall('{*}context'):
        ident=e.find('{*}entity/{*}identifier')
        check(ident is not None and e.get('id') not in ctx,'语境')
        dim=any(e.find('.//{*}'+v) is not None for v in ('segment','scenario'))
        ctx[e.get('id')]=(ident.text.strip(),e.findtext('{*}period/{*}startDate'),e.findtext('{*}period/{*}endDate'),dim,ident.get('scheme'))
    matches=[]
    for r in goals:
        facts=[];count=0
        for i,e in enumerate(tree):
            if not e.tag.endswith('}'+r['tag']) or r['ns'] not in e.tag or not e.get('contextRef'):continue
            count+=1
            c=e.get('contextRef')
            issuer,start,end,dim,scheme=ctx[c]
            if dim or issuer!=r['cik'] or not scheme.endswith('/CIK') or (start,end)!=(r['start'],r['end']):continue
            if units.get(e.get('unitRef'))!='iso4217:'+r['unit']:continue
            facts.append(dict(pos=i,context=c,name=e.tag,value=e.text.strip() if e.text else None,decimals=e.get('decimals')))
        status='ABSENT' if not facts else 'MULTIPLE' if len(facts)>1 else 'MATCH' if facts[0]['value'] and Decimal(facts[0]['value'])==Decimal(r['reference']) else 'CONFLICT'
        matches.append(dict(request=r,candidates=facts,total_tag=count,status=status))
    check(len(h['primary'])==1,'主件')
    s=docs[h['primary'][0]]
    markers={label:[m.start() for m in re.finditer(p,s,re.I)] for label,p in
       [('discontinued',r'\bdiscontinued operations?\b'),('recast',r'\brecast\b'),('reclassified',r'\breclassifi(?:ed|cation)\b')]}
    return dict(header=h,instance=seq,xml=hashlib.sha256(x).hexdigest(),matches=matches,markers=markers)
def run():
    guard(OUT,4<<30)
    cfg=read(SCOPE);refs=read(PRIORITY)
    check(sha(PRIORITY)=='6ac364828bc768c9a2f50f4bef6a2f8a602f907eab2ebb7b0ada968db4d5ffd2' and refs['binding']==sha(SCOPE),'来源')
    tasks=requests(cfg);out={};counts=Counter();flags=Counter()
    check(set(tasks)==set(cfg['priority'])==set(refs['files']) and len(tasks)==32,'原件覆盖')
    for k in sorted(tasks):
        r=inspect(cfg['tasks'][k],refs['files'][k],tasks[k]);out[k]=r
        counts.update(m['request']['role']+'_'+m['status'] for m in r['matches'])
        flags.update(t for t,v in r['header']['checks'].items() if not v)
    check(sum(n for k,n in counts.items() if k.startswith('direct_'))==20,'负值覆盖')
    doc=dict(version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,program=sha(SCRIPT),source=sha(PRIORITY),items=out,
        counts=dict(counts),flags=dict(flags),corrected=0,eligible=False)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,doc),counts,flags)
    check(read(REPORT)==doc,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
