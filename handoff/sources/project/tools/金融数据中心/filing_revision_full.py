"""Read every accession implicated by the version conflict queue. Each accession is independently resumable."""
import hashlib,re,io
from collections import Counter,defaultdict
from pathlib import Path
from decimal import Decimal
from xml.etree import ElementTree as ET
from center import M,V,guard,read,sha,external_output_lock,check
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_revision_sources import SCOPE,path,accepted
from filing_revision_xml import REPORT,POLICY as BASE
from symbol_documents import parse
from filing_shift_facts import extract
SCRIPT=Path(__file__)
OUT=WORK/'版本差异全组申报复查'/sha(SCRIPT)[:16]
FREEZE=OUT/'任务.json'
POLICY=dict(BASE,目标='对冻结 280 项原报标签差异和 186 对累计报表逐份追溯结构化原件，不据此直接认定供应商错误。',
 范围='421 份申报，280 个直接数、186 个全年数和 186 个较早累计数，按申报号、行序、字段与用途逐条对账。余额按时点，其余按期间。',
 判断规则='CIK、表单、时间、币种、精度、期间、合并口径、标准命名空间及报表版本分别核对。解析日期、申报标签和标识时只去除首尾 XML 空白，不改变原件、金额及期间。多语境不自动选值，空值不作零。保留申报头、附件、目录差异及修订待查。',
 失败恢复='只读已原子落盘原件及回执。按件封存和校验，恢复时逐件复核摘要。缺件、非标准命名、解析或表头异常均单列，禁止静默替换。',
 独立验收='通过独立 XML 解析和源件分割复查标签、位置与单位。累计差另验起止时间、精度、报送顺序。未确认历史时点和会计口径前不得发布。')
def schedule():
    check(sha(SCOPE)=='e6852d643859025f25e300f2ed99f8086fb88c1c60355e82ba52a432ef97db84' and
      sha(REPORT)=='9f0e3742633d03ef419816e8624d50018111379a447f30d5e4a7a4e3decd5c51','来源')
    cfg=read(SCOPE)
    check((cfg['snapshot'],cfg['version'],cfg['plan'])==(V,RULE,sha(PLAN)),'版本')
    targets=defaultdict(list)
    paired={(v['ordinal'],v['item']):v for v in cfg['earlier']}
    for r in cfg['selected']:
        def add(acc,role,start,end,value):
            targets[acc].append(dict(ordinal=r['ordinal'],item=r['item'],code=r['code'],tag=r['tag'],ns=r['taxonomy_ns'],
                cik=r['cik'],role=role,unit=r['unit'],start=start,end=end,reference=value))
        add(r['acc'],'direct',r['begin_day'],r['reportperiod'],r['raw_value'])
        v=paired.get((r['ordinal'],r['item']))
        if v:
            add(r['acc'],'annual',v['start_day'],r['reportperiod'],v['annual_sec'])
            add(v['interim_acc'],'interim',v['start_day'],v['previous_period'],v['interim_sec'])
    check(len(targets)==421 and set(targets)==set(cfg['tasks']) and len(paired)==186 and
         sum(map(len,targets.values()))==652,'分母')
    return cfg,dict(targets)
def text(node,field):
    v=node.findtext('{*}period/{*}'+field)
    return v.strip(' \t\r\n') if v is not None else None
def inspect(row,ref,goals):
    h,docs=parse(row,ref)
    seq,x=extract(path(row).read_bytes(),h)
    namespaces=defaultdict(set)
    it=ET.iterparse(io.BytesIO(x),events=['start-ns','end'])
    for event,e in it:
        if event=='start-ns':namespaces[e[0]].add(e[1])
    tree=it.root
    units={};ctx={};meta=defaultdict(list)
    for e in tree.findall('{*}unit'):
        k=e.get('id')
        check(k and k not in units,'单位')
        unit=None
        if len(e)==1 and e[0].tag.endswith('}measure') and e[0].text:
            u=e[0].text.strip().split(':')
            if len(u)==2 and namespaces[u[0]]=={'http://www.xbrl.org/2003/iso4217'}:unit=u[1]
        units[k]=unit
    for e in tree.findall('{*}context'):
        k=e.get('id')
        issuer=e.find('{*}entity/{*}identifier')
        check(k and k not in ctx and issuer is not None,'语境')
        dim=any(e.find('.//{*}'+v) is not None for v in ('segment','scenario'))
        ctx[k]=(issuer.text.strip(),issuer.get('scheme'),dim,text(e,'startDate'),text(e,'endDate'),text(e,'instant'))
    for e in tree:
        if '/dei/' not in e.tag or not e.get('contextRef'):continue
        name=e.tag.split('}')[-1]
        cik,_,dim,*_=ctx[e.get('contextRef')]
        if name in ('DocumentPeriodEndDate','DocumentType','AmendmentFlag','EntityCentralIndexKey') and not dim and cik==row['cik']:
            meta[name].append(e.text.strip(' \t\r\n') if e.text else None)
    matches=[]
    for r in goals:
        facts=[];count=0
        for i,e in enumerate(tree):
            if not e.tag.endswith('}'+r['tag']) or '/'+r['ns'] not in e.tag or not e.get('contextRef'):continue
            count+=1
            c=e.get('contextRef')
            issuer,scheme,dim,start,end,instant=ctx[c]
            if dim or issuer!=r['cik'] or not scheme.endswith('/CIK'):continue
            expected=(None,None,r['end']) if r['item']=='assets' else (r['start'],r['end'],None)
            if (start,end,instant)!=expected or units.get(e.get('unitRef'))!=r['unit']:continue
            facts.append(dict(pos=i,context=c,name=e.tag,value=e.text.strip() if e.text else None,decimals=e.get('decimals')))
        status='ABSENT' if not facts else 'MULTIPLE' if len(facts)>1 else 'MATCH' if facts[0]['value'] and Decimal(facts[0]['value'])==Decimal(r['reference']) else 'CONFLICT'
        matches.append(dict(request=r,candidates=facts,total_tag=count,status=status))
    flags=[k for k,v in h['checks'].items() if not v]
    for field,want in [('DocumentPeriodEndDate',row['reportDate']),('DocumentType',row['form']),('EntityCentralIndexKey',row['cik'])]:
        if set(meta[field])!={want}:flags.append(field)
    if row['form'].endswith('/A') or set(meta['AmendmentFlag'])!={'false'}:flags.append('revision')
    if any(r['end']!=row['reportDate'] for r in goals):flags.append('end_date')
    if len(h['issuers'])!=1:flags.append('issuers')
    return dict(header=h,instance=seq,xml=hashlib.sha256(x).hexdigest(),matches=matches,meta=dict(meta),flags=flags)
def run():
    guard(OUT,4<<30)
    cfg,targets=schedule()
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(FREEZE,dict(program=sha(SCRIPT),scope=sha(SCOPE),priority=sha(REPORT),policy=POLICY,plan=sha(PLAN),
        version=RULE,snapshot=V,targets=targets,eligible=False))
    older=read(REPORT)['items']
    files={};pending=[];counts=Counter();flags=Counter()
    for k in cfg['order']:
        row=cfg['tasks'][k]
        dest=OUT/(k+'.json')
        if not path(row).exists():
            check(not dest.exists(),'原件遗失 '+k)
            pending.append(k);continue
        ref=accepted(row)
        check(ref['same_length'],'长度')
        if not dest.exists():
            guard(dest,4<<30)
            try:d=inspect(row,ref,targets[k])
            except (ValueError,ET.ParseError,KeyError,IndexError,AttributeError) as e:
                print('需复查',k,str(e)[:80],flush=True)
                d=dict(flags=['PARSE_REVIEW'],reason=str(e)[:180],matches=[dict(request=t,status='PARSE_REVIEW') for t in targets[k]])
            save_new(dest,dict(binding=binding,ref=ref,detail=d,eligible=False))
        rec=read(dest);d=rec['detail']
        check(rec['binding']==binding and rec['ref']==ref and [m['request'] for m in d['matches']]==targets[k],'逐件回读')
        if k in older:
            prev=older[k]
            check(prev['xml']==d['xml'] and all(v in d['matches'] for v in prev['matches']),'优先对照 '+k)
        files[k]=sha(dest)
        counts.update(m['request']['role']+'_'+m['status'] for m in d['matches'])
        flags.update(d['flags'])
    check(len(files)+len(pending)==421 and sum(counts.values())+sum(len(targets[k]) for k in pending)==652,'覆盖')
    result=dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),binding=binding,files=files,
       pending=pending,counts=dict(counts),flags=dict(flags),corrected=0,eligible=False)
    dest=OUT/('复查-'+str(len(files))+'.json')
    print(dest,save_new(dest,result),len(pending),counts,flags,flush=True)
    check(read(dest)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
