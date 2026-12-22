"""Independently replay possible form aliases from SEC filing envelopes and instance bytes."""
from collections import Counter,defaultdict
from pathlib import Path
from decimal import Decimal
import re,argparse,hashlib,io
from xml.etree import ElementTree as ET
from xml.parsers.expat import ExpatError
from center import M,V,check,guard,read,sha,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_amendment_forms import SCOPE,REPORT_OUT,OUT as ROOT,LEDGER,POLICY as BASE
from symbol_documents import parse
from filing_shift_facts import extract
from filing_revision_replay import parse as replay
SCRIPT=Path(__file__)
OUT=WORK/'修订表单双路复查'/sha(SCRIPT)[:16]
POLICY=dict(BASE,独立验收='按申报头、申报日、版本、实际接收、报告期、披露的 CIK、标准体系、无维度、货币及起止日重读 XML。用两种独立解析器比对全部同语境的原始位置、数值和单位。保留文档类型、修订标记相互矛盾及目录差异。',
 业务边界='复验仅关联已明确的申报与结构化标签。版本冲突、报表、资料到达、归属未验收，禁止直接更改任何数据。')
META={'AmendmentFlag','DocumentType','DocumentPeriodEndDate','EntityCentralIndexKey'}
def inspect(t,ref,targets):
    h,texts=parse(t,ref)
    check(all(h['checks'][k] for k in ('cik','accession','form','filed','bytes','primary')),'申报')
    name=h['primary'][0];b=texts[name];m=re.search(r'\bexplanatory note\b|\bthis amendment\b',b,re.I);i=m.start() if m else 0
    info=dict(header=h,excerpt=b[i:i+1400],body_offset=i,eligible=False,receipt=ref)
    raw=Path(ref['path']).read_bytes()
    xmls=[a for a in h['docs'].values() if a['kind']=='EX-101.INS' or a['name'].lower().endswith('_htm.xml')]
    if len(xmls)!=1:return dict(info,state='NO_UNIQUE_INSTANCE',results=[])
    seq,x=extract(raw,h);tags={v['tag'] for v in targets}|META
    try:
        seq2,digest,cx,units,obs,head,count=replay(raw,tags)
        z=ET.iterparse(io.BytesIO(x),events=['start-ns','end']);money=set()
        for evt,e in z:
            if evt=='start-ns' and e[1]=='http://www.xbrl.org/2003/iso4217':money.add(e[0])
    except (ET.ParseError,ExpatError) as ex:return dict(info,state='PARSE_REVIEW',error=str(ex),results=[])
    check(seq==seq2 and digest==hashlib.sha256(x).hexdigest(),'来源')
    ctx={e.get('id'):e for e in z.root.findall('{*}context')};curr={}
    for u in z.root.findall('{*}unit'):
        if len(u)==1 and u[0].tag.endswith('}measure'):
            prefix,_,code=u[0].text.strip().partition(':')
            if prefix in money:curr[u.get('id')]=code
    meta=defaultdict(list);first=defaultdict(list);other=defaultdict(list)
    for n,ns,tag,a,s in obs:
        key=a['contextRef'];c=cx[key]
        if c.get('dim') or c.get('identifier')!=t['cik'] or c.get('scheme') not in ('http://www.sec.gov/CIK','https://www.sec.gov/CIK'):continue
        if tag in META:
            if '/dei/' in ns:meta[tag].append([n,key,s])
            continue
        unit=units.get(a.get('unitRef'),[])
        if len(unit)==1:first[tag].append((n,ns,key,c.get('startDate'),c.get('endDate'),unit[0],s))
    for n,e in enumerate(z.root):
        ns,_,tag=e.tag[1:].partition('}')
        if tag not in tags or tag in META or e.get('unitRef') not in curr:continue
        k=e.get('contextRef');c=ctx[k];identity=c.find('{*}entity/{*}identifier')
        if identity.text.strip()!=t['cik'] or identity.get('scheme') not in ('http://www.sec.gov/CIK','https://www.sec.gov/CIK'):continue
        if any(c.find('.//{*}'+a) is not None for a in ('segment','scenario')):continue
        d=[(c.findtext('{*}period/{*}'+a) or '').strip() or None for a in ('startDate','endDate')]
        other[tag].append((n,ns,k,*d,curr[e.get('unitRef')],(e.text or '').strip() or None))
    check(dict(first)==dict(other),'两种解析不同 '+t['accessionNumber'])
    results=[]
    for v in targets:
        rows=[list(a) for a in first[v['tag']] if v['ns'] in a[1].split('/') and a[3:6]==(v['begin_day'],v['reportperiod'],v['currency'])]
        values={Decimal(a[-1]) for a in rows if a[-1]}
        status='MISSING' if not rows else 'AMBIGUOUS' if len(values)!=1 or not all(a[-1] for a in rows) else 'MATCH' if Decimal(v['candidate']) in values else 'CONFLICT'
        results.append(dict(rid=v['rid'],status=status,hits=rows,changed=Decimal(v['candidate'])!=Decimal(v['raw_value'])))
    labels={k:sorted({z[-1] for z in a if z[-1]}) for k,a in meta.items()}
    risks=[]
    for tag,expected in [('DocumentType',t['form']),('DocumentPeriodEndDate',t['reportDate']),('AmendmentFlag','true'),('EntityCentralIndexKey',t['cik'])]:
        if labels.get(tag)!=[expected]:risks.append(tag)
    return dict(info,instance=digest,meta=dict(meta),labels=labels,risks=risks,results=results,state='READ')
def run(n):
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    p=ROOT/f'申报清单-{n}.json' if n!=317 else REPORT_OUT
    cfg=read(SCOPE);rc=read(p);key=sha(SCOPE)
    check(key==rc['scope']=='b90ce7066ba0dca0b32a7f16cc6e720b368bd45a77a91c0dd4b3b29affde9f69'
        and cfg['plan']==sha(PLAN) and cfg['version']==RULE and cfg['snapshot']==V and len(rc['files'])==n,'分母')
    samples=set(cfg['usage']);g=defaultdict(list);by={};hits=Counter();dif=Counter();flags=Counter();envelopes=Counter();files={};extra=Counter()
    for v in cfg['rows']:g[v['revised']].append(v)
    for k,ref in rc['files'].items():
        f=OUT/(k+'.json');r=Path(ref['path'])
        check(sha(r)==ref['digest'] and sha(r.with_suffix('.txt.json'))==ref['source'],'摘要')
        if not f.exists():
            data=inspect(cfg['tasks'][k],ref,g[k])
            save_new(f,dict(program=sha(SCRIPT),binding=key,**data))
        doc=read(f)
        check(doc['program']==sha(SCRIPT) and doc['binding']==key and doc['receipt']==ref,'回执')
        files[k]=sha(f);flags.update(doc.get('risks',[]));envelopes[doc['state']]+=1
        if k in samples:extra.update(doc.get('risks',[]))
        flags.update([j for j,a in doc['header']['checks'].items() if not a])
        for v in doc['results']:
            hits[v['status']]+=1
            if v['changed']:dif[v['status']]+=1
            by[v['rid']]=v
    uses=Counter()
    for row in read(LEDGER)['details']:
        for v in row['events']:
            if v['rid'] in by:
                a=by[v['rid']];uses[v['timing']+'_'+a['status']+('_CHANGED' if a['changed'] else '_SAME')]+=1
    check(samples<=files.keys() and sum(uses.values())==33 and len(g)==317,'样本')
    result=dict(policy=POLICY,binding=key,program=sha(SCRIPT),source=sha(p),files=files,states=dict(envelopes),
        facts=dict(hits),changed=dict(dif),flags=dict(flags),sample_risks=dict(extra),uses=dict(uses),
        missing=sorted(g.keys()-files.keys()),pending_changed=sorted(set(cfg['changed'])-files.keys()),eligible=False,applied=0)
    dest=OUT/f'复验-{n}.json'
    print(save_new(dest,result),hits,dif,flags,extra,uses);check(read(dest)==result,'回读')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--count',type=int,required=True);n=p.parse_args().count
    check(0<n<=317,'分母')
    with external_output_lock(M/'中心.lock'):run(n)
