"""Independent streaming XML and filing-header replay of the version mismatch census."""
from pathlib import Path
import argparse,hashlib,re
from collections import Counter,defaultdict
from decimal import Decimal
from xml.parsers import expat
from center import M,V,guard,read,sha,external_output_lock,check
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_revision_full import SCOPE,FREEZE,OUT as SOURCE,POLICY as BASE,SCRIPT as ORIGINAL
from filing_contexts import PROOF as PREV,REPORT as DOC
SCRIPT=Path(__file__)
OUT=WORK/'版本差异原件独立复核'/sha(SCRIPT)[:16]
FIRST=SOURCE.parent/'1508c162b1c0fe7a'
POLICY=dict(BASE,目标='独立核对原件和结构化语境，量化日期空白造成的误报及标签重复的影响。',
 判断规则='按 SGML 标记分割，按 XML 事件顺序提取日期、单位、CIK、标签、精度和金额。多条保留原位置，多个同值与不同值单列。未知或冲突不使用。',
 独立验收='按冻结字段以及累计对重新列举期望键。申报头与 XML 主体、时点与期间、标准命名空间和无维度金额独立重读。数值比较用十进制，不猜测缩放或币种。')
def history():
    check(sha(PREV)=='f6bd2c6d0d490ce33a10fd90004c66a1efd9d542e764eed6f297f50c4b0ee271' and
      read(PREV)['source']==sha(DOC) and len(read(PREV)['results'])==994 and len(read(DOC)['whitespace'])==10,'早期期间复查')
    old=FIRST/'复查-102.json';new=SOURCE/'复查-134.json'
    check(sha(old)=='c243a1602bc6b0ae1427963dad4c2499ca5d24e9aa1ff0cf99cfd96d9b25dd55' and
        sha(new)=='50a0b3717c15d0e560412ad9e413e4396a3c33ba63043f4fe3001b8e65d5cab2','对照')
    diffs=[];tested=0;later=read(new)['files']
    for k,h in read(old)['files'].items():
        a=FIRST/(k+'.json');b=SOURCE/a.name
        check(sha(a)==h and sha(b)==later[k],'前后输入')
        x,y=read(a)['detail'],read(b)['detail']
        check(x['xml']==y['xml'] and x['header']==y['header'],'同原件')
        for i,j in zip(x['matches'],y['matches'],strict=True):
            tested+=1
            if i==j:continue
            check(i['request']==j['request'] and i['status']=='ABSENT' and j['status']=='MATCH','差异复查')
            diffs.append([k,i['request']['code'],i['request']['role'],j['candidates'][0]['context']])
    check(len(diffs)==5,'修正范围')
    return dict(previous=sha(PREV),before=sha(old),after=sha(new),checks=tested,changes=diffs)
def parse(raw,wanted):
    parts=[];blobs=re.split(rb'(?m)^<DOCUMENT>\r?$',raw)
    for b in blobs[1:]:
        header,_,body=b.partition(b'<TEXT>')
        if re.search(rb'(?im)^<TYPE>EX-101\.INS\s*$|^<FILENAME>[^\n]*_htm\.xml\s*$',header):
            src=body.partition(b'</TEXT>')[0].strip()
            for tag in [b'XML',b'XBRL']:
                if src.startswith(b'<'+tag+b'>') and src.endswith(b'</'+tag+b'>'):
                    src=src[len(tag)+2:-len(tag)-3].strip()
            parts.append((re.search(rb'<SEQUENCE>(\d+)',header)[1].decode(),src))
    check(len(parts)==1,'独立实例')
    seq,xml=parts[0]
    nodes=[];cx={};units={};order=-1;observed=[];spaces=defaultdict(list)
    p=expat.ParserCreate(namespace_separator='|')
    def reject(*args):raise ValueError('实体')
    p.StartDoctypeDeclHandler=reject
    p.ExternalEntityRefHandler=reject
    p.StartNamespaceDeclHandler=lambda k,v:spaces[k].append(v)
    p.EndNamespaceDeclHandler=lambda k:spaces[k].pop()
    def start(name,attrs):
        nonlocal order
        ns,_,tag=name.rpartition('|')
        if len(nodes)==1:order+=1
        if len(nodes)>1 and tag in ('segment','scenario'):nodes[1][4]['dim']=True
        nodes.append((tag,ns,attrs,[],{}))
    def end(name):
        tag,ns,attrs,pieces,values=nodes.pop()
        raw_text=''.join(pieces);s=raw_text.strip() or None
        if len(nodes)>1:
            d=nodes[1][4]
            if tag in ('startDate','endDate','instant','identifier'):
                d[tag]=s
                if tag=='identifier':d['scheme']=attrs.get('scheme')
                if s!=raw_text:d['whitespace']=True
            if tag=='measure' and s and len(nodes)==2:
                prefix,_,code=s.partition(':')
                if spaces.get(prefix) and spaces[prefix][-1]=='http://www.xbrl.org/2003/iso4217':
                    d.setdefault('money',[]).append(code)
            return
        if len(nodes)!=1:return
        if tag=='context':
            check(attrs['id'] not in cx,'语境重复')
            cx[attrs['id']]=values
        elif tag=='unit':
            check(attrs['id'] not in units,'单位重复')
            units[attrs['id']]=values.get('money',[])
        elif tag in wanted and 'contextRef' in attrs:observed.append((order,ns,tag,attrs,s))
    p.StartElementHandler=start;p.EndElementHandler=end
    p.CharacterDataHandler=lambda s:nodes[-1][3].append(s) if nodes else None
    p.Parse(xml,True)
    return seq,hashlib.sha256(xml).hexdigest(),cx,units,observed,blobs[0],len(blobs)-1
def replay(row,doc):
    raw=Path(doc['ref']['path']).read_bytes()
    check(hashlib.sha256(raw).hexdigest()==doc['ref']['digest'] and len(raw)==row['size'],'原件')
    d=doc['detail']
    seq,digest,cx,units,observed,head,total=parse(raw,{m['request']['tag'] for m in d['matches']})
    check((seq,digest)==(d['instance'],d['xml']),'实例摘要')
    def field(k):
        return re.findall(rb'(?m)^'+k+rb'[ \t]*([^\n\r]+)',head)
    expected={'accession':field(b'ACCESSION NUMBER:')==[row['accessionNumber'].encode()],
      'form':field(b'CONFORMED SUBMISSION TYPE:')==[row['form'].encode()],
      'filed':field(b'FILED AS OF DATE:')==[row['filingDate'].replace('-','').encode()],
      'documents':field(b'PUBLIC DOCUMENT COUNT:')==[str(total).encode()]}
    check(all(v==d['header']['checks'][k] for k,v in expected.items()),'头部')
    header_period=field(b'CONFORMED PERIOD OF REPORT:')==[row['reportDate'].replace('-','').encode()]
    output=[]
    for m in d['matches']:
        r=m['request'];facts=[];spaces=[]
        for pos,ns,tag,a,s in observed:
            if tag!=r['tag'] or r['ns'] not in ns.split('/'):continue
            ref=a['contextRef'];c=cx[ref]
            if c.get('dim') or c['identifier']!=row['cik'] or c.get('scheme') not in ('http://www.sec.gov/CIK','https://www.sec.gov/CIK'):continue
            if units[a['unitRef']]!=[r['unit']]:continue
            if r['start'] is None:
                if c.get('instant')!=r['end']:continue
            elif c.get('startDate')!=r['start'] or c.get('endDate')!=r['end']:continue
            facts.append(dict(pos=pos,context=ref,name='{'+ns+'}'+tag,value=s,decimals=a.get('decimals')))
            if c.get('whitespace'):spaces.append(ref)
        check(facts==m['candidates'],'标签原位 '+row['accessionNumber'])
        amounts={Decimal(f['value']) if f['value'] else None for f in facts}
        scale={f['decimals'] for f in facts}
        if not facts:status='ABSENT'
        elif None in amounts:status='NIL'
        elif len(amounts)>1:status='CONFLICTING'
        elif amounts!={Decimal(r['reference'])}:status='DIFFERENT'
        elif len(scale)!=1 or not re.fullmatch(r'-?\d+|INF',str(next(iter(scale)))):status='PRECISION_REVIEW'
        elif len(facts)>1:status='REPEATED_EQUAL'
        else:status='SINGLE_EQUAL'
        check(m['status']==('ABSENT' if not facts else 'MULTIPLE' if len(facts)>1 else 'MATCH' if amounts=={Decimal(r['reference'])} else 'CONFLICT'),'状态')
        output.append(dict(ordinal=r['ordinal'],item=r['item'],role=r['role'],status=status,spaces=spaces))
    return dict(header_period=header_period,items=output)
def run(n):
    guard(OUT,5<<30)
    base=SOURCE/('复查-'+str(n)+'.json');src=read(base)
    check(sha(FREEZE)==src['binding'] and sha(ORIGINAL)==src['program'] and read(FREEZE)['scope']==sha(SCOPE) and
      sha(SCOPE)=='e6852d643859025f25e300f2ed99f8086fb88c1c60355e82ba52a432ef97db84','依据')
    cfg=read(SCOPE)
    expected={}
    for r in cfg['selected']:
        expected[r['ordinal'],r['item'],'direct']=(r['acc'],r['begin_day'],r['reportperiod'],r['raw_value'])
    for r in cfg['earlier']:
        key=r['ordinal'],r['item']
        expected[*key,'annual']=(r['acc'],r['start_day'],expected[*key,'direct'][2],r['annual_sec'])
        expected[*key,'interim']=(r['interim_acc'],r['start_day'],r['previous_period'],r['interim_sec'])
    goals=read(FREEZE)['targets']
    check(len(expected)==652 and len(src['files'])==n and set(goals)==set(cfg['tasks'])==set(src['files'])|set(src['pending'])
       and not set(src['files'])&set(src['pending']) and sum(map(len,goals.values()))==652,'覆盖')
    for acc,requests in goals.items():
        for r in requests:
            check(expected.pop((r['ordinal'],r['item'],r['role']))==(acc,r['start'],r['end'],r['reference']),'期末与来源')
    check(not expected,'漏核')
    OUT.mkdir(exist_ok=True,parents=True)
    changes=history()
    files={};counts=Counter();spaces=[];review=[];period=[]
    for k,h in src['files'].items():
        original=SOURCE/(k+'.json');target=OUT/original.name
        check(sha(original)==h,'原件复核')
        doc=read(original);detail=doc['detail']
        if not target.exists():
            guard(target,4<<30)
            if 'PARSE_REVIEW' in detail['flags']:
                data=dict(header_period=None,items=[dict(ordinal=t['ordinal'],item=t['item'],role=t['role'],status='PARSE_REVIEW',spaces=[]) for t in goals[k]])
            else:data=replay(cfg['tasks'][k],doc)
            save_new(target,dict(source=h,program=sha(SCRIPT),data=data,eligible=False))
        cached=read(target)
        check(cached['source']==h and cached['program']==sha(SCRIPT) and len(cached['data']['items'])==len(goals[k]),'读回')
        files[k]=sha(target)
        if not cached['data']['header_period']:period.append(k)
        for r in cached['data']['items']:
            counts[r['role']+'_'+r['status']]+=1
            if r['spaces']:spaces.append([k,r])
            if r['status'] not in ('SINGLE_EQUAL','REPEATED_EQUAL'):review.append([k,r])
    check(sum(counts.values())==sum(src['counts'].values()),'计数')
    summary=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,source=sha(base),policy=POLICY,
       changes=changes,counts=dict(counts),files=files,dates=spaces,review=review,header_period=period,eligible=False,corrected=0)
    dest=OUT/('复核-'+str(n)+'.json')
    print(dest,save_new(dest,summary),counts,len(spaces),len(review),len(period),flush=True)
    check(read(dest)==summary,'读回')
if __name__=='__main__':
    cli=argparse.ArgumentParser()
    cli.add_argument('--files',type=int,required=True)
    with external_output_lock(M/'中心.lock'):run(cli.parse_args().files)
