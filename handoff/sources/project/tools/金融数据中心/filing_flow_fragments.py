"""Inspect unchanged monetary elements in legacy filings with broken long narrative lines."""
from pathlib import Path
import hashlib,io
from decimal import Decimal
from collections import Counter
from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from filing_flow_xml import REPORT,OUT as DOCUMENTS,SCOPE,accepted,path,POLICY as BASE
from filing_revision_replay import parse as expat
from filing_flow_xml import FREEZE
from filing_shift_facts import extract
from symbol_documents import parse
from xml.etree import ElementTree as ET
import re
def fragment(x):
 counts=[]
 def filter(m):
  a,tag,body,closing=m.groups()
  if b'unitRef' in a or tag.endswith((b'Date',b'Identifier')) or closing.replace(b'\n',b'')!=b'</'+tag+b'>':return m[0]
  counts.append((m.start(),m.end(),tag.decode()))
  return b''
 pat=rb'(<([\w.\-:]+)\s+[^>]*contextRef=[^>]*>)([^<]{1023,})(</[\w.\-:\n]+>)'
 return re.sub(pat,filter,x),counts

SCRIPT=Path(__file__)
OUT=WORK/'历史原报金额片段定位'/sha(SCRIPT)[:16]
PROOF=OUT/'取证.json'
POLICY=dict(BASE,判断规则='仅处理 XML 在第 1023 列断行且落在非金额长文本叶节点内的错误。在内存跳过这些完整叶节点，记录原位置，禁止重写或补接数字。原始文件仍保留解析失败状态。对比未改动的事实单元、单位、起止日、注册号与披露标签，其他失败原样保留。')
def digest(b):return hashlib.sha256(b).hexdigest()
def probe(t,ref,goals):
    h,_=parse(t,ref)
    raw=path(t).read_bytes();seq,x=extract(raw,h)
    try:ET.fromstring(x)
    except ET.ParseError as ex:line,col=ex.position
    else:raise ValueError('未复现原报解析问题')
    point=sum(len(l) for l in x.splitlines(keepends=True)[:line-1])+col
    y,blocks=fragment(x)
    check(col==1023 and x[point:point+1]==b'\n' and any(i<point<j for i,j,_ in blocks),'未定位折行')
    check(raw.count(x)==1 and all(not any(tg['tag'].encode() in tag.encode().split(b':') for tg in goals) for _,_,tag in blocks),'金额不可省略')
    names={r['tag'] for r in goals}
    part,d,cx,units,observed,head,_=expat(raw.replace(x,y),names)
    check(d==digest(y) and part==seq and t['accessionNumber'].encode() in head,'旁路核验')
    stream=ET.iterparse(io.BytesIO(y),events=['start-ns','end'])
    ns=set()
    for event,e in stream:
        if event=='start-ns' and e[1]=='http://www.xbrl.org/2003/iso4217':ns.add(e[0])
    root=stream.root
    cur={e.attrib['id']:e for e in root.findall('{*}unit')}
    ctx={e.attrib['id']:e for e in root.findall('{*}context')}
    same=[]
    for r in goals:
        found=[];second=[]
        for pos,space,tag,a,v in observed:
            if tag!=r['tag'] or r['ns'] not in space.split('/'):continue
            c=a['contextRef'];u=a.get('unitRef');node=cx[c]
            if node.get('dim') or node['identifier']!=t['cik'] or units.get(u)!=[r['unit']]:continue
            if node.get('startDate')==r['start'] and node.get('endDate')==r['end']:second.append((pos,c,u,v))
        for pos,e in enumerate(root):
            if not e.tag.endswith('}'+r['tag']) or '/'+r['ns']+'/' not in e.tag:continue
            c=e.get('contextRef');u=e.get('unitRef');node=ctx[c]
            if node.find('.//{*}segment') is not None or node.find('.//{*}scenario') is not None:continue
            ident=node.find('{*}entity/{*}identifier')
            if ident.text.strip()!=r['cik'] or not ident.get('scheme').endswith('/CIK'):continue
            if node.findtext('{*}period/{*}startDate')!=r['start'] or node.findtext('{*}period/{*}endDate')!=r['end']:continue
            if len(cur[u])!=1 or cur[u].findtext('{*}measure') not in {v+':'+r['unit'] for v in ns}:continue
            found.append((pos,c,u,e.text.strip()))
        check(found==second and len(found)==1,'唯一金额或单位')
        pos,c,u,v=found[0]
        check(Decimal(v)==Decimal(r['reference']),'原始标签数值')
        matches=[]
        for match in re.finditer(rb'<([\w.\-:]+:'+re.escape(r['tag'].encode())+rb')\b([^>]+)>([^<]+)</\1>',x):
            attrs=match[2]
            if b'contextRef="'+c.encode()+b'"' in attrs and b'unitRef="'+u.encode()+b'"' in attrs and match[3].strip()==v.encode():
                matches.append([match.start(),match.end(),digest(match[0])])
        check(len(matches)==1,'原始位置')
        same.append(dict(ordinal=r['ordinal'],item=r['item'],ctx=c,unit=u,value=v,offset=matches[0]))
    return dict(checks=h['checks'],instance=seq,xml=digest(x),fragment=digest(y),point=point,skipped=[list(v) for v in blocks],
        facts=same,original_xml_parse=False,eligible=False)
def run():
    guard(OUT,4<<30);OUT.mkdir(parents=True,exist_ok=True)
    check(sha(FREEZE)=='4b83d23d4f747e1269ed5a39a4b081971f04ce0f4a12c6b429f2daaebfd149fb','字段')
    cfg=read(SCOPE);targets=read(FREEZE)['targets'];results={};open_cases={}
    for k in cfg['order']:
        p=DOCUMENTS/(k+'.json')
        if not p.exists():continue
        doc=read(p)
        if 'exception' not in doc:continue
        t=cfg['tasks'][k];ref=accepted(t)
        check(ref==doc['ref'] and sha(FREEZE)==doc['binding'],'例外原件')
        try:
            if doc['exception']['kind']!='ParseError':raise ValueError('待另核')
            evidence=probe(t,ref,targets[k])
        except (ValueError,ET.ParseError,KeyError,IndexError) as e:
            open_cases[k]=str(e)[:120];continue
        record=dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),policy=POLICY,source=sha(p),detail=evidence,eligible=False)
        results[k]=save_new(OUT/p.name,record)
        check(read(OUT/p.name)==record,'定位读回')
    n=sum(len(targets[k]) for k in results)
    if REPORT.exists():
        check(set(results)|set(open_cases)==read(REPORT)['errors'].keys(),'例外分母')
        result=dict(source=sha(REPORT),program=sha(SCRIPT),policy=POLICY,files=results,pending=open_cases,count=n,eligible=False,corrected=0)
        print(save_new(PROOF,result));check(read(PROOF)==result,'复查')
    print(len(results),n,open_cases)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
