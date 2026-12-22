"""Re-read the complete packets independently and trace changed endpoints to both 10-Q versions."""
import binascii,json,zipfile,re,hashlib
from decimal import Decimal
from collections import Counter
from pathlib import Path
from filing_usage_reconcile import (M,V,WORK,PLAN,RULE,guard,check,read,save_new,sha,external_output_lock,
    PROOF as SOURCE,OUT as PARTS,PACK,SCOPE,BIND)
from filing_usage_directories import DOCS,FINAL
from symbol_documents import clean
SCRIPT=Path(__file__)
OUT=WORK/'引用完整包复算'/sha(SCRIPT)[:16]
PROOF=OUT/'内容与变动复核.json'
def digest(b):return hashlib.sha256(b).hexdigest()
def decode(b):
    lines=b.splitlines()
    check(lines[1].startswith(b'begin 644 ') and lines[-1]==b'end','编码')
    buf=bytearray()
    for s in lines[2:-1]:
        if not s:continue
        n=(s[0]-32)&63
        width=(n+2)//3
        check(n<=45 and len(s)<=1+4*width,'行长')
        # Decode whole groups, then use the declared payload length. SEC may leave nonzero padding.
        full=bytes([32+3*width])+s[1:].ljust(width*4,b' ')
        buf.extend(binascii.a2b_uu(full)[:n])
    return bytes(buf)
def equality(a,b):
    if a==b:return 'EXACT'
    if a.replace(b'\r\n',b'\n')==b.replace(b'\r\n',b'\n'):return 'LINES'
    return None
def reconcile(s,block,member):
    if s['mode']=='BINARY':
        b=block.split(b'<TEXT>',1)[1].rsplit(b'</TEXT>',1)[0]
        if s['dot']:b=b.replace(b'\n..',b'\n.')
        check(decode(b)==member,'二进制 '+s['name'])
        return 'BINARY',len(member)
    original=member.replace(b'\r\n',b'\n')
    if original.startswith(b'<DOCUMENT>'):wanted=block
    else:
        wanted=block.split(b'<TEXT>\n',1)[1].rsplit(b'</TEXT>',1)[0]
        for tag in (b'XML',b'XBRL'):
            opening=b'<'+tag+b'>\n';closing=b'</'+tag+b'>\n'
            if wanted.startswith(opening) and wanted.endswith(closing):wanted=wanted[len(opening):-len(closing)]
    if s['dot']:wanted=wanted.replace(b'\n..',b'\n.')
    why=equality(wanted,member);check(why,'差异 '+s['name'])
    return why,len(original)
def filing(k,d,r):
    f=Path(r['ref']['path']);raw=f.read_bytes();m=d['results'];archive=f.with_suffix('.zip')
    listing=read(f.with_name('index.json'))['directory']['item']
    sizes={x['name']:x['size'] for x in listing};modes=Counter();exceptions={}
    check(sha(f)==r['ref']['digest'] and sha(archive)==read(archive.with_suffix('.zip.json'))['sha256'],'来源')
    blocks=re.findall(rb'(?sm)^<DOCUMENT>\n.*?^</DOCUMENT>\r?\n',raw)
    check(len(blocks)==len(m) and len(sizes)==len(listing),'文档数')
    with zipfile.ZipFile(archive) as z:
        check(z.testzip() is None and z.read(k+'.txt')==raw.replace(b'\n',b'\r\n'),'完整包')
        index=json.loads(z.read(k+'-index.json'));entries=index['filing-docs']['document']
        check(len(entries)==len(m) and len(z.namelist())==len(m)+3 and len(sizes)==len(m)+5,'目录')
        seen=set()
        for block in blocks:
            header=block.split(b'<TEXT>')[0].decode('latin1')
            seq=header.split('<SEQUENCE>')[1].split()[0]
            name=header.split('<FILENAME>')[1].splitlines()[0].strip()
            item=m[seq];member=z.read(name)
            check(seq not in seen and name==item['name'] and digest(member)==item['member'] and item['identity'],'附件索引')
            seen.add(seq);mode,n=reconcile(item,block,member)
            check(n==int(sizes[name]),'成员长度 '+name);modes[mode]+=1
            if item['mode']=='REVIEW':
                check(mode=='LINES' and b'\r\n' in block,'待核差异')
                exceptions[seq]=dict(name=name,role=item['role'],crlf=block.count(b'\r\n'),size=n)
    return dict(modes=dict(modes),exceptions=exceptions,gap=d['header_gap'],unresolved=True)
def primary(i,cfg,final):
    e=cfg['events'][i];k=e['acc'];task=cfg['tasks'][k];p=DOCS/(k+'.json')
    check(sha(p)==final['files'][k] and task['cik']==e['cik']=='0001615063' and e['unit']=='USD','主体')
    d=read(p)['raw'];ref=d['receipt'];f=Path(ref['path']);raw=f.read_bytes()
    check(sha(f)==ref['digest'] and any(x['rid']==i and x['status']=='MATCH' for x in d['results']),'结构化值')
    blocks=[b for b in raw.split(b'<DOCUMENT>')[1:] if b'<FILENAME>'+task['primaryDocument'].encode()+b'\n' in b.partition(b'<TEXT>')[0]]
    check(len(blocks)==1,'原表')
    text=clean(blocks[0].decode('utf-8','replace'))
    title='INSPIRED ENTERTAINMENT, INC. AND SUBSIDIARIES CONDENSED CONSOLIDATED STATEMENTS OF OPERATIONS AND COMPREHENSIVE INCOME (LOSS) (in millions, except share and per share data)'
    a=text.index(title);b=text.index('Selling, general and administrative expenses',a);section=text[a:b]
    q1=e['end_day']=='2023-03-31';amend=task['form']=='10-Q/A'
    check(e['start_day']==('2023-01-01' if q1 else '2023-04-01') and (q1 or e['end_day']=='2023-06-30')
        and ('2023, as restated' in section)==amend and ('Three Months Ended March 31' if q1 else 'Three Months Ended June 30, Six Months Ended June 30') in section,'期间版本')
    service,product=section.split('Cost of sales: Cost of service')[1].split('Cost of product sales')
    def amounts(s):
        values=[int(Decimal(n)*1000000) for n in re.findall(r'\( (\d+\.\d+) \)',s)]
        check(len(values)==(2 if q1 else 4),'列数')
        return values[::2]
    x=amounts(service);y=amounts(product)
    check(x[0]==int(e['raw_value']) and e['tag']=='CostOfGoodsAndServicesSold','原表服务成本')
    return dict(accession=k,form=task['form'],filing_date=task['filingDate'],accepted=task['acceptanceDateTime'],
        start=e['start_day'],end=e['end_day'],service=x,product=y,combined=[a+b for a,b in zip(x,y)],
        block=digest(blocks[0]),statement=digest(section.encode()),source=ref,unit='USD',eligible=False)
def run():
    guard(OUT,3<<30)
    check(sha(SOURCE)=='d69dc89f1ad4ab7c0b01a42c983d15c7745fbf9870637ff1601238f711ef0b93' and
          sha(PACK)=='18a5b2cf21419c0fe942eeedfc02185658d88d8d9a8eb18a8988df4f1c63dad5','依据')
    v=read(SOURCE);cfg=read(SCOPE);rows=read(BIND)['rows'];review={};modes=Counter()
    check(all(sha(Path(k))==h for k,h in v['inputs'].items()) and rows.keys()==v['details'].keys(),'文件')
    for k,r in rows.items():
        path=PARTS/(k+'.json');check(sha(path)==v['details'][k],'逐件记录')
        review[k]=filing(k,read(path),r);modes.update(review[k]['modes'])
    check(sum(modes.values())==v['counts']['members']==6803,'总数')
    changes=[];indices=set();final=read(FINAL)
    for pos,u in enumerate(cfg['uses']):
        def in_scope(indices):return sorted({cfg['events'][i]['acc'] for i in indices if cfg['events'][i]['acc'] in review})
        ids=[u['origin']]+u['latest'];x=v['uses'][pos]
        check(x['key']==u['key'] and x['ends']==in_scope(ids) and x['all_refs']==in_scope([j[0] for j in u['positions']]) and
            x['changed']==(u['state']=='CHANGE'),'引用')
        if x['changed'] and x['all_refs']:changes.append(dict(key=x['key'],events=ids));indices.update(ids)
    check(len(changes)==6 and indices=={486,487,489,490},'影响')
    claims={str(i):primary(i,cfg,final) for i in indices}
    for i,j in [('486','489'),('487','490')]:
        for name in ['service','product','combined']:
            a=claims[i][name];b=claims[j][name];check(a[0]+b[0]==b[1],'半年金额')
    check(equality(b'a.\r\nb',b'a.\nb') and not equality(b'a.\r\nb',b'a.\nc') and not equality(b'10.9',b'15.0'),'反例')
    result=dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),source=sha(SOURCE),review=review,
        counts=dict(modes),changes=changes,claims=claims,eligible=False,applied=0,
        limits=['申报声明数量差异及在线压缩包长度差异仍待核。两种 SEC 封装为同源。','服务成本与商品成本分列。结构化值只对应服务成本，不能直接认作全部销售成本。原始与修订金额独立留存，供应商实际可用时间未证。'])
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,result),modes,len(changes),flush=True)
    check(read(PROOF)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
