"""Read original SEC/IMS submissions, including the legacy privacy-enhanced outer envelope."""
from filing_gap_sources import (SCOPE,OUT,FILES,scope,SCRIPT as FIRST,RAW,M,V,PLAN,RULE,guard,check,read,now,
    sha,external_output_lock,save_new,path,Path,Request,urlopen,hashlib,time,os,re,argparse,POLICY as BASE)
SCRIPT=Path(__file__)
PROOF=OUT/('封装复验-'+sha(SCRIPT)[:16]+'.json')
POLICY=dict(BASE,判断规则='分别验证 SEC、IMS 及边界完整的历史 PEM 外层，核申报号、长度、正文与附件闭合。只验证封装结构，不主张密码学签名有效。')
START=b'-----BEGIN PRIVACY-ENHANCED MESSAGE-----'
END=b'-----END PRIVACY-ENHANCED MESSAGE-----'
PIN={'0000813298-98-000021':'0ba1527efcf1a7a7d58ce8ecf2e334d705e31e26f259de8e7220b09362c9fc19',
 '0000891618-00-003536':'d4f8b3ca29411755b1787739ec3f513b2237ec5c6257c742730c108346fed085',
 '0000910066-94-000008':'25a9511574910c9af80d0a80aed88c7b80cd43b574e799cafbe6c1787a3272c5',
 '0000950123-03-014068':'8c5d9aa067bb8de8672c731475310a6e69fde73593a9a9fbf47bed3c3cb79155'}
def parse(b,k):
    content=b.rstrip()
    wrapped=content.startswith(START+b'\n')
    if wrapped:
        check(content.endswith(b'\n'+END) and content.count(START)==content.count(END)==1,'外层')
        content=content[:-len(END)].rstrip()
    i=re.search(rb'(?m)^<(SEC|IMS)-DOCUMENT>',content[:2048])
    check(i and (wrapped or i.start()==0),'起始')
    tag=i.group(1)
    head=content[:content.find(b'<DOCUMENT>')]
    check(content.endswith(b'</DOCUMENT>\n</'+tag+b'-DOCUMENT>') and content.count(b'</'+tag+b'-DOCUMENT>')==1
          and content.count(b'<DOCUMENT>')==content.count(b'</DOCUMENT>')>0 and
          re.search(rb'(?m)^ACCESSION NUMBER:\s*'+re.escape(k.encode())+rb'\s*$',head),'申报号或封装 '+k)
    return ('PEM+' if wrapped else '')+tag.decode()
def valid(row,b):
    check(row['size']==len(b),'长度')
    return parse(b,row['accessionNumber'])
def obtain(row,key):
    k=row['accessionNumber'];f=path(row);guard(f,4<<30)
    meta=f.with_suffix('.txt.json');probe=OUT/(k+'.probe')
    piece=f.with_suffix('.part')
    n=row['size'];url='https://www.sec.gov/Archives/edgar/data/'+str(f.relative_to(RAW))
    check(not piece.exists() and 0<n<12000000,'残件或大小')
    if not f.exists():
        f.parent.mkdir(parents=True,exist_ok=True)
        if probe.exists():
            check(k in PIN and sha(probe)==PIN[k],'诊断件')
            b=probe.read_bytes();length=n if k=='0000910066-94-000008' else None
            candidate=probe
        else:
            check(not meta.exists(),'缺件')
            time.sleep(1.1)
            with urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=55) as resp:
                check(resp.status==200 and resp.geturl()==url,'响应')
                b=resp.read(n+1);length=resp.headers.get('Content-Length')
                check(not length or int(length)==n,'长度')
            valid(row,b)
            with piece.open('xb') as w:
                w.write(b);w.flush();os.fsync(w.fileno())
            candidate=piece
        valid(row,b)
        guard(f,4<<30)
        digest=hashlib.sha256(b).hexdigest()
        check(sha(candidate)==digest and not f.exists(),'原件摘要')
        if not meta.exists():
            save_new(meta,dict(at=now(),at_role='archive_verification',sha256=digest,bytes=n,url=url,length=length,
                binding=key,program=sha(SCRIPT),from_probe=candidate==probe))
        check(read(meta)['sha256']==digest,'恢复冲突')
        candidate.rename(f)
    m=read(meta)
    check(m['sha256']==sha(f) and m['bytes']==n and m['url']==url and m['binding']==key,'原件校验')
    return dict(path=str(f),digest=sha(f),source=sha(meta),bytes=n,envelope=valid(row,f.read_bytes()))
def run(limit):
    guard(OUT,4<<30);key=sha(SCOPE)
    check(key=='51bb4cfadf0d8f9535b6e7301b771000ba2741818009cc22b76c805b966e232e' and read(SCOPE)==scope(),'取件计划')
    failure,=OUT.glob('0000813298-98-000021-failed-*.json')
    check(read(failure)['message']=='封装 0000813298-98-000021' and read(failure)['binding']==key,'原错误')
    tasks=read(SCOPE)['tasks'];files={};tests=0
    for k,row in sorted(tasks.items(),key=lambda x:(x[0] not in PIN,x[0])):
        if not path(row).exists() and not (OUT/(k+'.probe')).exists():
            if not limit or list(OUT.glob(k+'-resume-failed-*')):continue
            limit-=1
        try:r=obtain(row,key)
        except Exception as e:
            save_new(OUT/(k+'-resume-failed-'+str(time.time_ns())+'.json'),dict(at=now(),key=k,binding=key,kind=type(e).__name__,
                code=getattr(e,'code',None),delay=getattr(e,'headers',{}).get('Retry-After'),message=str(e)[:180]))
            raise
        files[k]=r
        b=path(row).read_bytes()
        for bad,acc in [(b.rstrip()[:-1],k),(b+b'x',k),(b,'0000000000-00-000000'),(b.replace(b'</DOCUMENT>',b'</DOCUMENX>',1),k)]:
            try:parse(bad,acc)
            except ValueError:tests+=1
            else:raise ValueError('未拒绝异常')
        print(k,r['envelope'],len(files),flush=True)
    if files.keys()==tasks.keys():
        result=dict(binding=key,files=files,tests=tests,source=sha(FIRST),failure=sha(failure),policy=POLICY,
            plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),version=RULE,eligible=False)
        print(save_new(PROOF,result));check(read(PROOF)==result,'读回')
    print('verified',len(files),'pending',len(tasks)-len(files),tests)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0,choices=range(23))
    with external_output_lock(M/'机构持仓取证.lock'):run(p.parse_args().fetch_limit)
