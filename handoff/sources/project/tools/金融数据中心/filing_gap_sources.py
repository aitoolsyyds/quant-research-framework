"""Recover the complete supporting filing sets for the five non-symbol archive discrepancies."""
import argparse,zipfile,json,re,time,hashlib,os
from pathlib import Path
from collections import Counter
from urllib.request import urlopen,Request
from center import V,M,guard,read,sha,external_output_lock,check,now
from governance import WORK,RULE,PLAN
from evidence import save_new
from filing_archive_map import PRIOR,onezip,PROOF as MAP,POLICY as BASE
from filing_shift_sources import SF,PACKAGE,RECEIPT,path,RAW
from filing_actual_check import PROOF as ACTUAL
SCRIPT=Path(__file__)
OUT=WORK/'五项历史财报差异原件'/sha(SCRIPT)[:16]
SCOPE=OUT/'范围.json'
FILES=OUT/'原件.json'
POLICY=dict(BASE,目标='逐份核对两项缺键和三项历史试算输入变动，追查原报、变更、版本、披露时间及主体关系。',
 范围='原包复验中全部五项非改名例外。CASY 两份同期间申报，SPDC 季报和延迟通知，DXLG 季报，DLHC 财年内全部定期与迟报表单，MRVL 六七月注册修订和最终招股书以及新旧主体各自的交易完成公告。',
 判断规则='现行主档只定位线索。旧主体通过对应交易文件另验。按申报头、提交索引、正文及表格版本分离。索引缺主件名、时间不明、申报期间不同或旧版封装差异保留。',
 失败恢复='按申报号核对原件及其摘要。失败回执和残件保留，失败停止，未取项可独立继续。遇限流或拒绝先排查，不绕过。',
 独立验收='独立重读申报头、主体与表单，核对表内单位和期间。保留历史值及更新值，不根据最新数据或金额相等推断当时可用性。')
def want(t,b,j,r):
    form=b['form'][j]
    d=b['filingDate'][j]
    p=b['reportDate'][j]
    if t=='MRVL_OLD' and form in ('S-1','S-1/A','424B4') and '2000-06-01'<=d<'2000-08-01':return True
    if t.startswith('MRVL'):return form=='8-K' and p=='2021-04-20'
    if not form.startswith(('10-','NT 10')):return False
    if t=='DLHC':return '2002-12-01'<=p<=r['reportperiod']
    return p[:7]==r['reportperiod'][:7] or d==r['date']
def scope():
    f=PRIOR/'差异逐键.json'
    check(sha(MAP)=='3f86bdbf7ceec36252cb38be667a6bb6330df832e583299a0053067a47ca1a2a' and
       sha(ACTUAL)=='71210a7cf75a631d9be115e6521709915af442e2faf279c12fe18b6b969d3c24' and
       read(MAP)['prior']==sha(PRIOR/'归档核对.json') and sha(f)==read(PRIOR/'归档核对.json')['refs'][f.name],'旧输入')
    rows=[r for r in read(f) if r['category']!='SYMBOL']
    cases={r['ticker']:r for r in rows}
    check(len(rows)==len(cases)==5 and {int(k) for k,v in read(MAP)['diff'].items() if v['state']!='SYMBOL'}==
          {r['ordinal'] for r in rows},'范围')
    for side,ref in read(MAP)['masters'].items():
        for n,r in enumerate(onezip(ref)):
            if r['ticker'] in cases and r['table']=='fundamentals':
                c=cases[r['ticker']]
                check(c['security_id']=='SHARADAR:'+r['permaticker'] and side not in c,'身份')
                c[side]=[n,r['name'],r['secfilings']]
    ids={}
    for t,r in cases.items():
        links={r[s][2] for s in ('base','additional','snapshot')}
        check(len(links)==1,'主档')
        ids[t]=re.search(r'CIK=(\d{10})$',links.pop())[1]
    ids['MRVL_OLD']='0001058057'
    tasks={};names={}
    check(sha(PACKAGE)==read(RECEIPT)['digest'],'SEC 索引')
    with zipfile.ZipFile(PACKAGE) as z:
        for t,cik in ids.items():
            m='CIK'+cik+'.json'
            doc=json.loads(z.read(m))
            check(int(doc['cik'])==int(cik),'CIK')
            names[t]=dict(current=doc['name'],former=doc['formerNames'])
            for member in [m]+[p['name'] for p in doc['filings']['files']]:
                b=doc['filings']['recent'] if m==member else json.loads(z.read(member))
                for j,k in enumerate(b['accessionNumber']):
                    if not want(t,b,j,cases[t.split('_')[0]]):continue
                    check(k not in tasks and re.fullmatch(r'\d{10}-\d\d-\d{6}',k),'申报号')
                    tasks[k]=dict(entity=t,cik=cik,member=member,ordinal=j,**{f:b[f][j] for f in SF})
    check(Counter(x['entity'] for x in tasks.values())==dict(SPDC=2,CASY=2,DLHC=8,DXLG=1,MRVL=1,MRVL_OLD=8),'表单范围')
    return dict(program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,source=sha(MAP),actual=sha(ACTUAL),
        policy=POLICY,archive=sha(PACKAGE),index=sha(RECEIPT),names=names,cases=cases,tasks=tasks,eligible=False)
def envelope(data,row):
    start=re.search(rb'<(SEC|IMS)-DOCUMENT>',data[:2048])
    check(start and data.rstrip().endswith(b'</'+start.group(1)+b'-DOCUMENT>') and
          row['accessionNumber'].encode() in data.partition(b'<DOCUMENT>')[0] and len(data)==row['size'],'封装 '+row['accessionNumber'])
    return start.group(1).decode()
def take(row,binding,limit):
    f=path(row);m=f.with_suffix('.txt.json');piece=f.with_suffix('.part')
    n=row['size'];url='https://www.sec.gov/Archives/edgar/data/'+str(f.relative_to(RAW))
    check(0<n<12000000 and not piece.exists(),'断点或长度')
    if not f.exists():
        check(limit and not m.exists(),'已有元数据')
        guard(f,4<<30)
        f.parent.mkdir(exist_ok=True,parents=True)
        time.sleep(1.1)
        with urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=55) as resp:
            check(resp.status==200 and resp.geturl()==url,'响应')
            b=resp.read(n+1)
            envelope(b,row)
            length=resp.headers.get('Content-Length')
            check(not length or int(length)==n,'响应长度')
        guard(f,4<<30)
        with piece.open('xb') as w:
            w.write(b);w.flush();os.fsync(w.fileno())
        digest=hashlib.sha256(b).hexdigest()
        check(sha(piece)==digest and not f.exists(),'校验')
        save_new(m,dict(at=now(),sha256=digest,bytes=n,url=url,length=length,binding=binding,program=sha(SCRIPT)))
        piece.rename(f)
    meta=read(m)
    check(meta['url']==url and meta['bytes']==n and meta['sha256']==sha(f),'存档')
    return dict(path=str(f),digest=sha(f),source=sha(m),bytes=n,envelope=envelope(f.read_bytes(),row))
def run(limit):
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    cfg=scope();binding=save_new(SCOPE,cfg)
    files={}
    for k,row in sorted(cfg['tasks'].items(),key=lambda kv:('SPDC DXLG CASY DLHC MRVL MRVL_OLD'.split().index(kv[1]['entity']),kv[0])):
        if not path(row).exists():
            if not limit or list(OUT.glob(k+'-failed-*.json')):continue
            limit-=1
        try:files[k]=take(row,binding,True)
        except Exception as e:
            save_new(OUT/(k+'-failed-'+str(time.time_ns())+'.json'),dict(at=now(),key=k,binding=binding,kind=type(e).__name__,
                code=getattr(e,'code',None),delay=getattr(e,'headers',{}).get('Retry-After'),message=str(e)[:170]))
            raise
        print(k,files[k]['envelope'],len(files),flush=True)
    if files.keys()==cfg['tasks'].keys():
        r=dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),binding=binding,files=files,eligible=False)
        print(save_new(FILES,r));check(read(FILES)==r,'原件回读')
    print('checked',len(files),'pending',len(cfg['tasks'])-len(files))
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0,choices=range(23))
    with external_output_lock(M/'机构持仓取证.lock'):run(p.parse_args().fetch_limit)
