"""Isolate 13F submissions too large for the old reader. Attach only under the original lock."""
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from urllib.request import urlopen,Request
from urllib.error import HTTPError
from hashlib import sha256
import argparse,os,time,re
from center import M,V,guard,sha,read,now,check,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import save_new
from form13_direct import OUT as DIRECT,raw_path,inspect,DAY,RAW
from form13_original import parse
from form13_overlaps import numbers
from form13_positions import source
from form13_sizes import OUT as SIZES,POLICY as BASE,job

SCRIPT=Path(__file__)
OUT=WORK/'持仓超长原件'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='只补查旧读取上限无法容纳且已有失败记录的唯一申报。不改变在运行的任务或既有证据。',
 判断规则='逐件使用 SEC 索引的正整数大小，按块读取，检查实际长度、响应长度、结尾、头部、时间及 XML。文件过长或过短均拒绝。',
 输出='独立暂存文件、下载证明、申报交叉回执。主任务停稳取得同一把锁后才能接入已有目录。',
 失败恢复='原失败和未完件保留。临时件不作完整件。服务器拒绝或限流即停止，不能替换为镜像。接入时先核旧件并拒绝冲突。',
 独立验收='独立按原始标签计数、汇总，与 XML 解析和索引对照。加入后另用全管理人原件核对及并存差异回查。')
def validate(data,j,expected):
    check(len(data)==expected and data.rstrip().endswith(b'</SEC-DOCUMENT>') and
        b'Request Rate Threshold' not in data and b'Undeclared Automated Tool' not in data,'SEC size or content')
    facts,items=parse(data)
    local=datetime.fromisoformat(j['stamp']).astimezone(ZoneInfo('America/New_York'))
    key=dict(cik=j['cik'],accession=j['accession'],form=j['form'],filed=j['filed'].replace('-',''),
             period=DAY.replace('-',''),accepted_raw=local.strftime('%Y%m%d%H%M%S'))
    check(all(facts[k]==v for k,v in key.items()),'header')
    head,main,table=data.split(b'<XML>')
    table=table.split(b'</XML>')[0]
    a=numbers(table,b'value')
    b=numbers(table,b'sshPrnamt')
    check(len(a)==len(b)==facts['actual_rows'] and sum(a)==facts['actual_value'] and
      sum(b)==facts['actual_qty'] and numbers(main,b'tableValueTotal')==[facts['stated_value']] and
      numbers(main,b'tableEntryTotal')==[facts['stated_rows']],'totals')
    return facts
def receive(p,url,n,j):
    t=p.with_suffix('.partial-'+str(time.time_ns()))
    guard(t,4*n+(2<<30))
    time.sleep(1.25)
    req=Request(url,headers={'User-Agent':'Quant research contact contact.invalid','Accept-Encoding':'identity'})
    h=sha256()
    with urlopen(req,timeout=100) as r:
        check(r.status==200 and r.geturl()==url and not r.headers.get('Retry-After'),'SEC response')
        length=r.headers.get('Content-Length')
        check(length is None or int(length)==n,'length differs from index')
        with t.open('xb') as f:
            while chunk:=r.read(1<<20):
                check(f.tell()+len(chunk)<=n,'excess bytes')
                f.write(chunk)
                h.update(chunk)
            f.flush()
            os.fsync(f.fileno())
        check(t.stat().st_size==n and sha(t)==h.hexdigest(),'truncated response')
    validate(t.read_bytes(),j,n)
    guard(t)
    check(not p.exists(),'concurrent writer')
    meta=dict(url=url,at=now(),bytes=n,sha256=h.hexdigest(),length=length,program=sha(SCRIPT))
    save_new(p.with_suffix('.json'),meta)
    t.rename(p)

def stage(j,index,record,network,attach):
    key=job(j)
    folder=OUT/key
    n=record['bytes']
    dest=raw_path(j)
    meta=dest.with_suffix('.txt.json')
    url='https://www.sec.gov/Archives/edgar/data/'+str(dest.relative_to(RAW))
    failure=sorted(DIRECT.glob(key+'-failed-*.json'))
    if not failure:
        print(key,'no prior failure, untouched')
        return
    check(all(read(p)['manifest']==index['manifest'] and read(p)['detail']=='SEC response' and
              read(p)['http'] is None and not read(p)['retry_after'] for p in failure),'check service conditions')
    check(n>=30000000 and j['owners']==1 and j['source']=='ARCHIVE','scope')
    guard(folder,4<<30)
    folder.mkdir(parents=True,exist_ok=True)
    p=folder/'原件.txt'
    local=folder/'原件.json'
    spec=folder/'范围.json'
    binding=save_new(spec,dict(plan=sha(PLAN),program=sha(SCRIPT),snapshot=V,version=RULE,job=j,policy=POLICY,
        index=sha(SIZES/'索引长度.json'),source=index['manifest'],initial_failure=sha(failure[0])))
    if not (p.exists() or dest.exists()) and local.exists():
        hits=[t for t in folder.glob('原件.partial-*') if sha(t)==read(local)['sha256']]
        check(len(hits)==1,'review staged evidence')
        hits[0].rename(p)
    if not (dest.exists() or p.exists()):
        if not network:
            print(key,'needs isolated retrieval')
            return
        check(not list(folder.glob('发生异常*')) and not source(j).exists() and not meta.exists(),'prior outcome')
        try:receive(p,url,n,j)
        except Exception as e:
            save_new(folder/('发生异常-'+str(time.time_ns())+'.json'),dict(error=type(e).__name__,
                status=getattr(e,'code',None),retry=e.headers.get('Retry-After') if isinstance(e,HTTPError) else None,
                reason=str(e)[:150] if isinstance(e,ValueError) else None,at=now(),binding=binding))
            raise
    current=dest if dest.exists() else p
    obj=read(local)
    check(obj['url']==url and obj['bytes']==n and sha(current)==obj['sha256'] and obj['program']==sha(SCRIPT),'integrity')
    facts=validate(current.read_bytes(),j,n)
    rec=folder/'核对.json'
    h=save_new(rec,dict(binding=binding,source=sha(local),raw=sha(current),bytes=n,facts=facts,eligible=False))
    if attach:
        guard(dest,2<<30)
        dest.parent.mkdir(exist_ok=True,parents=True)
        if not dest.exists():
            check(not source(j).exists() and not dest.with_suffix('.part').exists(),'in progress')
            save_new(meta,obj)
            check(sha(p)==obj['sha256'] and not dest.exists(),'drift')
            p.rename(dest)
        check(sha(meta)==sha(local),'metadata')
        info=inspect(j,dest)
        check(info['facts']==facts and info['raw']==obj['sha256'],'independent read')
        receipt=source(j)
        if not receipt.exists():
            save_new(receipt,dict(manifest=index['manifest'],job=j,result=info,large_review=h,usage_approved=False))
        check(read(receipt)['job']==j and read(receipt)['manifest']==index['manifest'] and read(receipt)['result']==info,'active result')
    print(key,n,h,facts['actual_rows'],facts['stated_rows'],facts['stated_value']==facts['actual_value'],
          'attached' if source(j).exists() else 'isolated',flush=True)

def run(network,attach):
    guard(OUT,4<<30)
    p=SIZES/'索引长度.json'
    index=read(p)
    manifest=DIRECT/'申报目标.json'
    check(index['program']==sha(SCRIPT.with_name('form13_sizes.py')) and index['plan']==sha(PLAN)
        and index['manifest']==sha(manifest) and index['snapshot']==V,'target mismatch')
    # Re-read the source ZIP entry independently before any network request.
    from form13_times import archive,verify_package
    import zipfile,json
    check(index['archive']==verify_package()['digest'],'frozen SEC package')
    with zipfile.ZipFile(archive) as z:
        for j in read(manifest)['tasks']:
            info=index['items'][job(j)]
            if info['range']!='LARGE':continue
            src=json.loads(z.read(info['member']))
            r=src['filings']['recent'] if 'filings' in src else src
            i=r['accessionNumber'].index(j['accession'])
            check(i==info['ordinal'] and r['size'][i]==info['bytes'] and r['reportDate'][i]==DAY,'SEC row changed')
            stage(j,index,info,network,attach)
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    mode=parser.add_mutually_exclusive_group()
    mode.add_argument('--stage',action='store_true')
    mode.add_argument('--attach',action='store_true')
    a=parser.parse_args()
    with external_output_lock(M/'持仓超长.lock'):
        if a.attach:
            with external_output_lock(M/'机构持仓取证.lock'):run(False,True)
        else:run(a.stage,False)
