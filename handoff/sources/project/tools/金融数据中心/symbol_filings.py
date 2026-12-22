"""Bind filing windows for each observed action, including historical reuse and repeated symbols."""
import json,re,time,zipfile
from argparse import ArgumentParser
from collections import Counter
from datetime import date,timedelta
from pathlib import Path
from urllib.error import URLError,HTTPError
from center import check,guard,sha,read,V,M,now,external_output_lock
from governance import WORK,RULE,PLAN
from symbol_replay import OUT as SERIES,POLICY as BASE
from sec_snapshot import RECEIPT,PACKAGE
from form13_original import RAW
from filing_history import fetch
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'换码原件窗口'/sha(SCRIPT)[:16]
FORMS=('8-K','8-K/A','6-K','6-K/A','25','25/A','25-NSE','25-NSE/A','15-12B','15-12G','8-A12B','8-A12B/A','CERT','CERTNAS','CERTARCA')
FIELDS=('filingDate','reportDate','form','items','fileNumber','primaryDocument','accessionNumber','size','acceptanceDateTime')
POLICY=dict(BASE,
  目标='从原始提交索引逐件取得证券代码变动前后的申报证据。识别历史复用、同一公司多次换码和证券类别。',
  范围='全部 17 对换码候选在公司行动里出现的每个日期。每次从前 30 天至后 14 天，含首尾。官方目录截止后标记未覆盖。表类见范围文件。',
  输入='机构注册号、两份 SEC 参照、公司行动日、已下载的新版 SEC submissions 主记录及附册，原始完整申报。',
  判断规则='CIK 和申报号识别原件。时间窗口只是取证范围，未出现不证明没有变化。附件与主件分开检查。',
  输出='按事件列出全部申报、窗口、目录截止和未覆盖天数。保留源成员行号、原件及摘要。文件主键包括 CIK。',
  核验依据='受影响的每一份申报的目录大小、头部申报号、表单、申报日、主体、接收时间和正文。保留冲突。',
  异常分类='目录缺件、下载失败、字节不符、索引与头部不符、交易主体未确认、窗口跨越目录发布日。',
  失败恢复='与机构持仓取件串行，已下载先读回。拒绝、限流和明确等待指示立即停。个别普通网关故障先保留，三次后停。',
  独立验收='重新读取原申报头与正文，逐申报确认变更前后证券、类别、公司及时间。不因文件下载通过而批准资格。',
  完成条件='每个涉及事件均有来源及覆盖记录。实质事实、时点和同一证券仍须独立核实。')
def freeze():
    p=SERIES/'独立对照.json'
    h=sha(p)
    case=SERIES/'证券参照.json'
    check(h=='fffcc9c67f592e1467372de04dd62a79a3ece0c5438194746e69f5e29cb6efc9' and read(p)['sec']==sha(case),'范围')
    receipt=read(RECEIPT)
    index=PACKAGE.parent/'来源.json'
    check(receipt['source']==sha(index) and sha(PACKAGE)==receipt['digest'] and receipt['crc'],'SEC 原包')
    release=read(index)['release']['modified']
    from email.utils import parsedate_to_datetime
    cutoff=parsedate_to_datetime(release).date()
    windows={}
    tasks={}
    with zipfile.ZipFile(PACKAGE) as z:
        for n,x in sorted(read(case)['by_symbol'].items()):
            cik=x['cik']
            member='CIK'+cik+'.json'
            primary=json.loads(z.read(member))
            check(int(cik)==int(primary['cik']) and x['actions'],'CIK')
            parts={member:primary['filings']['recent']}
            for f in primary['filings']['files']:
                check(f['name'].startswith('CIK'+cik+'-'),'附册')
                part=json.loads(z.read(f['name']))
                check(len(part['form'])==int(f['filingCount']),'附册总数')
                parts[f['name']]=part
            for day in x['actions']:
                t=date.fromisoformat(day)
                a,b=t-timedelta(days=30),t+timedelta(days=14)
                key=n+'-'+day
                found=[]
                for name,entry in parts.items():
                    for i,kind in enumerate(entry['form']):
                        if kind not in FORMS or not a.isoformat()<=entry['filingDate'][i]<=b.isoformat():continue
                        row={k:entry[k][i] for k in FIELDS}
                        acc=row['accessionNumber']
                        check(re.fullmatch(r'\d{10}-\d{2}-\d{6}',acc) and row['size']>0,'申报号')
                        identifier=cik+'-'+acc
                        data=dict(cik=cik,member=name,ordinal=i,**row)
                        check(tasks.setdefault(identifier,data)==data and identifier not in found,'重复')
                        found.append(identifier)
                check(key not in windows,'重复事件')
                windows[key]=dict(start=str(a),stop=str(b),first_unavailable=str(cutoff) if b>=cutoff else None,
                    missing_calendar_days=max(0,(b-cutoff).days+1),issuer=x,files=sorted(found))
    return dict(plan=sha(PLAN),snapshot=V,version=RULE,program=sha(SCRIPT),policy=POLICY,source=h,
       input=sha(RECEIPT),package=receipt['digest'],release=release,forms=list(FORMS),tasks=tasks,windows=windows,
       helper=sha(SCRIPT.with_name('filing_history.py')),eligible=False)

def path(row):
    acc=row['accessionNumber']
    return RAW/str(int(row['cik']))/acc.replace('-','')/(acc+'.txt')
def accepted(row):
    f=path(row)
    m=f.with_suffix('.txt.json')
    meta=read(m)
    check(meta['url']=='https://www.sec.gov/Archives/edgar/data/'+str(f.relative_to(RAW))
        and sha(f)==meta['sha256'] and f.stat().st_size==meta['bytes'],'源文件摘要')
    raw=f.read_bytes()
    head=raw.partition(b'<DOCUMENT>')[0]
    check(row['accessionNumber'].encode() in head and b'</SEC-DOCUMENT>' in raw[-256:],'申报不完整')
    return dict(path=str(f),source=sha(m),digest=meta['sha256'],bytes=meta['bytes'],same_length=meta['bytes']==row['size'])
def run(limit):
    guard(OUT,3<<30)
    check(limit>=0,'请求上限')
    OUT.mkdir(exist_ok=True,parents=True)
    cfg=freeze()
    binding=save_new(OUT/'范围.json',cfg)
    rows=cfg['tasks']
    check(len(cfg['windows'])==18,'事件总数')
    progress={}
    failures=0
    attempted=0
    for k,row in sorted(rows.items()):
        f=path(row)
        if not f.exists():
            if attempted>=limit:continue
            check(2000<row['size']<30000000 and not f.with_suffix('.part').exists() and not f.with_suffix('.txt.json').exists(),'长度或断点')
            guard(f,3<<30)
            attempted+=1
            time.sleep(.85)
            try:
                fetch(str(f.relative_to(RAW)))
            except (URLError,TimeoutError,ConnectionError,ValueError) as e:
                status=getattr(e,'code',None)
                delay=e.headers.get('Retry-After') if isinstance(e,HTTPError) else None
                save_new(OUT/(k+'-failed-'+str(time.time_ns())+'.json'),dict(at=now(),task=k,source=binding,status=status,
                      retry=delay,error=type(e).__name__))
                failures+=1
                print(k,status,type(e).__name__,flush=True)
                if status not in (502,503,504) or delay or failures>=3:raise
                continue
        progress[k]=accepted(row)
        if attempted and len(progress)%20==0:print('已回读',len(progress),flush=True)
    check(sha(SCRIPT)==cfg['program'] and sha(OUT/'范围.json')==binding,'绑定')
    print(len(cfg['windows']),len(rows),len(progress),Counter(r['form'] for r in rows.values()),failures,flush=True)
    if len(progress)==len(rows):
        out=OUT/'原件清单.json'
        print(out,save_new(out,dict(binding=binding,docs=progress,eligible=False)),
              Counter(o['same_length'] for o in progress.values()),flush=True)
if __name__=='__main__':
    p=ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    args=p.parse_args()
    with external_output_lock(M/'换码取证.lock'):
        if args.fetch_limit:
            with external_output_lock(M/'机构持仓取证.lock'):run(args.fetch_limit)
        else:run(0)
