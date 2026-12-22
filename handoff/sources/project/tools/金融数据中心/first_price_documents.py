"""Bounded, resumable retrieval of the SEC certificates and event filings for priority cases."""
import argparse, os, re, time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from collections import Counter
from center import M, V, now, guard, check, external_output_lock, sha, read
from sec_snapshot import HEADERS
from governance import WORK, PLAN, RULE
from first_price_filings import REPORT, POLICY as BASE
from symbol_filings import accepted, path, fetch, RAW
from issuer_basis import public
from event_tape import ROOT
from evidence import save_new

SCRIPT = Path(__file__)
OUT = WORK/'首日主体原件'/sha(SCRIPT)[:16]
URL = 'https://www.sec.gov/Archives/edgar/data/'
POLICY = dict(BASE,
    目标='对两种独立正量线索、未见同码其他区间、未有交易所新增联合结论的全部案例查交易所认证和公司报告。',
    范围='36 个观察点的所有 CERT 主件、8-K、6-K 及其修订整套申报。分申报主体与申报号去重，保留类股与多个观察点。',
    判断规则='逐件复查来源 URL、原件摘要、索引、字节及封装。不用认证日、注册生效日推算交易日。',
    失败恢复='默认离线；仅明确数量单路取件。拒绝、限流、指示稍后重试均停止。网关失败留存异常、不盲重跑，连续三次停止。临时件先排查。')

def target(row):
    if row['form']!='CERT':
        f=path(row)
        return f,URL+str(f.relative_to(RAW))
    rel=str(int(row['cik']))+'/'+row['accessionNumber'].replace('-','')+'/'+row['primaryDocument']
    check(re.fullmatch(r'\d+/\d{18}/[\w.-]+\.pdf',rel),'附件名')
    return ROOT/('SEC-'+rel.replace('/','-')), URL+rel

def large(f, url, row):
    size=row['size']
    check(30000000<=size<=60000000, '整件大小')
    f.parent.mkdir(parents=True,exist_ok=True)
    with urlopen(Request(url,headers=HEADERS),timeout=75) as resp:
        check(resp.status==200 and resp.geturl()==url, '请求')
        data=resp.read(size+1)
    check(len(data)==size and row['accessionNumber'].encode() in data[:512] and b'</SEC-DOCUMENT>' in data[-256:],'整件不符')
    temp=f.with_suffix('.part')
    with temp.open('xb') as fp:
        fp.write(data)
        fp.flush()
        os.fsync(fp.fileno())
    save_new(f.with_suffix('.txt.json'),dict(url=url,at=now(),sha256=sha(temp),bytes=len(data)))
    temp.rename(f)

def verify(f,url,row):
    if row['form']!='CERT':
        return accepted(row)
    meta=f.with_suffix('.json')
    rec=read(meta)
    data=f.read_bytes()
    check(rec['url']==url and sha(f)==rec['sha256'] and rec['path']==str(f) and data.startswith(b'%PDF-')
          and b'%%EOF' in data[-1024:],'认证件')
    return dict(path=str(f),source=sha(meta),digest=rec['sha256'],bytes=len(data))

def scope():
    r=read(REPORT)
    check(sha(REPORT)=='75ddba423a77f11818bf936de786ad2bc7d810f876b12a219fcf60699b682e45' and r['plan']==sha(PLAN),'版本')
    groups={}
    for c in r['records']:
        if c['priority']:
            for k in c['files']:
                if r['tasks'][k]['form'] in ('CERT','8-K','8-K/A','6-K','6-K/A'):
                    groups.setdefault(k,[]).append(c['id'])
    check(len(groups)==92,'文件总数')
    return r['tasks'],groups

def run(limit):
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    tasks,groups=scope()
    cfg=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,source=sha(REPORT),groups=groups,
             helpers={s:sha(SCRIPT.with_name(s+'.py')) for s in ('issuer_basis','filing_history','symbol_filings')},policy=POLICY)
    binding=save_new(OUT/'范围.json',cfg)
    attempted=failures=0
    progress={}
    for k in sorted(groups,key=lambda k:(tasks[k]['form']!='CERT',k)):
        row=tasks[k]
        f,url=target(row)
        if not f.exists():
            if attempted>=limit or list(OUT.glob(k+'-failed-*.json')):
                continue
            guard(f,3<<30)
            check(not f.with_suffix('.part').exists() and not f.with_suffix('.txt.json' if f.suffix=='.txt' else '.json').exists(),'有未收尾件')
            time.sleep(1.1)
            attempted+=1
            try:
                if f.suffix=='.pdf':
                    public(f.name,url)
                elif row['size']>=30000000:
                    large(f,url,row)
                else:
                    fetch(str(f.relative_to(RAW)))
            except Exception as e:
                code=getattr(e,'code',None)
                delay=e.headers.get('Retry-After') if isinstance(e,HTTPError) else None
                save_new(OUT/(k+'-failed-'+str(time.time_ns())+'.json'),dict(binding=binding,key=k,at=now(),status=code,retry=delay,error=type(e).__name__))
                print(k,code,type(e).__name__,flush=True)
                failures+=1
                if code not in (502,503,504) or delay or failures>=3:
                    raise
                continue
        failures=0
        progress[k]=verify(f,url,row)
        if len(progress)%10==0:
            print('已读回',len(progress),flush=True)
    print('完成',len(progress),len(groups),'取件',attempted,Counter(tasks[k]['form'] for k in progress),flush=True)
    for group in ('CERT','EVENT'):
        keys={k for k in groups if (tasks[k]['form']=='CERT')==(group=='CERT')}
        if keys<=progress.keys():
            p=OUT/(group+'.json')
            print(p,save_new(p,dict(binding=binding,docs={k:progress[k] for k in sorted(keys)},eligible=False)),flush=True)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--fetch-limit',type=int,default=0)
    limit=parser.parse_args().fetch_limit
    check(0<=limit<=92,'上限')
    with external_output_lock(M/'机构持仓取证.lock'):
        run(limit)
