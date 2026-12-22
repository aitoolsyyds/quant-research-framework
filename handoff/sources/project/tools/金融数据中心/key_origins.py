"""Reconstruct every outstanding Q02 record and its exact position in each frozen ZIP."""
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
import csv, io, json, sqlite3, sys

from center import M, V, check, guard, read, sha, external_output_lock
from governance import WORK, PLAN, RULE, QUEUE, FIELDS, SNAP, DB
from evidence import acquisition, save_new
from normalize import connect
import key_audit

SCRIPT=Path(__file__)
ROOT=WORK/'主键与引用'/sha(Path(key_audit.__file__))[:16]
FIRST=ROOT/'主键回读.json'
OUT=WORK/'未解主键原始行'/sha(SCRIPT)[:16]
TABLES=('metrics','sp500','actions','holdings_ticker','holdings')
POLICY=dict(key_audit.POLICY,目标='从原始压缩包逐行核对 Q02 全部未解项目，建立可以反查原件行号的稀疏索引。',
 范围='原 60 个分区，按所有记录对账，索引中只存缺失引用或主键占位的原行号和完整主键。',
 输入='同一快照 D002 原件、五表 ZIP、冻结主键和初始 Q02 回执。',
 输出='分区异常并集、三类触发行数、交叠数、缺失代码及其精确原行号。行号按 CSV 数据记录从 1 开始。',
 判断规则='1 主代码未出现在四类证券主档，2 非空且非 N/A 的对方代码未见，4 主键中出现 N/A。按位或合并。机构另验，不把 NA 当作空白。',
 独立验收='逐分区比对上次检查的每个缺口及计数，下一步从标准分区独立重构并按完整主键双向核对。',
 完成条件='覆盖所有冻结分区，计数一致，保留缺证与占位交叠。不能替代原任务的验收。')

def binding():
    initial=read(FIRST)
    check(sha(FIRST)=='dc0e09271a8b37f5c7d93df60f95506849c1dd69e1f644114197fe3102d6cfc5'
          and initial['plan']==sha(PLAN) and initial['snapshot']==V and initial['version']==RULE
          and all(sha(Path(k))==v for k,v in initial['references'].items()),'初始回执')
    check(all(sha(f)==read(PLAN)['artifacts'][f.name] for f in (QUEUE,FIELDS)),'任务来源')
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        units=db.execute("select id,state,spec,evidence from work_units where version=? and parent='Q02'",(RULE,)).fetchall()
    check({k:s for k,s,_,_ in units}==initial['states'] and len(units)==255,'主键队列变化')
    jobs={}
    digests=read(ROOT/'分区清单.json')['files']
    for k,state,spec,ev in units:
        if state!='PARTIAL': continue
        job=json.loads(spec)
        check(json.loads(ev)==dict(path=str(FIRST),sha256=sha(FIRST)) and job['dataset'] in TABLES,'责任范围')
        p=ROOT/(k+'.json')
        check(sha(p)==digests[p.name] and read(p)['binding']['input']==job['expected_sha256'],'子回执')
        jobs[k]=job
    check(len(jobs)==60 and len(POLICY)==16,'待核分区变化')
    sources=acquisition()['tables']
    return dict(script=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),rule=POLICY,inventory=sha(SNAP),
                initial=sha(FIRST),jobs=jobs,raw={t:sources[t]['sha256'] for t in (*TABLES,'tickers')},eligible=False)

def records(t,cfg):
    item=read(SNAP)[t]
    p=Path(item['path'])
    check(sha(p)==cfg['raw'][t],'原始包 '+t)
    with ZipFile(p) as z:
        member,=z.namelist()
        with z.open(member) as f:
            reader=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)
            check(next(reader)==item['fields'],'字段')
            yield from reader
    check(sha(p)==cfg['raw'][t],'读取中版本变动')

def masters(cfg):
    domains={}
    for role,_,ticker,*_ in records('tickers',cfg):
        domains.setdefault(role,set()).add(ticker)
    people=domains.pop('holdings_investor')
    check(set(domains)=={'stocks','funds','fundamentals','insiders'},'证券主档类型')
    names=set.union(*domains.values())
    check('NA' in names and 'N/A' not in names,'文字代码')
    return names,people

def scan(t,cfg,folder,names,people):
    item=read(SNAP)[t]
    fields=item['fields']
    key=item['pk']
    ix=[fields.index(k) for k in key]
    ti,di=fields.index('ticker'),fields.index('date')
    ci=fields.index('contraticker') if 'contraticker' in fields else None
    jobs={Path(j['input']).parent.name:k for k,j in cfg['jobs'].items() if j['dataset']==t}
    year=t not in ('metrics','sp500')
    check(len(jobs)==sum(j['dataset']==t for j in cfg['jobs'].values()),'分区冲突')
    by_year={k[5:] if year else 'all':(ident,Counter(),Counter(),Counter()) for k,ident in jobs.items()}
    tmp=folder/'原件.csv'
    count=0
    with tmp.open('x',newline='') as stream:
        writer=csv.writer(stream)
        writer.writerow(['original_row','reason_mask',*key])
        width=len(fields)
        for i,row in enumerate(records(t,cfg),1):
            if len(row)!=width: raise ValueError('列数异常')
            if t=='holdings' and row[1] not in people: raise ValueError('机构主档')
            y=row[di][:4] if year else 'all'
            ident,counts,left,right=by_year[y]
            code=row[ti]
            code2=row[ci] if ci is not None else None
            mask=0
            if code not in names:
                mask=1
                left[code]+=1
            if code2 not in (None,'','N/A') and code2 not in names:
                mask|=2
                right[code2]+=1
            if 'N/A' in row and any(row[j]=='N/A' for j in ix): mask|=4
            counts[mask]+=1
            if mask:
                writer.writerow([i,mask,*[row[j] for j in ix]])
                count+=1
    summary={}
    for ident,counts,left,right in by_year.values():
        old=read(ROOT/(ident+'.json'))
        check(old['rows']==sum(counts.values()) and old['marker']==sum(n for k,n in counts.items() if k&4)
              and dict(left)==dict(old['refs']['ticker']['missing']) and
              dict(right)==dict(old['refs'].get('contraticker',{}).get('missing',[]))
              and not old['duplicate_excess'] and not old['empty'],'原包差异 '+ident)
        summary[ident]=dict(rows=old['rows'],indexed=old['rows']-counts[0],masks={str(k):v for k,v in counts.items()})
    path=folder/'原始位置.parquet'
    with connect() as db:
        db.execute("""copy (select original_row::bigint original_row,reason_mask::int reason_mask,* exclude(original_row,reason_mask)
         from read_csv(?,header=true,all_varchar=true,nullstr='__never_null_key__',strict_mode=true)
         order by original_row) to ? (format parquet,compression zstd)""",[str(tmp),str(path)])
        values=db.execute('select count(*),count(distinct original_row),count(distinct row('+','.join(key)+')) from read_parquet(?)',[str(path)]).fetchall()
        check(values==[(count,)*3],'行号和主键唯一')
    tmp.unlink()
    return dict(rows=i,indexed=count,parts=summary,file=sha(path))

def run(tables):
    guard(OUT,6<<30)
    cfg=binding()
    OUT.mkdir(exist_ok=True,parents=True)
    mark=save_new(OUT/'任务.json',cfg)
    names,people=masters(cfg)
    for t in tables:
        check(t in TABLES,'任务')
        f=OUT/t
        guard(f,5<<30)
        if not f.exists():
            with TemporaryDirectory(dir=OUT) as tmp:
                folder=Path(tmp)
                result=scan(t,cfg,folder,names,people)
                save_new(folder/'范围.json',dict(binding=mark,table=t,eligible=False,**result))
                folder.rename(f)
        v=read(f/'范围.json')
        check(v['binding']==mark and v['file']==sha(f/'原始位置.parquet') and v['table']==t,'版本')
        print(t,v['rows'],v['indexed'],len(v['parts']),sha(f/'范围.json'),flush=True)

if __name__=='__main__':
    with external_output_lock(M/'主键缺口原包.lock'):
        run(sys.argv[1:] or TABLES)
