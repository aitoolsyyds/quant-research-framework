"""Verify the full series boundaries using replayed columnar data and change keys."""
from pathlib import Path
from center import M,V,sha,check,guard,read,external_output_lock
from evidence import save_new
from governance import PLAN,WORK,RULE,SNAP
from normalize import connect,quote
from asof_evidence import open_archive,archives
from opening_archives import OUT as RAW,TABLES,POLICY as BASE,H
SCRIPT=Path(__file__)
OUT=WORK/'报价首日回放'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='独立验证每份报价版本首行索引与可回放性。用全量 SQL 聚合回放非空和空字段。',
    判断规则='按最小日期取整个列表，首日各字段不拆开。各代码原始字符串、首日日期、首行内容、末日及实际行数必须逐项相同。',
    输出='每个版本签名与逐项核对计数。原件重复时计入归档定位，不重复计入相同版本。')
def run():
    guard(OUT,5<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    idx=RAW/'首日原件.json'
    meta=read(idx)
    cfg=read(RAW/'范围.json')
    check(meta['binding']==sha(RAW/'范围.json') and cfg['program']==sha(SCRIPT.with_name('opening_archives.py')) and cfg['snapshot']==V
         and cfg['plan']==sha(PLAN) and cfg['rule']==RULE and cfg['archive']==sha(H/'全表还原.json'),'版本')
    scope=dict(source=sha(idx),snapshot=V,rule=RULE,program=sha(SCRIPT),plan=sha(PLAN),policy=POLICY,
        replay=sha(SCRIPT.with_name('asof_evidence.py')))
    key=save_new(OUT/'范围.json',scope)
    results={}
    for t in TABLES:
        fields=read(SNAP)[t]['fields']
        check(cfg['schemas'][t]==fields and fields[:2]==['ticker','date'],'字段')
        cols=','.join(map(quote,fields[2:]))
        for h in sorted(archives(t)):
            a=meta['versions'][h]
            check(sha(RAW/a['file'])==a['sha256'] and a['table']==t,'首日档案')
            raw=read(RAW/a['file'])
            check(raw['binding']==meta['binding'] and raw['version']==h,'表来源')
            target=OUT/(h+'.json')
            if not target.exists():
                with connect() as db:
                    open_archive(db,t,h)
                    rows=db.execute(f"""select ticker,count(*),min(date),max(date),arg_min([{cols}],date)
                        from archive_rows group by ticker""").fetchall()
                check(len(rows)==len(raw['symbols'])==a['symbols'] and sum(r[1] for r in rows)==a['rows'],'分母')
                for symbol,count,lo,hi,values in rows:
                    r=raw['symbols'][symbol]
                    check(r[:3]==[count,lo,hi] and 1<=r[3]<=a['rows'] and r[4]==values,'首尾或内容不符 '+symbol)
                save_new(target,dict(binding=key,version=h,original=a,compared=len(rows),eligible=False))
            v=read(target)
            check(v['binding']==key and v['original']==a and v['compared']==a['symbols'] and v['version']==h,'归档版本')
            results[h]=sha(target)
            print(t,h[:8],a['rows'],a['symbols'],flush=True)
    check(set(results)==set(meta['versions']) and sha(SCRIPT)==scope['program'],'覆盖')
    print(OUT,save_new(OUT/'独立回放.json',dict(binding=key,results=results,eligible=False)))
if __name__=='__main__':
    with external_output_lock(M/'报价首日回放.lock'):run()
