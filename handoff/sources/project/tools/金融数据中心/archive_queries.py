"""Cross-check dated archive selection, row coverage, overlap and partition membership."""
from collections import Counter
from datetime import timedelta
from pathlib import Path
from center import M,V,check,guard,sha,read,external_output_lock
from governance import RULE,PLAN,SNAP,WORK
from normalize import connect,quote
from evidence import save_new,acquisition
from asof_evidence import HISTORY,open_archive,archives,archive_choice,instant
from vintage_restore import DELTA,OLD,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'历史查询复核'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='通过实际查询入口复核全部旧包和当前表，验证没有时间证据的档案仅能按摘要查。',
 输入='全部历史回放、供应商原包登记、全部当前分区和逐键变化。',
 输出='每份档案可查行数、来源、变更标签和选版测试。重复档案只按各自版本报告。',
 判断规则='获取完成时刻含下界。未取得时明确无材料，不用较晚存档回填。无凭证的差异包必须显式传入版本。',
 核验依据='原始档案登记和全部逐键差异表。回放完成的全列原包对账单独复用。',
 独立验收='对全表查询复算变更键、删除和新增的可见性。逐包核时间、分母、路径、异常和哈希。',
 失败恢复='按表保留，按全版本哈希校验。来源和规则变化应重新冻结。',
 完成条件='每个历史包与新表逐一核对。不能用下载时间证明历史可用。')

def reject(call):
    try:
        call()
    except ValueError:
        return
    raise AssertionError('unexpected archive fallback')

def audit(table,schema,proof,rule):
    versions=archives(table)
    current=proof['sha256']
    folder=HISTORY/table
    catalog=read(folder/'清单.json')
    dated=sorted((instant(t),k) for k,t in versions.items() if t)
    undocumented={k for k,v in versions.items() if v is None}
    check(dated[-1][1]==current and len(dated)>=2,'differing archives')
    boundary=timedelta(microseconds=1)
    reject(lambda:archive_choice(table,dated[0][0]-boundary))
    reject(lambda:archive_choice(table,'2015-01-01T00:00:00'))
    for i,(at,key) in enumerate(dated):
        selected=archive_choice(table,at)
        check(selected['version']==key and not selected['eligible'] and
              set(selected['undated'])==undocumented,'captured')
        if i>0:
            check(archive_choice(table,at-boundary)['version']==dated[i-1][1],'earlier')
    results={}
    with connect() as db:
        reject(lambda:open_archive(db,table,'0'*64))
        open_archive(db,table,current)
        check(db.sql('select count(*) from archive_rows').fetchall()==[(proof['rows'],)],'current rows')
        pk=','.join(map(quote,schema['pk']))
        for key,digest in catalog['archives'].items():
            src=folder/key
            report=read(src/'还原.json')
            check(sha(src/'还原.json')==digest,'archive hash')
            counts=Counter()
            parts=[]
            for part,h in report['parts'].items():
                rec=src/part/'回读.json'
                evidence=read(rec)
                check(sha(rec)==h and evidence['binding']==report['binding'],'replayed part')
                counts.update(evidence['delta'])
                p=DELTA/table/key/part/'键.parquet'
                check(sha(p)==read(p.parent/'回读.json')['digest'] and
                      evidence['change']==sha(p.parent/'回读.json'),'change source')
                parts.append(str(p))
            check(counts==Counter(report['delta']) and counts['CHANGED']+counts['OLD_ONLY']==report['stored']
                  and report['archived']==proof['rows']+counts['OLD_ONLY']-counts['NEW_ONLY'],'key balance')
            open_archive(db,table,key)
            actual=db.sql('select count(*) from archive_rows').fetchall()[0][0]
            db.read_parquet(parts,hive_partitioning=False).create_view('expected',replace=True)
            appeared=dict(db.sql(f"""select state,count(*) from expected e
                  join archive_rows h using({pk}) group by 1""").fetchall())
            check(actual==report['archived'] and Counter(appeared)==Counter({s:n for s,n in counts.items() if s!='NEW_ONLY'}),
                  'changed key retrieval')
            results[key]=dict(rows=actual,stored=report['stored'],parts=len(parts),digest=digest,
                 identical=key==current,delta=dict(counts),returned=appeared,dated=bool(read(src/'版本.json')['received']['completed']))
    return dict(rule=rule,table=table,current=current,rows=proof['rows'],captures=versions,
        source=sha(folder/'清单.json'),versions=results,eligible=False)

def run():
    guard(OUT,8<<30)
    full=HISTORY/'全表还原.json'
    report=read(full)
    proof=acquisition()['tables']
    check(set(proof)==set(report['tables']),'archives')
    OUT.mkdir(exist_ok=True,parents=True)
    cfg=dict(plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,source=sha(full),index=sha(OLD),
         program=sha(SCRIPT),api=sha(SCRIPT.with_name('asof_evidence.py')))
    binding=save_new(OUT/'范围.json',cfg)
    totals={True:Counter(),False:Counter()}
    items={}
    n=0
    for t in sorted(proof,key=lambda t:proof[t]['rows']):
        path=OUT/(t+'.json')
        if not path.exists():
            save_new(path,audit(t,read(SNAP)[t],proof[t],binding))
        a=read(path)
        check(a['rule']==binding and a['source']==report['tables'][t]==sha(HISTORY/t/'清单.json')
              and a['captures']==archives(t) and a['rows']==proof[t]['rows'],'evidence binding')
        n+=a['rows']
        for key,rec in a['versions'].items():
            totals[rec['dated']].update(dict(packages=1,parts=rec['parts'],rows=rec['rows'],stored=rec['stored'],
                                           identical=int(rec['identical']),**rec['delta']))
        items[t]=sha(path)
        print(t,len(a['versions']),a['rows'],flush=True)
    check(sum(c['packages'] for c in totals.values())==len(read(OLD)) and cfg['source']==sha(full)
          and cfg['api']==sha(SCRIPT.with_name('asof_evidence.py')) and sha(SCRIPT)==cfg['program'],'coverage')
    out=dict(binding=binding,tables=items,current=n,dated=dict(totals[True]),undated=dict(totals[False]),eligible=False)
    print(save_new(OUT/'各版查询.json',out),n,dict(totals),flush=True)

if __name__=='__main__':
    with external_output_lock(M/'历史查询复核.lock'):
        run()
