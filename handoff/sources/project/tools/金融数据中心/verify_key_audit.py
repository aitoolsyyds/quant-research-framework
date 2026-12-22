"""Check Q02 coverage against the persisted raw global key census and Q01 partition counts."""
from pathlib import Path
from center import O,M,V,sha,read,check,guard,external_output_lock
from governance import WORK,RULE,PLAN,DB,QUEUE,SNAP,FIELDS,bind
from evidence import acquisition,save_new,commit
from collections import Counter,defaultdict
import csv,sqlite3,json

def validate():
    guard(WORK)
    plan=read(PLAN)
    check(plan['binding']==bind(),'binding')
    inv=read(SNAP)
    master=acquisition()['tables']
    worker=Path(__file__).with_name('key_audit.py')
    root=WORK/'主键与引用'/sha(worker)[:16]
    config=root/'规则与范围.json'
    index=root/'分区清单.json'
    spec=read(config)
    desc=read(index)
    check(desc['policy']==sha(config) and spec['program']==sha(worker) and spec['tables']==master
          and spec['plan']==sha(PLAN) and len(spec['policy'])==16,'scope')
    check(sha(QUEUE)==plan['artifacts'][QUEUE.name] and sha(FIELDS)==plan['artifacts'][FIELDS.name],'frozen files')
    with QUEUE.open(encoding='utf-8-sig') as f:
        queue={r['id']:r for r in csv.DictReader(f) if r['parent']=='Q02'}
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        refs=db.execute("select distinct evidence from work_units where version=? and parent='Q01' and state='VERIFIED'",(RULE,)).fetchall()
        check(len(refs)==1,'Q01 evidence')
        proof=json.loads(refs[0][0])
        q1=Path(proof['path'])
        check(sha(q1)==proof['sha256'],'Q01 hash')
        checked=read(q1)['cases']
        check(queue=={k:json.loads(r) for k,r in db.execute("select id,spec from work_units where version=? and parent='Q02'",(RULE,))},'tasks')
    check(set(desc['files'])=={k+'.json' for k in queue} and len(queue)==len(checked)==plan['partitions'],'partition count')
    fields=read(FIELDS)
    state={}
    tables={}
    for t,item in inv.items():
        guard(root)
        path=O/'02_标准化数据'/t/V/'manifest.json'
        check(sha(path)==master[t]['manifest'],'manifest')
        meta=read(path)
        pk={x['field'] for x in fields if x['table']==t and x['source']['isprimarykey']=='Y'}
        check(pk==set(item['pk'])==set(meta['primary_key']),'vendor key drift')
        counts=Counter()
        identifiers=defaultdict(set)
        paths=set()
        for key,job in queue.items():
            if job['dataset']!=t:continue
            part=root/(key+'.json')
            check(sha(part)==desc['files'][part.name] and sha(Path(job['input']))==job['expected_sha256'],'file digest')
            row=read(part)
            check(row['binding']==dict(id=key,input=job['expected_sha256'],policy=desc['policy'],primary=item['pk']),'part binding')
            check(row['rows']==checked[key.replace('Q02.','Q01.',1)]['rows'] and job['input'] not in paths,'partition match')
            paths.add(job['input'])
            expected=set()
            if 'ticker' in item['fields'] and t!='tickers':expected.add('ticker')
            if 'investorid' in item['fields']:expected.add('investorid')
            if 'contraticker' in item['fields']:expected.add('contraticker')
            check(set(row['refs'])==expected,'missing reference domain')
            dirty=any(row[k] for k in ('duplicate_excess','empty','marker'))
            for name,a in row['refs'].items():
                check(len(a['missing'])==len({pair[0] for pair in a['missing']}) and
                    sum(n for k,n in a['missing'])==a['missing_rows'] and
                    0<=a['missing_rows']<=row['rows']-a['optional_absent'],'reference accounting')
                identifiers[name].update(k for k,n in a['missing'])
                counts[name+'_unmatched_rows']+=a['missing_rows']
                dirty=dirty or bool(a['missing_rows'])
            state[key]='PARTIAL' if dirty else 'VERIFIED'
            counts['PARTIAL' if dirty else 'VERIFIED']+=1
            for k in ('rows','empty','marker','duplicate_excess'):counts[k]+=row[k]
        check(paths==set(meta['files']) and counts['rows']==master[t]['rows']==meta['rows'],'table coverage')
        check(counts['duplicate_excess']==meta['duplicate_rows']+meta['conflict_excess'] and
              counts['empty']==meta['empty_keys'],'whole table versus partitioned key counts')
        tables[t]=dict(counts=dict(counts),missing_codes={name:len(v) for name,v in identifiers.items()})
        print(t,counts['rows'],counts['empty'],counts['duplicate_excess'],counts['marker'],counts['PARTIAL'],tables[t]['missing_codes'],flush=True)
    receipt=root/'主键回读.json'
    check(len(state)==len(queue) and sum(r['counts']['rows'] for r in tables.values())==read(q1)['rows'],'total')
    save_new(receipt,dict(plan=sha(PLAN),version=RULE,snapshot=V,states=state,tables=tables,program=sha(Path(__file__)),
        references={str(q1):sha(q1),str(index):sha(index),str(config):sha(config)},
        limits='Q02 仅证明完整物理主键与现有主档代码引用检查。占位及缺失引用保留待核，历史连续性、应有记录和持仓汇总另验。'))
    commit({k:(v,receipt) for k,v in state.items()})
    print('Q02',dict(Counter(state.values())),sha(receipt))

if __name__=='__main__':
    guard()
    with external_output_lock(M/'主键核验.lock'):validate()
