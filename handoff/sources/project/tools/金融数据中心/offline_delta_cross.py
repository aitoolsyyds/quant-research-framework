"""Link every frozen B07 conflict field and every recovered vendor candidate by full key, under network isolation."""
from collections import Counter,defaultdict
from pathlib import Path
from center import V,guard,check,read,sha
from evidence import save_new
from governance import RULE,PLAN,SNAP
from offline_rebuild import assert_offline
from normalize import connect,quote
from offline_quality_check import inputs,PACK,REC,validate,RESTORED,PROOF as QUALITY,ARCHIVE
from offline_search import BASE,OUT as SEARCH
from offline_search_check import OUT as VIEWS
from offline_search_faults import OUT as FAULTS
from offline_delta_check import PROOF as DELTAS,RESULT,POLICY as PREVIOUS
from offline_identity_check import PROOF as HISTORY
SCRIPT=Path(__file__)
OUT=BASE/('离线冲突与候选互查-'+sha(SCRIPT)[:16])
PROOF=OUT/'分区与证据.json'
POLICY=dict(PREVIOUS,目标='按原始表、完整主键和字段核对所有 B07 冲突与已隔离供应商候选，分别列出交集和双侧缺口。',
    范围='14 个归档、255 个恢复分区和质量映射。所有标记为 E 的字段，以及报价、事件、财报候选。边界和原表解释不属于供应商字段。',
    判断规则='双路从稀疏标记和恢复实际行号定位。按规则作用字段展开冲突，不能把整行都当作错误。候选存在不代表问题关闭。',
    核验依据='重新读取恢复文件、每一分区的重建来源和双向比较摘要，并复核主键标记与恢复行号的冲突集合。',
    独立验收='从完整键例外及按行号位置重组的冲突独立取集合，冲突字段、行数及候选范围与前件闭合。',
    完成条件='冻结版本冲突与候选全部定位。未检测到冲突不代表独立证据通过。')
def verify_inputs():
    proofs={QUALITY:'b902340b1ce3210605a1e55cae0c9489288e2ffdfd98fb501b16f2dca3fd2ca5',
        HISTORY:'5fc132aff25f0b88e816b69c7ae68bafb9e20fb35e2a1129556ac20f209d648b',
        DELTAS:'08c2c601735a2d69a850e49c736c9b74b58ca897583341795ff822a750619450',
        VIEWS/'断网反查.json':'6c08f3fb825258acff69a1d0620c18e22f48bf5051ddea6bc6c47c28bbb110f6',
        FAULTS/'断网故障复核.json':'fa3c1f735f3704f2459bd590a447e2d8ca888d2db54a3b41c69bf6e2a083cf6c'}
    check(all(sha(f)==h and read(f)['plan']==sha(PLAN) and read(f)['version']==RULE and not read(f)['eligible'] for f,h in proofs.items()),'前件')
    cfg,archive=inputs();rest=read(RESTORED);q=read(QUALITY)
    pin=read(VIEWS/'断网反查.json')['receipt'];base=Path(pin['path']);prior=read(base)
    check(sha(base)==pin['sha256']==q['original'] and q['archive']==sha(ARCHIVE) and q['restored']==sha(RESTORED) and
        sha(RESULT)==read(DELTAS)['source'] and prior['source_only']==prior['recovered_only']==0 and
        q['parts'].keys()==cfg['parts'].keys()==rest['parts'].keys()==archive['parts'].keys(),'分区绑定')
    index=read(SEARCH/'范围.json');inv=read(SNAP)
    check(sha(SEARCH/'复原.json')==read(VIEWS/'断网反查.json')['source'] and sha(SEARCH/'范围.json')==read(SEARCH/'复原.json')['binding']
         and inv.keys()==index['inputs'].keys() and len(inv)==14,'原包范围')
    zips={}
    for t,v in inv.items():
        p=Path(v['path']);h=sha(p)
        check(index['inputs'][t]['archive']==h==read(p.with_suffix('.json'))['sha256'],'原包 '+t)
        zips[t]=h
    print('归档',len(zips),flush=True)
    return cfg,archive,rest,q,base,prior,zips,{str(f):h for f,h in proofs.items()}
def run():
    assert_offline(True);guard(OUT,4<<30)
    cfg,archive,rest,q,base,prior,zips,proofs=verify_inputs()
    props={(x['table'],*x['key'],x['field']):x for x in read(RESULT)['fields']}
    check(len(props)==94,'候选分母')
    targets=defaultdict(set)
    for t,*pk,f in props:
        day=pk[read(SNAP)[t]['pk'].index('date')]
        targets[t+'/year='+day[:4]].add(tuple(pk))
    conflicts={};masks={};parts={};counts=Counter()
    with connect() as db:
        for key,m in cfg['parts'].items():
            guard(OUT,3<<30);name=key.replace('/','-')+'.json';v=q['parts'][key]
            path=Path(m['recovery']['path']);p=base.parent/name
            check(sha(p)==prior['files'][name]==v['source'] and sha(path)==m['recovery']['digest']==read(p)['binding']['recovered'] and
                v['missing']==v['extra']==0 and v['rows']==m['rows'],'源分区 '+key)
            check(validate(PACK/key,key,archive['binding'])==archive['parts'][key]==v['archive'] and
                validate(REC/key,key,rest['binding'])==rest['parts'][key]==v['restored'],'质量 '+key)
            t=m['table'];rules=cfg['rules'].get(t,{})
            bits=sum(x['bit'] for x in rules.values() if x['label']=='E')
            counts.update(rows=m['rows'],fields=m['rows']*len(m['fields']),jobs=len(m['jobs']),sparse=v['sparse'])
            parts[key]=dict(digest=m['recovery']['digest'],evidence=v['source'],restored=v['restored'],archive=v['archive'])
            if len(parts)%50==0:print('分区',len(parts),flush=True)
            if not bits and key not in targets:continue
            cols=','.join(map(quote,m['pk']))
            if v['sparse']:
                db.read_parquet(str(PACK/key/'标记.parquet'),hive_partitioning=False).create_view('keys_src',replace=True)
                db.read_parquet(str(REC/key/'标记.parquet'),hive_partitioning=False).create_view('idx',replace=True)
                db.read_parquet(str(path),file_row_number=True,hive_partitioning=False).create_view('rows_src',replace=True)
                sel=f'select {cols},mask from keys_src where (mask & {bits})<>0'
                left=db.execute(sel).fetchall()
                right=db.execute(f'select {cols},mask from rows_src join idx on file_row_number=ordinal where (mask & {bits})<>0').fetchall()
                check(Counter(left)==Counter(right),'冲突映射')
                for *pk,mask in right:
                    for code,rule in rules.items():
                        if rule['label']=='E' and rule['bit']&mask:
                            for field in rule['fields']:conflicts.setdefault((t,*pk,field),[]).append(code)
            for pk in targets.get(key,()):
                mask=0
                if v['sparse']:
                    where=' and '.join(quote(c)+'=?' for c in m['pk'])
                    x=db.execute('select mask from keys_src where '+where,pk).fetchall()
                    y=db.execute('select coalesce(mask,0) from rows_src left join idx on ordinal=file_row_number where '+where,pk).fetchall()
                    check(len(y)==1 and (x or [(0,)])==y,'候选位置')
                    mask=y[0][0]
                masks[(t,*pk)]=mask
    check(len(parts)==len(prior['files'])==255 and dict(counts)==q['totals'] and counts['rows']==prior['rows'],'总量')
    check(len(conflicts)==q['fields']['EP'] and len({k[:-1] for k in conflicts})==q['rows']['EP'],'冲突总量')
    results=[];issues=Counter();by_table=Counter()
    for k in sorted(conflicts.keys()|props.keys()):
        x=props.get(k);reason=sorted(conflicts.get(k,[]))
        state='CONFLICT_ONLY' if not x else 'BOTH' if reason else 'PROPOSAL_ONLY'
        if x:
            direct=sorted(n for n,v in cfg['rules'].get(k[0],{}).items() if v['label']=='E' and k[-1] in v['fields'] and masks[k[:-1]]&v['bit'])
            check(direct==reason,'字段对应')
        issues[state]+=1;by_table[k[0]+'/'+state]+=1
        results.append(dict(key=list(k),state=state,conflicts=reason,proposal=x['source'] if x else None,eligible=False))
    assert_offline(True);OUT.mkdir(exist_ok=True,parents=True)
    v=dict(program=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),policy=POLICY,network='DENIED',receipts=proofs,
        archives=zips,parts=parts,totals=dict(counts),matches=results,counts=dict(issues),breakdown=dict(by_table),eligible=False,applied=0)
    print(save_new(PROOF,v),issues,by_table,flush=True);check(read(PROOF)==v,'读回')
if __name__=='__main__':run()
