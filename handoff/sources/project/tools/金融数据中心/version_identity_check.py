"""Check all retained old values, candidate values and identity links before a Q20 partition can close."""
from collections import Counter,defaultdict
from pathlib import Path
import csv,hashlib,io,zipfile
from center import guard,check,external_output_lock,M,V,sha,read
from governance import RULE,PLAN,WORK,SNAP,QUEUE
from evidence import acquisition,save_new
from normalize import connect,quote
from quote_check import checked_manifest
from version_stream_check import OUT as RAW,scope,TABLES,POLICY as BASE,difference
from version_delta import OUT as DELTA
from vintage_restore import OUT as RESTORE
from symbol_sources import archives
SCRIPT=Path(__file__)
OUT=WORK/'版本还原与身份校核'/sha(SCRIPT)[:16]
PROOF=OUT/'独立验收.json'
POLICY=dict(BASE,目标='对照原包逐行证据检查差分归档、实际查询分区和三套主档。单独记录同主体换码和变动影响。',
 判断规则='所有变更定位到旧行归档和当前分区，按原始主键与整行摘要核实。无变动分区另核全部行及版本间永久号、申报主体与类别，标识顺序改变单列。身份关联只作档案比较。',
 关联影响='重述、历史可见时点、法律主体和会计前身均需另验，既有因子及 Q03、Q13、Q14、Q21 和 Q22 的状态不变。',
 独立验收='SQL 重读 Parquet，按所有字段重建长度与内容。原始 ZIP 另以字节定位无变化行；检查两侧缺失、改值、重复、空与零等反例。',
 完成条件='通过范围严格限于版本一致且逐键、逐值、主档和历史归档均核对相符的 Q20 子任务。其他分区继续保留问题。')
def row_hash(row):
    return hashlib.sha256(b'\x1f'.join(v.encode('utf8') for v in row)).hexdigest()

def tests():
    assert_cases=[(None,['0'],('NEW_ONLY',None)),(['1'],None,('OLD_ONLY',None)),(['0'],[''],('CHANGED','1')),
        (['0.0'],['0'],('CHANGED','1')),(['x'],['x'],('IDENTICAL',None)),(['-1','0'],['1','0'],('CHANGED','10'))]
    for a,b,w in assert_cases:check(difference(a,b,list(range(len(a or b))))==w,'反例')
    check(row_hash(['xy','z'])!=row_hash(['x','yz']) and row_hash(['','0'])!=row_hash(['0','']),'字段边界')
    check(Counter(['s','s'])!=Counter(['s']),'重复')
    return len(assert_cases)+2

def masters():
    paths=archives('tickers')
    data={}
    for name,r in paths.items():
        f=Path(r['path'])
        check(sha(f)==r['digest'],'原主档变化')
        match=defaultdict(list)
        with zipfile.ZipFile(f) as z,io.TextIOWrapper(z.open('tickers.csv'),encoding='utf-8-sig',newline='') as fp:
            rows=csv.DictReader(fp,strict=True)
            check(rows.fieldnames==read(SNAP)['tickers']['fields'],'字段')
            for n,x in enumerate(rows,2):
                if x['table']=='holdings_investor':continue
                match[x['ticker']].append(dict(line=n,**{k:x[k] for k in ('table','permaticker','name','category','secfilings','cusips','figi')}))
        data[name]=match
    return paths,data

def idkey(t,k,schema,ref):
    ticker=k[schema['pk'].index('ticker')]
    variants=[a for a in ref.get(ticker,[]) if t=='events' or a['table']=='fundamentals']
    values={(a['permaticker'],a['secfilings']) for a in variants}
    if len(values)!=1 or not all(next(iter(values))):return None
    num,cik=next(iter(values))
    return tuple([num,cik]+[v for name,v in zip(schema['pk'],k) if name!='ticker'])

def compare_identity(t,rows,masters,schema):
    # Pair candidates by a vendor ID and a common issuer only. No continuity for research is implied.
    byid=defaultdict(list)
    for j,(k,state,*_) in enumerate(rows):
        if state=='CHANGED':continue
        match=idkey(t,k,schema,masters['base' if state=='OLD_ONLY' else 'snapshot'])
        if match:byid[match].append(j)
    pairs=[];used=set()
    for identity,indices in byid.items():
        if len(indices)!=2 or {rows[i][1] for i in indices}!={'OLD_ONLY','NEW_ONLY'}:continue
        a,b=sorted(indices,key=lambda n:rows[n][1],reverse=True)
        pairs.append([a,b,identity[0],identity[1]])
        used.update(indices)
    hist=Counter()
    for j,(k,state,*_) in enumerate(rows):
        if j in used:continue
        one,two=(idkey(t,k,schema,masters[s]) for s in ('base','snapshot'))
        label='NO_UNIQUE_MASTER' if not one or not two else ('SAME_ID' if one==two else 'ID_CHANGED')
        hist[state+'_'+label]+=1
    check(len(pairs)*2+sum(hist.values())==len(rows),'变动主档')
    return pairs,dict(hist)

def inspect(t,masters,binding):
    summary=read(RAW/'汇总.json')
    source=RAW/(t+'.json')
    check(sha(source)==summary['tables'][t],'流式核验')
    info=read(source)
    check(info['binding']==summary['binding'] and info['archives']==archives(t),'压缩包版本')
    schema=read(SNAP)[t];pk=schema['pk'];fields=schema['fields']
    ix=[fields.index(k) for k in pk]
    keys={tuple(k):h for k,i,j,h in info['stable']}
    changes=info['changed']
    expected={'base':{},'snapshot':{}}
    for k,state,i,j,a,b,m in changes:
        check(state==('NEW_ONLY' if i is None else 'OLD_ONLY' if j is None else 'CHANGED'),'状态')
        if a:expected['base'][tuple(k)]=a
        if b:expected['snapshot'][tuple(k)]=b
    for tag,r in info['archives'].items():
        src=Path(r['path'])
        check(sha(src)==r['digest'],'来源')
        wanted={v[1 if tag=='base' else 2]:(tuple(v[0]),v[3]) for v in info['stable']}
        seen=set()
        with zipfile.ZipFile(src) as z,z.open(t+'.csv') as rows:
            check(rows.readline().decode('utf-8-sig').strip().split(',')==fields,'字段')
            for n,raw in enumerate(rows,2):
                if n not in wanted:continue
                vals=raw.rstrip(b'\r\n').decode().split(',')
                check(len(vals)==len(fields) and (tuple(vals[i] for i in ix),row_hash(vals))==wanted[n],'物理行')
                seen.add(n)
            check(seen==wanted.keys(),'遗漏')
    proof=acquisition()['tables']
    current=checked_manifest(t,proof)
    q=[job for job in binding['unchanged'] if job['dataset']==t]
    old_dir=RESTORE/t/info['archives']['base']['digest']
    older=[]
    for part,h in read(old_dir/'还原.json')['parts'].items():
        r=old_dir/part/'回读.json'
        check(sha(r)==h,'恢复绑定')
        if read(r)['stored']:
            file=r.parent/'旧行.parquet'
            check(sha(file)==read(r)['payload'],'旧版原值')
            older.append(str(file))
    stable={};details={};orders=[];families=Counter();blocks={}
    with connect() as db:
        for tag,files in (('base',older),('snapshot',list(current))):
            tab=db.read_parquet(files,hive_partitioning=False)
            check(tab.columns==fields,'列序')
            tab.create_view('source_rows',replace=True)
            cmd='select * from source_rows'
            if tag=='snapshot':
                delta_dir=DELTA/t/info['archives']['base']['digest']
                db.read_parquet([str(f) for f in delta_dir.glob('*/键.parquet')],hive_partitioning=False).create_view('delta')
                cmd+=' semi join delta using('+','.join(map(quote,pk))+')'
            cursor=db.execute(cmd)
            hashes={}
            while chunk:=cursor.fetchmany(1024):
                for v in chunk:
                    k=tuple(v[i] for i in ix)
                    check(k not in hashes,'键重复')
                    hashes[k]=row_hash(v)
            check(hashes==expected[tag],'原值与恢复结果不符 '+tag)
        for job in q:
            file=Path(job['input'])
            check(current[str(file)]==job['expected_sha256'],'冻结分区')
            rows=db.read_parquet(str(file),hive_partitioning=False).fetchall()
            counts=Counter()
            for v in rows:
                k=tuple(v[i] for i in ix)
                check(k not in stable and file.parent.name=='year='+k[pk.index('date')][:4],'分区日期')
                stable[k]=row_hash(v)
                symbol=v[fields.index('ticker')]
                mapping={label:[m for m in ref[symbol] if t=='events' or m['table']=='fundamentals'] for label,ref in masters.items()}
                identifiers=[idkey(t,k,schema,ref) for ref in masters.values()]
                check(identifiers[0] and len(set(identifiers))==1,'跨版本身份')
                details[symbol]=mapping
                counts['records']+=1
                for label,a in mapping.items():
                    for m in a:
                        prev,=[r for r in mapping['base'] if r['table']==m['table']]
                        check(all(m[key]==prev[key] for key in ('name','permaticker','category','secfilings')),'关联漂移')
                        for key in ('cusips','figi'):
                            if m[key]==prev[key]:continue
                            check(Counter(m[key].split())==Counter(prev[key].split()),'标识集合变化')
                            orders.append([symbol,m['table'],label,key])
                check(all({m['table'] for m in group}=={m['table'] for m in mapping['base']} for group in mapping.values()),'主档角色')
                if t=='fundamentals':families[v[fields.index('dimension')]]+=1
            blocks[job['id']]=dict(rows=len(rows),input=job['expected_sha256'],prior=binding['refs'][t])
    check(stable==keys and len(keys)==len(info['stable']) and len(rows)>0,'稳定行数')
    pairs,remaining=compare_identity(t,changes,masters,schema)
    measures=[f for f in fields if f not in pk]
    impact=Counter()
    for k,state,i,j,a,b,mask in changes:
        if state!='CHANGED':continue
        moved={name for name,bit in zip(measures,mask,strict=True) if bit=='1'}
        if moved=={'lastupdated'}:impact['update_only']+=1
        elif moved&{'assets','gp'}:impact['gp_or_assets']+=1
        else:impact['other_fields']+=1
    check(sum(impact.values())==info['counts'].get('CHANGED',0),'变动范围')
    print(t,len(stable),len(details),len(pairs),remaining,dict(impact),flush=True)
    return dict(archive=summary['tables'][t],blocks=blocks,identity=details,order_only=[list(u) for u in sorted(set(map(tuple,orders)))],
        dimensions=dict(families),change_rows=info['counts'],impact=dict(impact),paired_indices=pairs,remaining=remaining)
def run():
    guard(OUT,4<<30)
    p=RAW/'汇总.json'
    check(sha(p)=='e19fea2f1068047ef134f40cdbebe2790437dd2199075ba3be7313c99276a9d1' and read(p)['binding']==sha(RAW/'范围.json'),'上游')
    cfg=scope()
    check(cfg==read(RAW/'范围.json'),'范围')
    passed=tests()
    paths,data=masters()
    findings={t:inspect(t,data,cfg) for t in TABLES}
    tasks={i:'VERIFIED' for r in findings.values() for i in r['blocks']}
    check(len(tasks)==3 and tasks.keys()=={q['id'] for q in cfg['unchanged']} and cfg==scope(),'分母')
    OUT.mkdir(exist_ok=True,parents=True)
    result=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),snapshot=V,version=RULE,source=sha(p),
        tests=passed,masters=paths,tables=findings,states=tasks,eligible=False,corrected=0,
        limits='仅核实版本之间没有增删改，未证明历史主体连续性、首次可用、财务正确或任何正式资格。')
    print(save_new(PROOF,result))
if __name__=='__main__':
    with external_output_lock(M/'版本逐键核对.lock'):run()
