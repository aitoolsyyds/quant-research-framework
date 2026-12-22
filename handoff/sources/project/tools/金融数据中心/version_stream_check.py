"""Check Q20 against two original ZIP streams, without the original SQL join or type inference."""
from pathlib import Path
from collections import defaultdict,Counter
import csv,io,hashlib,zipfile
from center import O,M,V,check,guard,sha,read,external_output_lock
from governance import WORK,PLAN,RULE,CONFIG,QUEUE,SNAP
from evidence import acquisition,save_new
from normalize import connect
from quote_check import checked_manifest
from version_delta import OUT as DELTA,OLD,POLICY as BASE
from vintage_restore import OUT as RESTORE
from symbol_sources import archives
SCRIPT=Path(__file__)
OUT=WORK/'版本分区原包实证'/sha(SCRIPT)[:16]
TABLES=('events','fundamentals')
POLICY=dict(BASE,目标='核实原包逐项差分与全部未变化行，保留每个变更键原件定位，识别无修订的分区。',
 范围='全队列中按冻结包对比无物理变化的所有分区，以及相同表中的全部其他分区作正反例。第三份包字节一致也核实路径与完整摘要。',
 判断规则='逐包读完整 CSV。对两个方向的独有键验证对侧缺席。重算每个变更字段。排除变更键后，按分区核两侧每行原始文本的 SHA-256 多重集。无差分区另作逐值复核。',
 独立验收='检查原版本恢复清单与原件行号。核对永久号、申报主体和类别变动；以真实新增、缺失、字段变动及伪造反例检验漏检。历史使用资格单独审核。',
 完成条件='所有版本对、冻结分区、主键与位图覆盖一致，原始文本与身份关联复查无未解释差异。变更原因和影响未核实的分区仍为部分。')
def digest(row):
    check(all('\x1f' not in v for v in row),'分隔冲突')
    return hashlib.sha256('\x1f'.join(row).encode()).digest()

def scope():
    cfg=read(PLAN)
    check(all(sha(p)==cfg['artifacts'][p.name] for p in (QUEUE,CONFIG)) and cfg['binding']['inventory']==sha(SNAP),'冻结任务')
    a=acquisition()['tables']
    delta=DELTA/'规则与范围.json'
    hist=RESTORE/'范围.json'
    dr=read(delta);hr=read(hist)
    check(sha(delta)==hr['delta'] and dr['archives']==a and dr['index']==sha(OLD) and dr['snapshot_manifest']==sha(SNAP)
        and dr['plan']==hr['plan']==sha(PLAN) and dr['snapshot']==hr['snapshot']==V and dr['version']==hr['version']==RULE,'版本')
    with QUEUE.open(encoding='utf-8-sig') as f: jobs=[q for q in csv.DictReader(f) if q['parent']=='Q20']
    check(len(jobs)==cfg['partitions']==len({q['input'] for q in jobs})==255,'分母')
    counts={};unchanged=[];refs={}
    for t in sorted(a):
        src=DELTA/t/'历史对账.json'
        record=read(src)
        check(record['policy']==sha(delta) and set(record['pairs'])=={p for p in read(OLD) if Path(p).stem==t},'归档')
        js=[q for q in jobs if q['dataset']==t]
        check(record['states']=={q['id']:'PARTIAL' for q in js},'前证据')
        pieces={Path(q['input']).parent.name if len(js)>1 else 'all':q for q in js}
        check(len(pieces)==len(js),'分区')
        counts[t]={y:[] for y in pieces}
        refs[t]=sha(src)
        for file,h in record['pairs'].items():
            folder=DELTA/t/read(OLD)[file]['sha256']
            p=folder/'版本差异.json'
            check(sha(p)==h and read(p)['policy']==sha(folder/'版本对.json') and set(read(p)['parts'])==set(pieces),'版本对')
            for y,z in read(p)['parts'].items():
                d=folder/y/'回读.json'
                check(sha(d)==z and read(d)['policy']==read(p)['policy'],'变动摘要')
                counts[t][y].append(sum(read(d)['delta'].values()))
        for y,ds in counts[t].items():
            check(ds,'空归档')
            if not any(ds):unchanged.append(pieces[y])
    check({q['dataset'] for q in unchanged}==set(TABLES) and len(unchanged)==3,'零变化范围')
    return dict(plan=sha(PLAN),program=sha(SCRIPT),version=RULE,snapshot=V,policy=POLICY,template=read(CONFIG)['rules']['Q20'],
        refs=refs,delta=sha(delta),restore=sha(hist),queue=sha(QUEUE),old=sha(OLD),inventory=sha(SNAP),counts=counts,unchanged=unchanged)

def extract(t,ref,fields,pk,delta,stable,expected):
    path=Path(ref['path'])
    check(path.resolve().stat().st_dev==O.stat().st_dev and sha(path)==ref['digest'],'ZIP')
    position=[fields.index(k) for k in pk]
    date=fields.index('date')
    hashes=defaultdict(list); changed={}; exact={}; count=Counter()
    with zipfile.ZipFile(path) as z:
        member,=z.infolist()
        with z.open(member) as src,io.TextIOWrapper(src,encoding='utf-8-sig',newline='') as f:
            data=csv.reader(f,strict=True)
            check(next(data)==fields,'表头')
            for n,row in enumerate(data,2):
                if len(row)!=len(fields):raise ValueError('列宽')
                key=tuple(row[i] for i in position)
                if not all(key):raise ValueError('空主键')
                year='year='+row[date][:4]
                count[year]+=1
                if key in delta or year in stable:
                    store=changed if key in delta else exact
                    check(key not in store,'重复键')
                    store[key]=(n,row)
                else:
                    hashes[year].append(digest(row))
        crc=member.CRC
    check(dict(count)==expected and sha(path)==ref['digest'],'版本行数')
    return dict(rows=dict(count),crc=crc,unchanged={y:hashlib.sha256(b''.join(sorted(values))).hexdigest() for y,values in hashes.items()}),changed,exact

def difference(x,y,columns):
    check(x or y,'两侧均无')
    if x is None:return 'NEW_ONLY',None
    if y is None:return 'OLD_ONLY',None
    mask=''.join('1' if x[i]!=y[i] else '0' for i in columns)
    return ('CHANGED',mask) if '1' in mask else ('IDENTICAL',None)

def run_table(t,binding,scope_data):
    guard(OUT,4<<30)
    sources=archives(t)
    schema=read(SNAP)[t];fields=schema['fields'];pk=schema['pk']
    cols=[i for i,f in enumerate(fields) if f not in pk]
    cfg=read(RESTORE/t/'清单.json')
    check(cfg['source']==scope_data['refs'][t] and cfg['rule']==scope_data['restore'],'还原来源')
    a=acquisition()['tables']
    paths=checked_manifest(t,a)
    check(cfg['current']==sources['snapshot']['digest']==a[t]['sha256'],'当前压缩包')
    stable={k for k,v in scope_data['counts'][t].items() if not any(v)}
    changes={};size={};links={}
    with connect() as db:
        for label,ref in sources.items():
            if label=='snapshot':continue
            folder=DELTA/t/ref['digest']
            recover=RESTORE/t/ref['digest']
            pair=read(folder/'版本对.json')
            results=read(folder/'版本差异.json')
            proof=read(recover/'还原.json')
            check(cfg['archives'][ref['digest']]==sha(recover/'还原.json') and proof['binding']==sha(recover/'版本.json')
                and read(recover/'版本.json')['pair']==sha(folder/'版本差异.json') and pair['path']==ref['path']
                and pair['pk']==pk and pair['field_order']==[fields[i] for i in cols],'原件关联')
            size[label]={};size.setdefault('snapshot',{})
            links[label]=dict(recovery=cfg['archives'][ref['digest']],delta=sha(folder/'版本差异.json'))
            for y,h in results['parts'].items():
                piece=folder/y/'回读.json';keys=folder/y/'键.parquet';back=recover/y/'回读.json'
                r=read(piece);b=read(back)
                check(sha(piece)==h==b['change'] and sha(keys)==r['digest'] and sha(back)==proof['parts'][y] and
                    b['binding']==proof['binding'] and b['archive']==r['old'] and b['current']==r['new'] and
                    b['delta']==r['delta'] and b['stored']==r['delta'].get('CHANGED',0)+r['delta'].get('OLD_ONLY',0),'历史回放')
                if b['stored']:check(sha(recover/y/'旧行.parquet')==b['payload'],'历史原值')
                size[label][y]=r['old']
                check(size['snapshot'].setdefault(y,r['new'])==r['new'],'版本交叉')
                keyset=db.read_parquet(str(keys),hive_partitioning=False)
                check(keyset.columns==pk+['state','field_mask'],'键列')
                delta=Counter()
                for *k,state,mask in keyset.fetchall():
                    check(label=='base' and tuple(k) not in changes and 'year='+k[pk.index('date')][:4]==y,'变更键')
                    changes[tuple(k)]=(state,mask)
                    delta[state]+=1
                check(dict(delta)==r['delta'],'变更计数')
    if 'additional' in sources:
        q=sources['additional']
        check(sha(Path(q['path']))==q['digest']==cfg['current'] and size['additional']==size['snapshot'],'额外副本')
    path=OUT/(t+'.json')
    if path.exists():
        check(read(path)['binding']==binding and read(path)['links']==links and read(path)['archives']==sources and
            all(sha(Path(s['path']))==s['digest'] for s in sources.values()),'断点')
        return sha(path)
    old,x,left=extract(t,sources['base'],fields,pk,changes,stable,size['base'])
    print(t,'base',sum(old['rows'].values()),flush=True)
    new,y,right=extract(t,sources['snapshot'],fields,pk,changes,stable,size['snapshot'])
    check(old['unchanged']==new['unchanged'] and {k:v for k,(_,v) in left.items()}=={k:v for k,(_,v) in right.items()},'差集外变化')
    check(x.keys()|y.keys()==changes.keys() and len(left)==sum(size['base'][k] for k in stable),'变动分母')
    review=[];stats=Counter()
    for key,(state,mask) in sorted(changes.items()):
        i,earlier=x.get(key,(None,None))
        j,later=y.get(key,(None,None))
        check(difference(earlier,later,cols)==(state,mask),'原件与变更字段不符')
        stats[state]+=1
        review.append([list(key),state,i,j,digest(earlier).hex() if earlier else None,digest(later).hex() if later else None,mask])
    unchanged=[[list(key),left[key][0],right[key][0],digest(left[key][1]).hex()] for key in sorted(left)]
    result=dict(binding=binding,table=t,archives=sources,links=links,old=old,new=new,changed=review,counts=dict(stats),stable=unchanged,eligible=False)
    print(t,'snapshot',sum(new['rows'].values()),len(unchanged),stats,flush=True)
    return save_new(path,result)
def run():
    guard(OUT,4<<30)
    cfg=scope()
    OUT.mkdir(exist_ok=True,parents=True)
    h=save_new(OUT/'范围.json',cfg)
    tables={t:run_table(t,h,cfg) for t in TABLES}
    check(cfg==scope(),'版本漂移')
    print(save_new(OUT/'汇总.json',dict(binding=h,tables=tables,eligible=False)))
if __name__=='__main__':
    with external_output_lock(M/'版本逐键核对.lock'):run()
