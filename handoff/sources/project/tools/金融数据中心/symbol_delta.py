"""Reconcile every one-sided version key. Never equate a candidate alternate key with continuity."""
from pathlib import Path
from collections import Counter,defaultdict
import tempfile,sys
from center import M,V,guard,check,sha,read,external_output_lock
from governance import WORK,PLAN,RULE,SNAP
from normalize import connect,quote
from quote_check import checked_manifest
from version_delta import OLD,OUT as D
from vintage_restore import OUT as H
from evidence import acquisition,save_new
from asof_evidence import archives as clocks
from symbol_sources import OUT as MASTER,archives,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'历史单侧键追溯'/sha(SCRIPT)[:16]
POLICY=dict(BASE,
  目标='分开同一代码指向新持有人、按永久编号换码后键可配对、仍无对应键和其他字段变化。',
  范围='所有旧包与冻结快照全部单侧主键。相同主键修改保留原字段位图。本轮不推定真实新增或丢失。',
  输入='历史还原、单侧键、当前原文字段、主档和公司行动比对。各包独立绑定。',
  输出='各表旧侧键、候选代码、依据层次、新键是否唯一命中、字段差异位图、匹配与剩余数。新侧使用原差异清单减去已配对键。',
  判断规则='仅更换 ticker，其他主键列及文本完全相同。表有专门主档时仅用对应角色，通用代号映射单列。反向不允许重复指向同一行。',
  核验依据='一一对应的键按旧值层与新标准分区逐列核对文本。附旧 ZIP 摘要、目标分区、代码变动证据和未覆盖狭义条件。',
  异常分类='无代码列、主档缺失、代码变动但其他键不合、通用候选、字段变动、复用冲突、键有多解。',
  独立验收='由原主档和历史键按新侧反向重建，逐键核对。另用原始字段及人工反例核对位图与复用冲突。',
  失败恢复='先重验分区、版本、程序与回执摘要。已完成的表版本独立复读。未完成目录整表重试。',
  完成条件='每个版本的旧键和新键分别守恒。未证明历史身份、非代码列变化原因和经济口径保持待核。')
ROLES={'stocks','funds','fundamentals','insiders'}
def freeze():
    m=MASTER/'主档比对.json'
    info=read(m)
    check(sha(m)=='2a2f7e3455a2425c968a2d56bdb32c1626dca114c49507f7dc2e927fe51ba4e5'
       and all(sha(MASTER/n)==h for n,h in info['files'].items()),'身份来源')
    check(read(MASTER/'范围.json')['masters']==archives('tickers'),'表版本')
    rules=read(H/'全表还原.json')
    check(rules['rule']==sha(H/'范围.json') and set(rules['tables'])==set(read(SNAP)),'归档')
    return dict(plan=sha(PLAN),snapshot=V,version=RULE,inventory=sha(SNAP),history=sha(H/'全表还原.json'),
        index=sha(OLD),master=sha(m),source=sha(SCRIPT.with_name('symbol_sources.py')),script=sha(SCRIPT),policy=POLICY)

def sources(table,tag,ref):
    a=H/table/ref['digest']
    b=D/table/ref['digest']
    restored=read(a/'还原.json')
    delta=read(b/'版本差异.json')
    doc=read(a/'版本.json')
    check(doc['path']==ref['path'] and doc['ref']['sha256']==ref['digest'] and doc['pair']==sha(b/'版本差异.json')
       and doc['received']['completed']==ref['at'] and restored['binding']==sha(a/'版本.json')
       and restored['delta']==delta['delta'] and set(restored['parts'])==set(delta['parts']),'版本对')
    keys=[]
    prior=[]
    for k,h in sorted(restored['parts'].items()):
        s=read(a/k/'回读.json')
        check(sha(a/k/'回读.json')==h and s['change']==sha(b/k/'回读.json')==delta['parts'][k] and
              read(b/k/'回读.json')['digest']==sha(b/k/'键.parquet'),'历史差异')
        if s['delta'].get('OLD_ONLY') or s['delta'].get('NEW_ONLY'):keys.append(str(b/k/'键.parquet'))
        if s['delta'].get('OLD_ONLY'):
            f=a/k/'旧行.parquet'
            check(sha(f)==s['payload'],'旧值')
            prior.append(str(f))
    return dict(table=table,version_label=tag,ref=ref,delta=delta['delta'],pair=sha(b/'版本差异.json'),
        proof=sha(a/'还原.json'),keys=keys,prior=prior,current=doc['current'])

def links(tag,t):
    choices={}
    if t in ('descriptions','holdings_investor'):return []
    reg=read(MASTER/(tag+'.json'))
    for x in reg['changes']:
        role=x['role']
        if role=='holdings_investor' or not x['before'] or x['status'] not in ('RENAMED','ABSENT'):continue
        if t in ROLES and t!=role:continue
        symbol=x['before']['ticker']
        dest=x['after']['ticker'] if x['after'] else None
        level='SAME_ROLE' if t in ROLES or t=='tickers' else 'OTHER_TABLE'
        if not dest:level='NO_CURRENT_MASTER'
        k=(symbol,role if t=='tickers' else '')
        value=(dest,level,x['number'],bool(x['reused_by']))
        check(choices.setdefault(k,value)==value,'角色间多解 '+symbol)
    return [(s,r,*v) for (s,r),v in sorted(choices.items())]

def columns(tag,names):
    return ','.join(tag+'.'+quote(k) for k in names)

def build(db,t,tag,src,modern,folder):
    q=db.execute
    dataset=read(SNAP)[t]
    pk=dataset['pk']
    payload=[k for k in dataset['fields'] if k not in pk]
    n=Counter(src['delta'])
    result=dict(old=n['OLD_ONLY'],new=n['NEW_ONLY'],same_key_edits=n['CHANGED'],pk=pk,columns=payload,paired=0,
        nonkey_delta={},classes={},reused=0,original=None,old_left=n['OLD_ONLY'],new_left=n['NEW_ONLY'])
    if not result['old']:return result
    db.read_parquet(src['keys'],hive_partitioning=False).create_view('keys_',replace=True)
    q('create temp table mapping(sym varchar,role_ varchar,target varchar,level_ varchar,num varchar,reused boolean)')
    pairs=links(tag,t)
    if pairs:db.executemany('insert into mapping values (?,?,?,?,?,?)',pairs)
    fields=columns('o',pk)
    same=' and '.join('o.'+quote(k)+'=y.'+quote(k) for k in pk if k!='ticker')
    aliases='m.sym=o.ticker' if 'ticker' in pk else 'false'
    if t=='tickers':aliases+=' and m.role_=o."table" and m.num=o.permaticker'
    match='m.target=y.ticker and '+same if 'ticker' in pk else 'false'
    q(f"""create temp table oldkeys as select {fields},m.target,m.num,coalesce(m.reused,false) reused,
      coalesce(m.level_,'NO_ROLE_CHANGE') level_,y.state is not null paired from keys_ o
      left join mapping m on {aliases} left join keys_ y on y.state='NEW_ONLY' and {match}
      where o.state='OLD_ONLY'""")
    nold,nmatch=q('select count(*),countif(paired) from oldkeys').fetchone()
    check(nold==result['old'] and nmatch<=result['new'],'一对一 '+t)
    if nmatch:
        primary=','.join('target' if k=='ticker' else quote(k) for k in pk)
        check(q(f'select count(distinct ({primary})) from oldkeys where paired').fetchall()[0]==(nmatch,),'多对一')
        db.read_parquet(src['prior'],hive_partitioning=False).create_view('past',replace=True)
        db.read_parquet(list(modern),hive_partitioning=False).create_view('latest',replace=True)
        pred=' and '.join('c.'+quote(k)+'=o.'+('target' if k=='ticker' else quote(k)) for k in pk)
        ref=' and '.join('a.'+quote(k)+'=o.'+quote(k) for k in pk)
        bits="||".join("if(c."+quote(k)+" is distinct from a."+quote(k)+",'1','0')" for k in payload) or "''"
        q(f"""create temp table evidence as select {fields},{bits} diff_bits from
            oldkeys o join past a on {ref} join latest c on {pred} where o.paired""")
        check(q('select count(*) from evidence').fetchall()[0]==(nmatch,),'字段数')
        using=','.join(map(quote,pk))
        q(f'create temp table audit as select * from oldkeys left join evidence using({using})')
    else:q('create temp table audit as select *,null::varchar diff_bits from oldkeys')
    check(not q('select 1 from audit where paired<>(diff_bits is not null) or (paired and len(diff_bits)<>?) limit 1',[len(payload)]).fetchall(),'位图')
    q("""create temp view annotated as select *, case
       when paired and contains(diff_bits,'1') then 'OTHER_FIELDS_CHANGED'
       when paired then 'OTHER_FIELDS_IDENTICAL'
       when target is not null then 'NO_NEW_KEY'
       when level_='NO_CURRENT_MASTER' then 'NO_CURRENT_MASTER'
       else 'NO_ROLE_CHANGE' end result_class from audit""")
    stored=folder/'旧侧.parquet'
    q('copy (select * from annotated order by all) to ? (format parquet, compression zstd)',[str(stored)])
    db.read_parquet(str(stored),hive_partitioning=False).create_view('again',replace=True)
    for a,b in [('annotated','again'),('again','annotated')]:
        check(not q('select * from '+a+' except all select * from '+b+' limit 1').fetchall(),'写后对照')
    check(q('select count(*),count(distinct ('+','.join(map(quote,pk))+')) from again').fetchall()[0]==(nold,nold),'旧侧键')
    masks=q('select diff_bits,count(*) from again where paired group by 1').fetchall()
    result.update(original=sha(stored),paired=nmatch,classes=dict(q('select result_class,count(*) from again group by 1 order by 1').fetchall()),
        nonkey_delta={k:sum(num for mask,num in masks if mask[j]=='1') for j,k in enumerate(payload)},
        reused=q('select countif(reused) from again').fetchall()[0][0],old_left=nold-nmatch,new_left=result['new']-nmatch)
    check(sum(result['classes'].values())==nold,'闭合')
    return result

def run(tables):
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(OUT/'范围.json',freeze())
    proof=acquisition()['tables']
    check(set(tables)<=set(proof),'范围')
    receipts={}
    counts=defaultdict(Counter)
    classes=defaultdict(Counter)
    for t in tables or sorted(proof,key=lambda x:proof[x]['rows']):
        versions=archives(t)
        slots=clocks(t)
        check(set(slots)=={z['digest'] for z in versions.values()},t)
        modern=checked_manifest(t,proof)
        for tag,ref in versions.items():
            if tag=='snapshot':continue
            src=sources(t,tag,ref)
            key=tag+'-'+t
            target=OUT/key
            if not target.exists():
                with tempfile.TemporaryDirectory(dir=OUT) as tmp,connect() as d:
                    folder=Path(tmp)
                    res=build(d,t,tag,src,modern,folder)
                    save_new(folder/'回读.json',dict(binding=binding,source=src,result=res,eligible=False))
                    guard(OUT)
                    folder.rename(target)
            p=target/'回读.json'
            doc=read(p)
            r=doc['result']
            check(doc['binding']==binding and doc['source']==src and r['original']==(sha(target/'旧侧.parquet') if r['old'] else None),key)
            receipts[key]=sha(p)
            counts[tag].update({k:r[k] for k in ('old','new','same_key_edits','paired','reused','old_left','new_left')})
            classes[tag].update(r['classes'])
            print(key,r['old'],r['paired'],r['classes'],flush=True)
    if not tables:
        check(len(receipts)==len(read(OLD))==19 and sha(OUT/'范围.json')==binding and read(OUT/'范围.json')==freeze(),'版本')
        p=OUT/'所有历史键.json'
        print(p,save_new(p,dict(binding=binding,receipts=receipts,counts=counts,classes=classes,eligible=False)),dict(counts))
if __name__=='__main__':
    with external_output_lock(M/'主档沿革.lock'):run(sys.argv[1:])
