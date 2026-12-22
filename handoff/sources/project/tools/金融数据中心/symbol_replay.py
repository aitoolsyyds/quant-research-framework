"""Independent inverse reconciliation from archived masters and delta keys. Does not authorize a symbol merge."""
from collections import defaultdict,Counter
from pathlib import Path
import json,zipfile
from center import M,V,read,sha,guard,check,external_output_lock
from governance import WORK,PLAN,RULE,SNAP
from evidence import save_new
from normalize import connect,quote
from asof_evidence import open_archive
from symbol_sources import OUT as REG
from symbol_delta import OUT as SRC,POLICY as BASE
from version_delta import OUT as DELTA
from vintage_restore import OUT as HIS
from field_lookup import Review
SCRIPT=Path(__file__)
OUT=WORK/'代码变化独立复核'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='从重建后的主档反向推回历史代码，独立核对证券角色、SEC 符号列表、旧新主键和原文差异。',
    判断规则='独立多重集和字典逐键比较。只变 lastupdated 与其他变动分列。SEC 旧码、新码、兼有和未知均保留原件引用。',
    输入='三份复原主档，两次 SEC submissions 主文件，历史差异键及对应旧值，当前标准分区，单侧键回执。',
    输出='版本对账、SEC 参照、各类变动、未复权收盘价例外。无权限或验证缺口按原状态保留。',
    独立验收='从新侧逆向映射。独立分组计数和逐条字段原文对照。对多码、复用、缺行、空字段和错误位图作反例测试。')

def pins():
    paths=[REG/'主档比对.json',SRC/'所有历史键.json']
    check([sha(p) for p in paths]==['2a2f7e3455a2425c968a2d56bdb32c1626dca114c49507f7dc2e927fe51ba4e5',
        'ea48a5ffca5f09fde1b5c7ef02c9c4dd05d8e21777c5869811f687996311a5a5'],'固定回执')
    ref=read(paths[1])
    check(sha(SRC/'范围.json')==ref['binding'] and all(sha(REG/f)==h for f,h in read(paths[0])['files'].items()),'版本来源')
    for f,h in ref['receipts'].items():
        p=SRC/f/'回读.json'
        r=read(p)
        check(sha(p)==h and r['binding']==ref['binding'] and not r['eligible'],'表证据')
        if r['result']['old']:check(sha(p.parent/'旧侧.parquet')==r['result']['original'],'原始集')
    return dict(plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,program=sha(SCRIPT),
        source={str(p):sha(p) for p in paths},inventory=sha(SNAP),history=sha(HIS/'全表还原.json'))

def master():
    versions=read(REG/'范围.json')['masters']
    cols='name,ticker,exchange,isdelisted,category,secfilings,cusips,figi'
    dbs={}
    with connect() as db:
        for version,meta in versions.items():
            open_archive(db,'tickers',meta['digest'])
            rows=db.sql('select "table",permaticker,'+cols+' from archive_rows').fetchall()
            dbs[version]={(r[0],r[1]):tuple(r[2:]) for r in rows}
            check(len(dbs[version])==len(rows),'主档不唯一')
    new=dbs['snapshot']
    lookup={}
    for label in ['base','additional']:
        data=read(REG/(label+'.json'))
        old=dbs[label]
        diff={k:(old.get(k),new.get(k)) for k in set(old)|set(new) if old.get(k)!=new.get(k)}
        def values(x):return None if x is None else tuple(x[k] for k in cols.split(','))
        rows={(x['role'],x['number']):(values(x['before']),values(x['after'])) for x in data['changes']}
        check(len(rows)==len(data['changes']) and rows==diff,'主档字段差异')
        by_code={x[1]:n for (role,n),x in old.items() if role!='holdings_investor'}
        late={x[1]:n for (role,n),x in new.items() if role!='holdings_investor'}
        clash={c:[n,late[c]] for c,n in by_code.items() if c in late and n!=late[c]}
        check(clash==data['reused'],'异号复用')
        routes=[]
        for (role,num),(a,b) in diff.items():
            if role=='holdings_investor' or not a or (b and a[1]==b[1]):continue
            routes.append((role,num,a[1],b[1] if b else None,a[1] in clash))
        lookup[label]=routes
    return lookup

def profile():
    rows=[v for tag in ('base','additional') for v in read(REG/(tag+'.json'))['changes'] if v['sec_review']]
    ciks={r[k]['cik'] for r in rows for k in ('before','after') if r[k] and r[k]['cik']}
    both=[]
    for f,book in zip(('SEC初次.json','SEC后续.json'),read(REG/'范围.json')['sec']):
        entries=read(REG/f)
        check(set(entries)==ciks and sha(Path(book['path']))==book['sha256'],'SEC 范围')
        with zipfile.ZipFile(book['path']) as archive:
            for c,record in entries.items():
                member='CIK'+c+'.json'
                if record is None:
                    check(member not in archive.NameToInfo,'漏读')
                    continue
                with archive.open(member) as raw:
                    doc=json.load(raw)
                check(member==record['member'] and str(doc['cik']).zfill(10)==c and archive.getinfo(member).CRC==record['crc']
                      and [doc.get(k) for k in ('name','tickers','exchanges','formerNames')]==[record[k] for k in ('name','symbols','venues','former')],'SEC 行')
        both.append(entries)
    aliases={}
    for v in rows:
        if v['status']!='RENAMED' or v['role']=='holdings_investor':continue
        a,b=v['before'],v['after']
        c=a['cik']
        old,new=a['ticker'],b['ticker']
        def seen(index):
            if not c or c!=b['cik'] or not index.get(c):return 'UNRESOLVED'
            codes=index[c]['symbols'] or []
            return ('BOTH' if new in codes else 'OLD') if old in codes else ('NEW' if new in codes else 'NEITHER')
        k=v['number']
        val=dict(previous=old,current=new,cik=c,earlier=seen(both[0]),later=seen(both[1]),
            reuses=v['reused_by'],actions=v['change_dates'],eligible=False)
        check(aliases.setdefault(k,val)==val,'代码多解')
    return dict(ciks=len(ciks),missing=[sum(v is None for v in p.values()) for p in both],
        with_symbols=[sum(bool(v and v['symbols']) for v in p.values()) for p in both],
        by_symbol=aliases,later=Counter(item['later'] for item in aliases.values()))

def reverse(routes,t,pk):
    # Invert only the specific role. General tables have no dedicated role in the original master.
    forward={}
    back={}
    if 'ticker' not in pk:return forward,back
    for role,num,o,c,reuse in routes:
        if t in {'insiders','stocks','funds','fundamentals'} and role!=t:continue
        group=(role,num) if t=='tickers' else ()
        ident=(o,*group)
        info=(c,num,reuse)
        check(forward.setdefault(ident,info)==info,'模糊来源')
        if c:check(back.setdefault((c,*group),o)==o,'模糊目标')
    return forward,back

def location(key,pk):
    return (key[pk.index('ticker')],*(key[pk.index(x)] for x in ('table','permaticker') if x in pk)) if 'ticker' in pk else ()

def by_key(cursor,pklen):
    result={}
    while True:
        rows=cursor.fetchmany(4096)
        if not rows:break
        for r in rows:
            key=r[:pklen]
            check(key not in result,'多行')
            result[key]=r[pklen:]
    return result

def compare(before,after):
    check(len(before)==len(after),'字段缺失')
    return ''.join('1' if a!=b else '0' for a,b in zip(before,after))

def check_pair(name,routes,review):
    folder=SRC/name
    report=read(folder/'回读.json')
    src=report['source']
    stats=report['result']
    t=src['table']
    tag=src['version_label']
    spec=read(SNAP)[t]
    pk=spec['pk']
    cols=[k for k in spec['fields'] if k not in pk]
    check(cols==stats['columns'] and pk==stats['pk'],'schema')
    history=HIS/t/src['ref']['digest']
    delta=DELTA/t/src['ref']['digest']
    check(sha(history/'还原.json')==src['proof'] and sha(delta/'版本差异.json')==src['pair'],'归档')
    keys=[]
    overlay=[]
    for n,h in read(delta/'版本差异.json')['parts'].items():
        p=delta/n/'回读.json'
        k=delta/n/'键.parquet'
        check(sha(p)==h and sha(k)==read(p)['digest'],'旧键')
        keys.append(str(k))
        if read(p)['delta'].get('OLD_ONLY'):
            q=history/n/'旧行.parquet'
            s=history/n/'回读.json'
            check(sha(s)==read(history/'还原.json')['parts'][n] and sha(q)==read(s)['payload'],'旧值')
            overlay.append(str(q))
    forward,back=reverse(routes[tag],t,pk)
    pair={}
    keys_sql=','.join(map(quote,pk))
    with connect() as db:
        q=db.execute
        records=by_key(q("select "+keys_sql+",state from read_parquet(?,hive_partitioning=false) where state in ('OLD_ONLY','NEW_ONLY')",[keys]),len(pk))
        old={k for k,state in records.items() if state==('OLD_ONLY',)}
        new=set(records)-old
        check(len(old)==stats['old'] and len(new)==stats['new'],'范围')
        for k in new:
            code=back.get(location(k,pk))
            if code is None:continue
            y=list(k)
            y[pk.index('ticker')]=code
            z=tuple(y)
            if z in old:
                check(z not in pair and k!=z,'反查多解')
                pair[z]=k
        check(len(pair)==len(set(pair.values()))==stats['paired'],'配对')
        left=old-set(pair)
        right=new-set(pair.values())
        check(len(left)==stats['old_left'] and len(right)==stats['new_left'],'余集')
        if not old:return dict(old=0,new=len(new),paired=0,left=0,right=len(right),analysis={},exceptions=[])
        detail=by_key(q("select "+keys_sql+",target,num,reused,paired,diff_bits,result_class from read_parquet(?)",[str(folder/'旧侧.parquet')]),len(pk))
        check(set(detail)==old,'旧键逐条')
        for k,(sym,num,used,paired,bits,cat) in detail.items():
            check((sym,num,used)==forward.get(location(k,pk),(None,None,False)) and paired==(k in pair),'关联维度')
            if not paired:
                expect='NO_NEW_KEY' if sym else 'NO_CURRENT_MASTER' if num else 'NO_ROLE_CHANGE'
                check(bits is None and cat==expect,'未配对原因')
        analysis=Counter()
        exceptions=[]
        if pair:
            latest=[]
            for a in review.cfg['parts'].values():
                if a['table']==t:
                    check(sha(Path(a['path']))==a['sha256'],'当前分区')
                    latest.append(a['path'])
            subset=keys_sql+','+','.join(map(quote,cols))
            def observed(files,tickers):
                cursor=q('select '+subset+' from read_parquet(?,hive_partitioning=false) where ticker=any(?)',[files,sorted(tickers)])
                return by_key(cursor,len(pk))
            pos=pk.index('ticker')
            raw=observed(overlay,{k[pos] for k in pair})
            updated=observed(latest,{k[pos] for k in pair.values()})
            for k,z in sorted(pair.items()):
                mask=compare(raw[k],updated[z])
                changed=[c for c,flag in zip(cols,mask) if flag=='1']
                category='OTHER_FIELDS_CHANGED' if changed else 'OTHER_FIELDS_IDENTICAL'
                check(detail[k][4:]==(mask,category),'逐列差异')
                analysis['NO_PAYLOAD_CHANGE' if not changed else 'UPDATE_TIME_ONLY' if changed==['lastupdated'] else 'OTHER_CHANGES']+=1
                if t in ('stocks','funds') and 'closeunadj' in changed:
                    exceptions.append(dict(before=list(k),after=list(z),old=dict(zip(cols,raw[k])),new=dict(zip(cols,updated[z]))))
        return dict(old=len(old),new=len(new),paired=len(pair),left=len(left),right=len(right),analysis=analysis,exceptions=exceptions)

def controls():
    def must_fail(call):
        try:call()
        except ValueError:return
        raise AssertionError('未拒绝')
    must_fail(lambda:compare(('0','1'),('0',)))
    must_fail(lambda:reverse([('stocks','1','A','B',False),('stocks','2','X','B',False)],'stocks',['ticker']))
    check(compare(('',None,'1','0'),('0','','1.0','0'))=='1110','无值、缺值与精度')
    check(reverse([('insiders','1','A','B',False)],'stocks',['ticker'])==({},{}),'角色隔离')
    return 4

def run(selected):
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(OUT/'范围.json',pins())
    routes=master()
    sec=profile()
    sec_ref=save_new(OUT/'证券参照.json',sec)
    review=Review()
    results={}
    counts=defaultdict(Counter)
    types=defaultdict(Counter)
    for name in read(SRC/'所有历史键.json')['receipts']:
        if selected and name not in selected:continue
        p=OUT/(name+'.json')
        r=check_pair(name,routes,review)
        results[name]=save_new(p,dict(version=RULE,binding=binding,summary=r,eligible=False))
        label=name.split('-')[0]
        counts[label].update({k:r[k] for k in ('old','new','paired','left','right')})
        types[label].update(r['analysis'])
        print(name,r['analysis'],len(r['exceptions']),flush=True)
    check(set(selected)<=set(results),'未知版本')
    if selected:return
    check(len(results)==19 and pins()==read(OUT/'范围.json'),'版本漂移')
    p=OUT/'独立对照.json'
    obj=dict(binding=binding,plan=sha(PLAN),version=RULE,snapshot=V,outputs=results,sec=sec_ref,
             counts=counts,types=types,controls=controls(),eligible=False)
    print(p,save_new(p,obj),dict(counts),dict(types),sec['later'],flush=True)
if __name__=='__main__':
    import sys
    with external_output_lock(M/'代码变动独立.lock'):run(sys.argv[1:])
