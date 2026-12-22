"""Independent read-only comparison to retained candidates, original partitions, and negative cases."""
from collections import Counter,defaultdict
import hashlib,json,tempfile
from pathlib import Path
from center import O,V,guard,check,sha,read
from normalize import connect,quote
from governance import PLAN,RULE,SNAP
from offline_delta_pack import PACK,MANIFEST,collect
from offline_delta_restore import RESULT,DEST,POLICY as BASE,switch
from offline_rebuild import assert_offline
from evidence import save_new
SCRIPT=Path(__file__)
OUT=DEST/('独立复核-'+sha(SCRIPT)[:16])
PROOF=OUT/'核验.json'
POLICY=dict(BASE,独立验收='只读原始候选档和原标准分区，按完整主键取回全部字段。逆向按字段重建试验值，再按前像撤销。另核原报、修订、未采纳位置和三个交易代码的生效日。')
def fingerprint(row):
    return hashlib.sha256(json.dumps(row,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()
def expected(db,files,r):
    def src(n):return Path(files[n]['path'])
    def get(n):return read(src(n))
    def item(table,key,field,old,new,unit,evidence,basis,source,stamp=None):
        return (table,tuple(key),field,str(old),str(new),unit,evidence,basis,source,stamp)
    entries=[]
    p=get('price.json')
    entries.append(item('stocks',[p['ticker'],p['date']],p['field'],p['old'],p['new'],p['unit'],p['evidence']['url'],'PRICE','price.json'))
    for n in get('events.json')['patches']:
        x=get(n+'.json')
        entries.append(item('events',[x['date'],x['ticker']],x['field'],x['old'],x['new'],x['unit'],x['accession'],'EVENT',n+'.json'))
    rows=db.execute("""select ticker,dimension,date,reportperiod,field,original,replacement,unit_code,
        accession,vintage,sec_accepted_utc from read_parquet(?)""",[str(src('balance_changed.parquet'))]).fetchall()
    for a in rows:entries.append(item('fundamentals',a[:4],*a[4:10],'balance_changed.parquet',a[10]))
    ad=get('adtx.json')
    for x in ad['changes']:
        entries.append(item('fundamentals',x['key'],x['field'],x['old'],x['new'],x['unit'],ad['filing'],x['basis'],'adtx.json',ad['sec_received_utc']))
    for y in get('proposal.json')['items'].values():
        x=y['proposal'];entries.append(item('fundamentals',x['key'][:4],x['key'][4],x['old'],x['new'],x['currency'],x['filing'],'PROPOSAL','proposal.json',x['accepted']))
    observed=[(x['table'],tuple(x['key']),x['field'],x['old'],x['new'],x['unit'],x['filing'],x['basis'],x['source'],x['accepted']) for x in r['fields']]
    check(Counter(observed)==Counter(entries) and len(entries)==len({v[:3] for v in entries})==94,'候选全集')
    check(r['statements']==get('interpretations.json')['interpretations'] and r['history']==get('vintages.json')['rows']
         and r['boundaries']==get('更正.json'),'附加层')
    original={(*x['key'],x['field']) for x in r['history'] if x['scope']=='SUPPORTED_ORIGINAL'}
    other={(*x['key'],x['field']) for x in r['history'] if x['scope']!='SUPPORTED_ORIGINAL'}
    corrected={(*x[1],x[2]) for x in entries if x[7]=='ORIGINAL'}
    adjusted={(*x[1],x[2]) for x in entries if x[7]=='AMENDED'}
    check(original==corrected and len(original)==len(other)==66 and len(adjusted)==6 and
        not adjusted.intersection(original|other) and not other.intersection(corrected),'版本隔离')
    check(all(not x['eligible'] and not x['applied'] and x['vendor_arrival'] is None for x in r['fields']),'未获资格')
    return entries
def compare(db,entries,r):
    index=O/'05_检索与数据接口/候选目录.json'
    check(sha(index)=='13025cd419b4815099a97299d6a2bd5a92129dff67299c80dd2f10df8360c970','原库')
    src=read(index);parts={};batches=defaultdict(set);changes=defaultdict(dict)
    for table,key,col,old,new,*rest in entries:changes[(table,*key)][col]=(old,new)
    for x in r['history']:changes[('fundamentals',*x['key'])]
    inv=read(SNAP)
    for t,*key in changes:
        pk=inv[t]['pk'];batches[(t,key[pk.index('date')][:4])].add(tuple(key))
    tests={tuple(x['key']):x for x in r['effects']}
    check(len(tests)==len(r['effects']) and changes.keys()==tests.keys(),'整行范围')
    examined=0
    for (t,yr),keys in sorted(batches.items()):
        path=O/'02_标准化数据'/t/V/'manifest.json';m=read(path)
        check(sha(path)==src['manifests'][t] and m['primary_key']==inv[t]['pk'] and m['fields']==inv[t]['fields'],'字段')
        files=[p for p in m['files'] if 'year='+yr in Path(p).parts]
        check(files and all(sha(Path(p))==m['files'][p] for p in files),'原分区')
        parts.update({p:m['files'][p] for p in files})
        pk=m['primary_key'];names=','.join(map(quote,pk));args=','.join('('+','.join('?' for k in pk)+')' for _ in keys)
        query=f"""select f.* from read_parquet(?,hive_partitioning=false) f join (values {args}) k({names}) using({names})"""
        cur=db.execute(query,[files,*[v for key in sorted(keys) for v in key]])
        cols=[c[0] for c in cur.description];base=cur.fetchall()
        check(cols==m['fields'] and len(base)==len(keys),'行覆盖')
        for row in base:
            before=dict(zip(cols,row));key=tuple(before[n] for n in pk);keys.remove(key)
            full=(t,*key);test=tests[full];pairs=changes[full]
            check(all(before[c]==v[0] for c,v in pairs.items()) and test['fields']==sorted(pairs),'前像')
            if t=='fundamentals':
                check(all(before[x['field']]==x['old'] for x in r['history'] if x['key']==list(key)),'旧报与待核')
            trial=before|{c:vals[1] for c,vals in pairs.items()};undo=trial|{c:vals[0] for c,vals in pairs.items()}
            check(before==undo and fingerprint(undo)==test['rollback']==test['before'] and fingerprint(trial)==test['trial']
                 and (trial!=before)==bool(pairs) and not test['eligible'],'回退')
            examined+=len(cols)
        check(not keys,'缺键')
    return parts,examined
def controls():
    good=dict(field='a',old='1',new='2',applied=False,eligible=False,vendor_arrival=None)
    row={'a':'1','b':'3'}
    check(switch(switch(row,[good]),[good],True)==row,'正常反例')
    for bad in [[good,good],[dict(good,old='0')],[dict(good,eligible=True)],[dict(good,applied=True)],[dict(good,field='missing')]]:
        try:switch(row,bad)
        except ValueError:continue
        raise ValueError('未拒绝失效变更')
    with tempfile.TemporaryDirectory(dir=DEST) as tmp:
        data=(PACK/'price.json').read_bytes();p=Path(tmp)/'probe'
        p.write_bytes(data[:-1]+bytes([data[-1]^1]))
        check(p.stat().st_size==len(data) and sha(p)!=read(MANIFEST)['payload']['price.json']['digest'],'损坏识别')
    return ['duplicate','stale','eligible','applied','missing','same_length']
def run():
    assert_offline();guard(OUT,4<<30)
    check(sha(RESULT)=='b90bc913ee35bb562ac26f43231ca7e45ec869eb8b3c595bc58d50b19746e2ce','回放文件')
    r=read(RESULT);cfg=collect()
    check(sha(MANIFEST)==r['source'] and cfg==read(MANIFEST) and all(sha(PACK/n)==x['digest'] for n,x in cfg['payload'].items())
        and all(sha(Path(p))==h for p,h in r['parts'].items()) and not r['eligible'] and not r['applied'],'绑定')
    with connect() as db:
        entries=expected(db,cfg['payload'],r);parts,examined=compare(db,entries,r)
    assert_offline()
    summary=dict(source=sha(RESULT),program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,policy=POLICY,
        controls=controls(),parts=parts,cells=examined,affected=sum(bool(x['fields']) for x in r['effects']),rows=len(r['effects']),
        counts=dict(Counter(x['table'] for x in r['fields'])),vintages=dict(Counter(x['scope'] for x in r['history'])),
        network='DENIED',eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,summary),summary['counts'],examined,summary['affected'],flush=True)
    check(read(PROOF)==summary,'读回')
if __name__=='__main__':run()
