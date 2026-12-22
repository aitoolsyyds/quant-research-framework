"""A09. Offline candidate-only replay. Never change an active partition or its eligibility."""
import json,hashlib
from collections import Counter,defaultdict
from pathlib import Path
from center import V,guard,check,read,sha
from governance import RULE,PLAN,SNAP
from evidence import save_new
from normalize import connect,quote
from offline_delta_pack import BASE,PACK,MANIFEST,IDENTITY,HIDE
from offline_identity import DEST as HISTORY,POLICY as BASE_POLICY
from offline_search import OUT as SEARCH
from offline_rebuild import assert_offline
SCRIPT=Path(__file__)
DEST=BASE/('更正离线复原-'+sha(SCRIPT)[:16])
RESULT=DEST/'候选回放.json'
POLICY=dict(BASE_POLICY,目标='禁网且隔离原结果后恢复已登记候选、旧值、版本和限制。只在内存试用，撤回后整行相同。',
    范围='资产负债表 132 个判断、72 个候选字段，报价、事件、财报分项、交易代码边界和 7 个 SEC 解释位置。',
    输入='冻结候选档、原件和摘要、离线重建的主键分区及历史身份。仅处理清单内版本，不从候选反推批准。',
    输出='旧值及候选值、原行和试用行摘要、回退摘要、申报与时点、未决记录、拒绝使用标记。',
    判断规则='按表、完整主键和字段确认前像。原报、重述和窗口影响分开。边界只改相邻有效区间。原表解释不得更新供应商记录。',
    业务边界='不改库、不授予研究资格、无正式发布。供应商到达不能由 SEC 时间代填。缺来源或内容不符即停。',
    独立验收='与原库字段、旧版主键和更正记录双向核对。测试同长损坏、过时基值、重复键和误放行。',
    完成条件='候选清单和全部受影响键可恢复、可回退，其他质量治理、正式更正和独立介质恢复另验。')
def restricted():
    assert_offline(True)
    for p in HIDE:
        try:p.stat()
        except PermissionError:continue
        raise ValueError('未禁读 '+str(p))
def fingerprint(row):
    return hashlib.sha256(json.dumps(row,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()
def switch(row,changes,undo=False):
    seen=set();out=row.copy()
    for x in changes:
        field=x['field'];old,new=x['old'],x['new']
        if undo:old,new=new,old
        check(field not in seen and field in row and row[field]==old and old!=new and
            not x['eligible'] and not x['applied'] and x['vendor_arrival'] is None,'拒绝 '+field)
        seen.add(field);out[field]=new
    return out
def candidates(db):
    changes=[];inv=read(SNAP)
    def add(t,key,field,old,new,unit,basis,source,filing,accepted=None):
        check(len(key)==len(inv[t]['pk']) and field in inv[t]['fields'] and field not in inv[t]['pk'] and
            None not in [old,new,unit,filing],'字段')
        changes.append(dict(table=t,key=key,field=field,old=str(old),new=str(new),unit=unit,basis=basis,
            source=source,filing=filing,accepted=accepted,vendor_arrival=None,eligible=False,applied=False))
    x=read(PACK/'price.json');check(not x['published'],'报价')
    add('stocks',[x['ticker'],x['date']],x['field'],x['old'],x['new'],x['unit'],'PRICE','price.json',x['evidence']['url'])
    for k in read(PACK/'events.json')['patches']:
        x=read(PACK/(k+'.json'))
        check(not x['eligible'] and not x['published'],'事件资格')
        add('events',[x['date'],x['ticker']],x['field'],x['old'],x['new'],x['unit'],'EVENT',k+'.json',x['accession'])
    vintages=read(PACK/'vintages.json')['rows']
    base={(*x['key'],x['field']):x for x in vintages}
    check(len(base)==len(vintages)==132,'版本')
    for v in db.execute("select * from read_parquet(?) order by all",[str(PACK/'balance_changed.parquet')]).fetchall():
        key=list(v[:4]);field,old,new,filing,accepted,form=v[4:10]
        original=base.get((*key,field))
        check(v[-1]=='HOLD' and v[-3]==old and
            ((form=='ORIGINAL' and original and original['old']==old and original['scope']=='SUPPORTED_ORIGINAL' and original['candidate']==new and original['accession']==filing)
            or (form=='AMENDED' and original is None and key[2:]==['2025-03-31','2025-03-31'] and key[0]=='ASBP' and key[1] in ('MRQ','MRT') and filing=='0001641172-25-023566')),'版本 '+str(key))
        add('fundamentals',key,field,old,new,v[-2],form,'balance_changed.parquet',filing,accepted)
    a=read(PACK/'adtx.json')
    for x in a['changes']:
        check(not x['eligible'] and x['effective'] is None,'生效')
        add('fundamentals',x['key'],x['field'],x['old'],x['new'],x['unit'],x['basis'],'adtx.json',a['filing'],a['sec_received_utc'])
    for v in read(PACK/'proposal.json')['items'].values():
        x=v['proposal'];check(x['available'] is None,'可用')
        add('fundamentals',x['key'][:-1],x['key'][-1],x['old'],x['new'],x['currency'],'PROPOSAL','proposal.json',x['filing'],x['accepted'])
    check(len(changes)==len({(a['table'],*a['key'],a['field']) for a in changes})==94,'字段总数')
    return changes,vintages
def restore(db,items,history):
    ref=SEARCH/'复原.json';cfg=SEARCH/'范围.json'
    check(sha(ref)=='fcc6e58ff320d4e56ae5de480d94829757f76cbf38aac0f2694f41cff72a4a76' and sha(cfg)==read(ref)['binding'],'离线数据')
    manifest=read(cfg)['inputs'];inv=read(SNAP);groups=defaultdict(list);parts={};effects=[]
    for x in items:groups[(x['table'],*x['key'])].append(x)
    # Also check rejected and pending versions. No proposal is promoted by this join.
    for v in history:groups[('fundamentals',*v['key'])]
    for pk,changes in sorted(groups.items()):
        t=pk[0];keys=inv[t]['pk'];year=pk[1+keys.index('date')][:4]
        r=manifest[t]['parts']['year='+year];path=r['path']
        if path not in parts:
            check(Path(path).resolve().is_relative_to((BASE/t).resolve()) and sha(Path(path))==r['digest'],'离线分区')
            parts[path]=r['digest']
        sql='select * from read_parquet(?,hive_partitioning=false) where '+' and '.join(quote(k)+'=?' for k in keys)
        q=db.execute(sql,[path,*pk[1:]]);cols=[c[0] for c in q.description];row,=q.fetchall()
        check(cols==inv[t]['fields'],'源字段')
        before=dict(zip(cols,row))
        if t=='fundamentals':
            for x in history:
                if x['key']==list(pk[1:]):check(before[x['field']]==x['old'],'历史字段 '+str(pk))
        after=switch(before,changes);undo=switch(after,changes,True)
        check(undo==before and {k for k in before if before[k]!=after[k]}=={x['field'] for x in changes},'回滚范围')
        effects.append(dict(key=list(pk),before=fingerprint(before),trial=fingerprint(after),rollback=fingerprint(undo),
            fields=sorted(x['field'] for x in changes),eligible=False))
    return parts,effects
def boundaries(db):
    path=HISTORY/'periods.parquet'
    check(sha(path)==read(IDENTITY)['tables']['periods']['restored'],'区间')
    changes=read(PACK/'更正.json')
    for x in changes.values():
        rows=db.execute("""select security_id,symbol_hint,valid_from,valid_to,known_from,eligible
            from read_parquet(?) where security_id=? and (valid_from=? or valid_to=?) order by valid_from""",
            [str(path),x['security'],x['old'],x['old']]).fetchall()
        base=[list(r) for r in rows]
        check(base==x['base'] and len(base)==2 and base[0][2]<x['revised']<base[1][3] and
            base[0][3]==base[1][2]==x['old'] and x['known_at'] is None and not x['eligible'],'边界')
        base[0][3]=base[1][2]=x['revised'];check(base==x['adjusted'],'试用')
        base[0][3]=base[1][2]=x['old'];check(base==x['base'],'撤销')
    return changes
def run():
    guard(DEST,3<<30);restricted()
    check(sha(MANIFEST)=='e351e23f45ba785740b695cf61a0f870db06a8da6db40b4921e1f126fa753767','输入包')
    cfg=read(MANIFEST)
    check(cfg['inventory']==sha(SNAP) and cfg['plan']==sha(PLAN) and cfg['identity']==sha(IDENTITY) and
        cfg['launcher']==sha(SCRIPT.with_name('rebuild_deltas.py')) and cfg['program']==sha(SCRIPT.with_name('offline_delta_pack.py'))
        and all(sha(PACK/n)==x['digest'] for n,x in cfg['payload'].items()) and all(sha(Path(p))==h for p,h in cfg['raw'].items()),'原件')
    with connect() as db:
        fields,hist=candidates(db)
        parts,effects=restore(db,fields,hist)
        edges=boundaries(db)
    views=read(PACK/'interpretations.json')['interpretations']
    check(len(views)==7 and all(not x['vendor_change'] and not x['eligible'] and not x['applied'] for x in views),'原表隔离')
    result=dict(program=sha(SCRIPT),source=sha(MANIFEST),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,network='DENIED',
        fields=fields,history=hist,parts=parts,effects=effects,boundaries=edges,statements=views,eligible=False,applied=0)
    restricted();DEST.mkdir(exist_ok=True,parents=True)
    print(save_new(RESULT,result),len(effects),len(parts),Counter(x['basis'] for x in fields),flush=True)
    check(read(RESULT)==result,'恢复读回')
if __name__=='__main__':run()
