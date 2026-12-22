"""A09. Compare retained and restored identities as multisets and test historical restrictions."""
from pathlib import Path
from center import V,guard,sha,read,check
from evidence import save_new
from governance import PLAN,RULE
from normalize import connect
from offline_rebuild import assert_offline
from offline_identity import DEST,RESULT,EXCLUDED,POLICY as BASE
from security_sources import OUT as SRC
from security_timeline import FILES
SCRIPT=Path(__file__)
OUT=DEST/('独立复验-'+sha(SCRIPT)[:16])
PROOF=OUT/'双向逐列复核.json'
POLICY=dict(BASE,独立验收='断网只读两个版本。全列类型、重复次数、空值双向核对。单独复算区间覆盖、首末端点、重叠、角色、缺行情及未批准资格。')
def count(db,sql):return db.execute(sql).fetchone()[0]
def minus(db,a,b):return count(db,f'select count(*) from (select * from {a} except all select * from {b})')
def gaps(db,t):
    return count(db,f"""with w as (
      select security_id,valid_from::date l,valid_to::date r,eligible,known_from,known_to,
         lag(valid_to::date) over w as prev,lead(valid_from::date) over w as nxt
      from {t} window w as (partition by security_id order by valid_from,valid_to))
      select count(*) from w left join master using(security_id)
      where master.security_id is null or l is null or r is null or l>=r
        or (prev is not null and prev<>l) or (prev is null and l is distinct from start_at::date)
        or (nxt is null and r is distinct from coalesce(end_at,hi)::date+1)
        or eligible is distinct from 'NO' or known_from is distinct from '' or known_to is distinct from '' """)
def run():
    assert_offline();guard(OUT,4<<30)
    original=FILES/'区间.json';sources=SRC/'原始键/来源核对.json'
    check(sha(original)=='7dce17909be5b07293b6ab1766b9ba027c1f7146ddb389e99cc800a9665f7bde' and
        sha(sources)=='c032dcc39f17afb4a85149d7b859196e4feaaf5cf023d84e5c32950a692bcc1d' and
        sha(RESULT)=='e7dd624abf1aae380de42098d33929ab6a4ea0060f6da77ba04b7242d0c667a9','输入')
    a=read(original);b=read(sources);r=read(RESULT)
    cfg=read(DEST/'范围.json');spec=read(FILES.parent/'范围.json')
    check(sha(FILES.parent/'范围.json')==a['binding'] and sha(SRC/'规则.json')==b['rule'] and
        read(SRC/'规则.json')==cfg['origin'] and sha(DEST/'范围.json')==r['binding'] and
        spec['source']==sha(sources) and spec['types']==r['types'] and spec['directory_date']==cfg['calendar'] and
        spec['program']==cfg['programs']['security_timeline'] and cfg['network']=='DENIED' and
        cfg['excluded']==list(map(str,EXCLUDED)) and cfg['plan']==spec['plan']==sha(PLAN),'来源绑定')
    check(set(r['files'])==set(a['files'])|set(b['files']) and len(r['files'])==12 and a['counts']==r['counts'],'范围')
    check(all(sha(SCRIPT.with_name(n+'.py'))==h for n,h in cfg['programs'].items()),'恢复程序')
    rows={};checks={}
    with connect() as db:
        sql=db.execute
        for name,h in sorted(r['files'].items()):
            old=FILES/name if name in a['files'] else sources.parent/name
            ref=(a if name in a['files'] else b)['files'][name];new=DEST/name
            check(old.resolve()!=new.resolve() and sha(old)==ref and sha(new)==h,'数据文件 '+name)
            t=old.stem
            for prefix,f in [('src_',old),('',new)]:db.read_parquet(str(f),hive_partitioning=False).create_view(prefix+t)
            check(sql('describe '+t).fetchall()==sql('describe src_'+t).fetchall(),'字段 '+t)
            forward=minus(db,'src_'+t,t);reverse=minus(db,t,'src_'+t)
            check(forward==reverse==0,'多重集 '+t)
            rows[t]=dict(n=count(db,'select count(*) from '+t),columns=len(sql('describe '+t).fetchall()),
                     reference=str(old),prior=ref,restored=h,lost=forward,added=reverse)
        checks['invalid_intervals']=gaps(db,'periods')
        checks['unpriced']=count(db,'select count(*) from master where price_role is null')
        checks['missing_priced']=count(db,"select count(*) from master anti join periods using(security_id) where price_role is not null")
        checks['false_history']=count(db,"select count(*) from master join periods using(security_id) where price_role is null")
        checks['overlaps']=count(db,"select count(*) from periods a join periods b on a.security_id=b.security_id and a.valid_from<b.valid_from and a.valid_to>b.valid_from")
        checks['role_errors']=count(db,"""select count(*) from roles where (security_id is null) is distinct from ("table"='holdings_investor')
            or (security_id is not null and security_id is distinct from 'SHARADAR:'||permaticker)""")
        checks['unmatched_notices']=count(db,'select count(*) from removal anti join candidates using(accession)')
        checks['released']=count(db,'select count(*) from candidates where assignable is distinct from false')
        check(checks['unpriced']==22 and not any(v for k,v in checks.items() if k!='unpriced'),'历史边界')
        check(rows['periods']['n']==53898 and rows['master']['n']==31300 and rows['edges']['n']==731252 and rows['removal']['n']==5948,'覆盖')
        sql('create temp table negative as select * from periods')
        sql('insert into negative select * from periods limit 1')
        check(minus(db,'negative','periods')==1 and minus(db,'periods','negative')==0 and gaps(db,'negative')>0,'重复和交叠反例')
        sql('create temp table unsafe as select * from periods')
        sql("update unsafe set eligible='YES' where rowid=(select min(rowid) from unsafe)")
        check(gaps(db,'unsafe')==1 and minus(db,'unsafe','periods')==minus(db,'periods','unsafe')==1,'资格反例')
    assert_offline();OUT.mkdir(exist_ok=True,parents=True)
    result=dict(program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,restored=sha(RESULT),base=sha(original),
       sources=sha(sources),policy=POLICY,network='DENIED',tables=rows,controls=checks,
       negative=['duplicate','overlap','eligibility'],eligible=False,applied=0)
    print(save_new(PROOF,result),sum(x['n'] for x in rows.values()),checks,flush=True)
    check(read(PROOF)==result,'回读')
if __name__=='__main__':run()
