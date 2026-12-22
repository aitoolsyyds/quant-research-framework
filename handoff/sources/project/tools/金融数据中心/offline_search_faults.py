"""Offline fault cases on temporary copies. Never write to the source or an official path."""
import os,shutil,tempfile,subprocess,sys
from pathlib import Path
import duckdb
from center import guard,sha,read,check,V,ROOT
from governance import PLAN,RULE
from evidence import save_new
from offline_rebuild import assert_offline
from offline_search import OUT as INDEX,DATABASE
from offline_search_check import OUT as VERIFIED,exact,POLICY as BASE
SCRIPT=Path(__file__)
OUT=INDEX/('断网故障回放-'+sha(SCRIPT)[:16])
POLICY=dict(BASE,目标='在断网隔离的测试目录实测分区缺失、同长损坏、错误备份、中断、恢复、重复恢复及查询。',
    范围='使用 descriptions 的全部真实行与字段试验，以及一张按年分区的大表的最小分区。正式数据库、恢复库和原始文件只读。',
    输入='已验证的离线索引、两个已还原分区和独立目录验证回执。',
    输出='每种实际故障检测、拒绝和恢复前后的文件摘要与查询结果。',
    判断规则='坏副本不得覆盖目的地。中断后不读取不完整的副本，只有在副本与登记摘要完全相同时才可原子更名。重复运行时复用健康副本。',
    业务边界='仅在新建的 T7 临时目录中模拟丢失和损坏，进程退出由专用测试子进程自行触发。未真实拔盘、未耗尽卷容量。')
def eligible(path,h):
    return path.is_file() and not path.is_symlink() and sha(path)==h
def restore(root,target,src,h):
    guard(root)
    check(target.parent.resolve()==src.parent.resolve()==root.resolve(),'隔离路径')
    if eligible(target,h):return 'REUSED'
    check(eligible(src,h),'无有效副本')
    temp=root/'recover.part'
    check(not temp.is_symlink(),'禁止越界')
    if temp.exists() and not eligible(temp,h):
        partial=root/'interrupted'
        check(not partial.exists(),'旧断点未复核')
        temp.rename(partial)
    if not temp.exists():
        with src.open('rb') as a,temp.open('xb') as b:
            shutil.copyfileobj(a,b)
            b.flush();os.fsync(b.fileno())
    check(eligible(temp,h),'副本不完整')
    if target.exists():
        bad=root/'bad'
        check(not bad.exists() and not target.is_symlink(),'原件未隔离')
        os.link(target,bad)
    os.replace(temp,target)
    check(eligible(target,h),'复原失败')
    return 'RESTORED'
def exercise(name,key,part):
    guard(OUT,1<<30)
    origin=Path(part['path']);h=part['digest']
    check(eligible(origin,h),'已登记分区')
    with tempfile.TemporaryDirectory(dir=OUT) as temp:
        base=Path(temp)
        guard(base)
        target=base/'copy.parquet';backup=base/'backup.parquet';broken=base/'corrupt.parquet'
        shutil.copyfile(origin,backup)
        check(backup.stat().st_ino!=origin.stat().st_ino and eligible(backup,h),'副本')
        damaged=bytearray(backup.read_bytes())
        damaged[len(damaged)//2]^=1
        broken.write_bytes(damaged)
        check(broken.stat().st_size==origin.stat().st_size and not eligible(broken,h),'同长未发现')
        dbfile=base/'probe.duckdb'
        check(restore(base,target,backup,h)=='RESTORED','缺件')
        with duckdb.connect(str(dbfile)) as db:
            db.execute('create schema candidate')
            db.execute(f"""create view candidate.{name} as select *, 'UNVERIFIED' as _quality, '{V}' as _snapshot
                from read_parquet(['{target}'],hive_partitioning=false)""")
        def inspect():
            with duckdb.connect(str(dbfile),read_only=True) as db:
                sql=db.execute("select sql from duckdb_views() where schema_name='candidate' and view_name=?",[name]).fetchall()[0][0]
                check(exact(sql,name,[str(target)]),'视图路径')
                return db.execute(f'select count(*) from candidate.{name}').fetchall()[0][0]
        check(inspect()==part['rows'],'初始值')
        target.rename(base/'detached.parquet')
        try:inspect()
        except duckdb.IOException:pass
        else:raise ValueError('意外回落')
        shutil.copyfile(broken,target)
        check(not eligible(target,h),'损坏')
        try:restore(base,target,broken,h)
        except ValueError as exc:check(str(exc)=='无有效副本','其他异常')
        else:raise ValueError('损坏备份被接受')
        check(sha(target)==sha(broken),'拒绝时写入')
        program="""import os,sys
with open(sys.argv[1],'rb') as source,open(sys.argv[2],'xb') as draft:
    draft.write(source.read(63))
    draft.flush()
    os.fsync(draft.fileno())
    os._exit(29)"""
        outcome=subprocess.run([sys.executable,'-I','-B','-S','-c',program,str(backup),str(base/'recover.part')],check=False)
        check(outcome.returncode==29 and (base/'recover.part').stat().st_size==63 and sha(target)==sha(broken),'故障试验')
        check(restore(base,target,backup,h)=='RESTORED' and (base/'interrupted').stat().st_size==63 and
             sha(base/'bad')==sha(broken) and inspect()==part['rows'],'重启恢复')
        old=target.stat()
        check(restore(base,target,backup,h)=='REUSED' and target.stat().st_ino==old.st_ino and target.stat().st_mtime_ns==old.st_mtime_ns,'重复执行')
        check(eligible(origin,h) and eligible(target,h),'原件或目标')
        return dict(table=name,segment=key,digest=h,damaged=sha(broken),bytes=origin.stat().st_size,exit=outcome.returncode,
            interrupted_bytes=63,refused_invalid_backup=True,missing_query_denied=True,restored_rows=inspect(),second_action='REUSED')
def run():
    assert_offline(True);guard(OUT,1<<30)
    f=VERIFIED/'断网反查.json'
    check(sha(f)=='6c08f3fb825258acff69a1d0620c18e22f48bf5051ddea6bc6c47c28bbb110f6' and
        read(f)['source']==sha(INDEX/'复原.json') and read(INDEX/'复原.json')['binding']==sha(INDEX/'范围.json') and
        sha(INDEX/DATABASE)==read(INDEX/'复原.json')['sha256'],'离线来源')
    inputs=read(INDEX/'范围.json')['inputs']
    OUT.mkdir(parents=True,exist_ok=True)
    cases=[]
    for t in ('descriptions','stocks'):
        k,part=min(inputs[t]['parts'].items(),key=lambda item:(item[1]['rows'],item[0]))
        cases.append(exercise(t,k,part))
    assert_offline(True)
    p=OUT/'断网故障复核.json'
    print(p,save_new(p,dict(program=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),policy=POLICY,source=sha(f),cases=cases,
        network='DENIED',eligible=False)),[(a['table'],a['segment'],a['restored_rows']) for a in cases])
if __name__=='__main__':run()
