"""Run in a clean isolated interpreter. Load only the program bundle and packaged DuckDB."""
from pathlib import Path
import hashlib, json, sys, unittest, io, socket, errno, sqlite3, tempfile, shutil, os

def ensure(ok,reason):
    if not ok:raise RuntimeError(reason)

def digest(path):
    with path.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()

def run():
    root=Path(__file__).resolve().parents[2]
    manifest=root/'bundle.json'
    ensure(sys.flags.isolated and sys.flags.no_site and sys.dont_write_bytecode,'isolation')
    ensure(digest(manifest)==sys.argv[1],'wrong bundle')
    cfg=json.loads(manifest.read_text())
    for name,h in cfg['files'].items():
        entry=root/name
        ensure(entry.resolve().is_relative_to(root) and digest(entry)==h,'file hash '+name)
    with socket.socket() as s:
        ensure(s.connect_ex(('127.0.0.1',9)) in (errno.EPERM,errno.EACCES),'network enabled')
    sys.path[:0]=[str(Path(__file__).parent),str(root/'packages')]
    import duckdb, _duckdb, center, quant_results_volume, test_acquire, governance
    for module in (duckdb,_duckdb,center,quant_results_volume,governance,test_acquire):
        ensure(Path(module.__file__).resolve().is_relative_to(root),'unarchived import '+module.__name__)
    ensure(duckdb.__version__==cfg['duckdb'] and sys.version==cfg['python'],'runtime')
    center.guard(root)
    ensure(governance.bind()==center.read(governance.PLAN)['binding'],'frozen plan')
    suite=unittest.defaultTestLoader.loadTestsFromTestCase(test_acquire.Cases)
    names=[x._testMethodName for x in suite]
    runner=unittest.TextTestRunner(stream=io.StringIO()).run(suite)
    if not runner.wasSuccessful():
        raise RuntimeError(str(runner.failures+runner.errors)[:900])
    ensure(runner.testsRun==len(names)>=8 and not runner.skipped,'incomplete tests')
    with tempfile.TemporaryDirectory(dir=root.parent) as tmp:
        dest=Path(tmp)/'trial'
        src=root/'tools/金融数据中心/执行手册.md'
        shutil.copyfile(src,dest)
        h=digest(src)
        ensure(digest(dest)==h,'initial recovery')
        with dest.open('r+b') as f:f.write(b'X')
        ensure(digest(dest)!=h and dest.stat().st_size==src.stat().st_size,'corruption undetected')
        shutil.copyfile(src,dest)
        ensure(digest(dest)==h,'repair failed')
        with duckdb.connect(config={'temp_directory':tmp,'threads':2,'memory_limit':'1GB'}) as db:
            stats={}
            for table,row in center.read(governance.SNAP).items():
                m=center.read(center.O/'02_标准化数据'/table/center.V/'manifest.json')
                number=db.execute('select count(*) from read_parquet(?,hive_partitioning=false)',[list(m['files'])]).fetchall()[0][0]
                ensure(number==m['rows'],'query count')
                stats[table]=number
            data=center.read(center.O/'02_标准化数据/fundamentals'/center.V/'manifest.json')
            dims=db.execute('select dimension,count(*) from read_parquet(?,hive_partitioning=false) group by 1 order by 1',[list(data['files'])]).fetchall()
            ensure(len(dims)==6 and sum(r[1] for r in dims)==stats['fundamentals'],'dimension count')
    print(json.dumps(dict(network='DENIED',package_isolated=True,tests=names,repair='copy of manual',counts=stats,dimensions=dict(dims))))
if __name__=='__main__':run()
