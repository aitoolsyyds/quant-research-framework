"""A11 worker. Only the fresh environment and the frozen recovery package may be imported."""
from pathlib import Path
import hashlib,sys,json,os,site,sqlite3
def check(ok,why):
    if not ok:raise ValueError(why)
def digest(p):
    with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def run():
    rt=Path(sys.prefix)
    base=Path(__file__).resolve().parent
    check(sys.flags.isolated and sys.dont_write_bytecode and not site.ENABLE_USER_SITE and
          rt!=Path(sys.base_prefix) and rt==base/'environment' and Path(sys.executable).resolve().is_relative_to(rt),'independent venv')
    cfg_path=base/'scope.json'
    check(digest(cfg_path)==sys.argv[1],'scope')
    cfg=json.loads(cfg_path.read_text())
    check(digest(Path(__file__))==cfg['worker'] and sys.version==cfg['python'],'worker')
    lib=Path(site.getsitepackages()[0])
    code=base/'tools/金融数据中心'
    check(lib.is_relative_to(rt) and (lib/'duckdb').is_dir(),'isolated package')
    for name,h in cfg['files'].items():
        p=lib/name[9:] if name.startswith('packages/') else base/name
        check(p.resolve().is_relative_to(base) and digest(p)==h,'runtime hash '+name)
    for p in sys.argv[3:]:
        try:Path(p).stat()
        except PermissionError:continue
        raise RuntimeError('missing isolation')
    sys.path.insert(0,str(code))
    import duckdb,_duckdb,center,quant_results_volume,offline_rebuild as recovery,governance
    for m in (duckdb,_duckdb,center,quant_results_volume,recovery,governance):
        check(Path(m.__file__).resolve().is_relative_to(base),'package origin')
    check(duckdb.__version__==cfg['duckdb'] and sqlite3.sqlite_version==cfg['sqlite'] and
        center.V==cfg['snapshot'] and governance.RULE==cfg['version'] and digest(governance.PLAN)==cfg['plan']
        and digest(governance.SNAP)==cfg['inventory'],'environment and version')
    center.guard(base,10<<30);recovery.assert_offline(True)
    recovery.RECOVERY=base/'scratch'
    table=sys.argv[2];item=center.read(governance.SNAP)[table]
    expected=cfg['sources'][table]
    receipt=recovery.rebuild(table,item,expected)
    root=recovery.RECOVERY/recovery.revision()/table
    state=center.read(root/'rebuild.json');refs=state['parts']
    files=[str(root/r['file']) for r in refs.values()]
    check(all(Path(p).resolve().is_relative_to(root) for p in files),'wrong target')
    with duckdb.connect(config={'threads':3,'memory_limit':'3GB','temp_directory':str(base/'spill'),
                'autoinstall_known_extensions':False,'autoload_known_extensions':False}) as db:
        rel=db.read_parquet(files,hive_partitioning=False)
        check(rel.columns==item['fields'] and set(map(str,rel.types))=={'VARCHAR'},'types')
        rel.create_view('v')
        fields=item['fields'];keys=item['pk'];pk=','.join('"'+n+'"' for n in keys)
        group='"dimension"' if table=='fundamentals' else '"table"' if 'table' in fields else 'left("date",4)' if 'date' in fields else 'left("ticker",1)'
        sql=db.execute
        counts=sql('select '+group+',count(*) from v group by 1 order by 1 nulls first').fetchall()
        check(sum(r[1] for r in counts)==expected['rows'],'query coverage')
        data=[]
        for order in ['asc','desc']:
            first=sql('select * from v order by '+(','.join('"'+k+'" '+order+' nulls first' for k in keys+sorted(set(fields)-set(keys))))+' limit 2').fetchall()
            for row in first:
                args=[row[fields.index(k)] for k in keys]
                where=' and '.join('"'+k+'" is not distinct from ?' for k in keys)
                values=sql('select * from v where '+where+' order by all',args).fetchall()
                check(row in values,'lookup')
                data.append(dict(key=args,n=len(values),digest=hashlib.sha256(json.dumps(values).encode()).hexdigest()))
    recovery.assert_offline(True)
    center.write(base/'probe.json',dict(scope=sys.argv[1],table=table,build=receipt,parts=len(files),groups=counts,
       probes=data,executable=digest(Path(sys.executable)),sqlite=sqlite3.sqlite_version,engine=duckdb.__version__,
       network='DENIED',source_access='DENIED',snapshot=center.V,version=governance.RULE,venv_isolated=True))
if __name__=='__main__':run()
