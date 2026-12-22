"""A09. Recover original fields from ZIP without network or access to old data outputs."""
from center import O, M, V, ROOT, check, sha, read, guard, external_output_lock
from governance import SNAP, RULE, PLAN
from evidence import acquisition, save_new
from pathlib import Path
import socket, errno, subprocess, sys, tempfile, zipfile, shutil, csv, io, duckdb

HIDDEN=['02_标准化数据','03_数据质量核验','04_正式金融数据库','05_检索与数据接口']
RECOVERY=O/'06_版本与恢复/离线重建'/RULE/V
def revision():
    return sha(Path(__file__))[:16]

def launch(script, isolated=False):
    guard(RECOVERY)
    options=['/usr/bin/sandbox-exec']
    profile='(version 1) (allow default) (deny network*)'
    for n,directory in enumerate(HIDDEN if isolated else []):
        options.extend(['-D',f'OLD{n}={O/directory}'])
        profile+=f' (deny file-read* (subpath (param "OLD{n}")))'
    options+=['-p',profile,sys.executable,'-B',str(Path(__file__).with_name(script))]
    with external_output_lock(M/'离线重建.lock'):
        subprocess.run(options,check=True)

def assert_offline(isolated=False):
    with socket.socket() as test:
        check(test.connect_ex(('127.0.0.1',9)) in (errno.EPERM,errno.EACCES),'network not blocked')
    if isolated:
        for directory in HIDDEN:
            try: (O/directory).stat()
            except PermissionError:continue
            raise ValueError('old data not denied: '+directory)

def unpack(src,meta,fields,work):
    path=work/'source.csv'
    with zipfile.ZipFile(src) as z:
        check(z.namelist()==[meta['member']],'unexpected archive members')
        item=z.getinfo(meta['member'])
        check(item.CRC==meta['crc'] and item.file_size==meta['expanded'],'source metadata')
        with z.open(item) as stream,path.open('xb') as out:
            shutil.copyfileobj(stream,out,8<<20)
    check(path.stat().st_size==meta['expanded'],'truncated input')
    with path.open(encoding='utf-8-sig',newline='') as f:
        check(next(csv.reader(f))==fields,'source header')
    return path

def rebuild(table,item,expected):
    src=Path(item['path'])
    receipt=src.with_suffix('.json')
    meta=read(receipt)
    dest=RECOVERY/revision()/table
    check(src.resolve().is_relative_to(O/'01_原始数据源') and meta['version']==V and meta['table']==table,'source')
    check(sha(src)==expected['sha256']==meta['sha256'] and src.stat().st_size==expected['bytes']==meta['bytes'],'source changed')
    bind=dict(archive=expected['sha256'],receipt=sha(receipt),fields=item['fields'],plan=sha(PLAN),
              inventory=sha(SNAP),program=sha(Path(__file__)),runtime=duckdb.__version__,source_rows=expected['rows'])
    guard(dest)
    if not dest.exists():
        guard(dest,meta['expanded']*5)
        dest.parent.mkdir(exist_ok=True,parents=True)
        with tempfile.TemporaryDirectory(dir=dest.parent) as tmp:
            work=Path(tmp)
            csv_path=unpack(src,meta,item['fields'],work)
            out=work/'output'
            out.mkdir()
            split='date' in item['fields'] and expected['rows']>=100000
            fields='{'+','.join("'"+c+"':'VARCHAR'" for c in item['fields'])+'}'
            year=',left("date",4) as year' if split else ''
            target=out if split else out/'data.parquet'
            partition=',partition_by(year)' if split else ''
            with duckdb.connect(config={'threads':4,'memory_limit':'4GB','temp_directory':str(work/'temp'),
                  'autoinstall_known_extensions':False,'autoload_known_extensions':False,'preserve_insertion_order':False}) as db:
                n=db.execute(f"""copy (select *{year} from read_csv('{csv_path}',header=true,columns={fields},
                    auto_detect=false,delim=',',quote='"',escape='"',strict_mode=true,nullstr='__RECOVERY_NULL_c53a__'))
                    to '{target}' (format parquet,compression zstd{partition})""").fetchone()[0]
                check(n==expected['rows'],table+' row count')
                parts={}
                for p in sorted(out.rglob('*.parquet')):
                    key=p.parent.name if split else 'ALL'
                    check(key not in parts,'duplicate partition')
                    view=db.read_parquet(str(p),hive_partitioning=False)
                    check(view.columns==item['fields'],'fields after restore')
                    parts[key]=dict(file=str(p.relative_to(out)),sha256=sha(p),rows=db.execute('select count(*) from read_parquet(?,hive_partitioning=false)',[str(p)]).fetchone()[0])
                check(parts and sum(p['rows'] for p in parts.values())==n,'parquet row count')
            guard(dest)
            check(sha(src)==expected['sha256'] and sha(receipt)==bind['receipt'],'source changed during recovery')
            save_new(out/'rebuild.json',dict(binding=bind,parts=parts))
            out.rename(dest)
    report=read(dest/'rebuild.json')
    check(report['binding']==bind,'offline build drift')
    check(sum(x['rows'] for x in report['parts'].values())==expected['rows'],'offline checkpoint count')
    for part in report['parts'].values():
        p=dest/part['file']
        check(p.resolve().is_relative_to(dest) and sha(p)==part['sha256'],'damaged checkpoint')
    print(table,expected['rows'],len(report['parts']),flush=True)
    return sha(dest/'rebuild.json')

def main():
    guard()
    assert_offline(True)
    proof=acquisition()
    inv=read(SNAP)
    result={}
    for table,item in sorted(inv.items(),key=lambda pair:proof['tables'][pair[0]]['bytes']):
        result[table]=rebuild(table,item,proof['tables'][table])
    assert_offline(True)
    check(acquisition()==proof,'changed acquisition evidence')
    save_new(RECOVERY/revision()/'重建清单.json',dict(plan=sha(PLAN),snapshot=V,version=RULE,
             program=sha(Path(__file__)),network='DENIED',unreadable=HIDDEN,tables=result))
if __name__=='__main__': main()
