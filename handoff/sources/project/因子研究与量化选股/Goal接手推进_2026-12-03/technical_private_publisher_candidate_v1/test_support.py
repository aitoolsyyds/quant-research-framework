from pathlib import Path
import importlib.util,json,sys
from publisher import *
H=Path(__file__).resolve().parent;G=H.parent;SOURCE=G.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术265列式有界对照入口_v140/codec.py'
def codec():
    s=importlib.util.spec_from_file_location('_original_C140_private_writer_tests',SOURCE);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.pa.set_cpu_count(2);m.pa.set_io_thread_count(2);return m

def save(path,value):
    with path.open('x')as f:json.dump(value,f,indent=2)
    return pin(path).ref()
def setup(root,level=9):
    root=Path(root).resolve();root.mkdir(parents=True);c=codec();policy=create_policy(c,root/'POLICY.json',level);return c,policy

def source_blob(root,c,policy,level=9,kind='contract',table=None):
    folder=root/'source';folder.mkdir();table=table if table is not None else c.pa.Table.from_pylist([dict(wire=b'{}')],schema=c.SCHEMAS['contract']);w=PublisherCodec(c,root=root,policy_ref=policy,level=level);ref=w.write_parquet(folder/(kind+'.parquet'),table);commit=save(folder/'COMMIT.json',dict(tables={kind:ref},window=None,publication_storage_profile=policy,origin='ARTIFICIAL_NEW_STORAGE_FIXTURE_NOT_ROOT_APPROVAL'));ready=save(folder/'READY.json',dict(blocks=[commit],origin='ARTIFICIAL_NEW_STORAGE_FIXTURE_NOT_ROOT_APPROVAL'));blob=blob_from_published(c,kind,ref,commit,ready,policy);return blob,table
