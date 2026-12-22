from pathlib import Path,PurePosixPath
import json,hashlib,tarfile
import pyarrow.parquet as pq,pyarrow.compute as pc
H=Path(__file__).resolve().parent;R=H/'restore_from_drive';TREE=R/'tree'
def main():
 expected=json.loads((R/'descriptions__facts__001.json').read_text())
 tar=R/'descriptions__facts__001.tar';assert hashlib.sha256(tar.read_bytes()).hexdigest()==expected['sha256']
 entries={x['restore_relative_path']:x for x in expected['members']}
 restored=[]
 with tarfile.open(tar,'r:') as tf:
  members=tf.getmembers()
  for member in members:
   p=PurePosixPath(member.name)
   if p.is_absolute() or '..' in p.parts or not member.isfile():raise ValueError('unsafe archive member')
   # Actual header manifest, if present, remains data, not executable instructions.
   data=tf.extractfile(member).read();target=TREE/Path(*p.parts);target.parent.mkdir(parents=True,exist_ok=True)
   if member.name in entries:
    row=entries[member.name];assert len(data)==row['bytes'] and hashlib.sha256(data).hexdigest()==row['sha256']
   else:
    assert member.name.startswith('__') and member.name.endswith('.json'),'unexpected member '+member.name
   target.write_bytes(data)
   restored.append(dict(member=member.name,bytes=len(data),sha256=hashlib.sha256(data).hexdigest(),path=str(target)))
 assert set(entries)=={x['member'] for x in restored if x['member'] in entries}
 query=[]
 for x in restored:
  if x['member'].endswith('.parquet'):
   table=pq.read_table(x['path']);assert table.num_rows==426
   query.append(dict(path=x['path'],rows=table.num_rows,columns=table.column_names,unique_indicator_count=len(pc.unique(table['indicator'])) if 'indicator' in table.column_names else None))
 report=dict(status='PASS_FORMAL_FIRST_PACKAGE_CLOUD_BYTE_RESTORE_AND_PARQUET_READ',tar_sha256=expected['sha256'],cloud_file_id='1fB35DfK9MwV-Ei8nWfIU23Ue24PwJycg',cloud_sidecar_file_id='1xB7f9gtY7aO-jM2A-QetC75MdGXD_9iJ',restored=restored,actual_parquet_queries=query,source='downloaded cloud artifacts only; no originalsource fallback',scope='one actual facts package; not fullarchive/database recovery',factor_computations=0)
 (H/'restore_validation.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps(dict(status=report['status'],members=len(restored),rows=426)))
if __name__=='__main__':main()
