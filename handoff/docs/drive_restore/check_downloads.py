"""Verify explicitly downloaded archives; never downloads or executes business code."""
import argparse, hashlib, json
from pathlib import Path

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--directory', type=Path, required=True)
    p.add_argument('--manifest', type=Path, default=Path(__file__).with_name('drive_restore_manifest.json'))
    p.add_argument('--output', type=Path, required=True)
    a=p.parse_args()
    root=a.directory.resolve()
    rows=[]
    for item in json.loads(a.manifest.read_text(encoding='utf-8'))['files']:
        if item['mime_type']=='application/vnd.google-apps.folder': continue
        name=item['name']
        if Path(name).name != name: raise ValueError('Unsafe manifest filename')
        f=root/name
        row={'id':item['id'],'name':name,'status':'missing','expected_size':item['size'],'expected_sha256':item.get('sha256')}
        if f.is_symlink(): row['status']='rejected_symlink'
        elif f.is_file():
            digest=hashlib.sha256()
            with f.open('rb') as stream:
                for block in iter(lambda:stream.read(1024*1024),b''): digest.update(block)
            row.update(size=f.stat().st_size,sha256=digest.hexdigest())
            row['status']='verified' if item.get('sha256') and row['sha256']==item['sha256'] and row['size']==item['size'] else 'unverified_or_mismatch'
        rows.append(row)
    a.output.write_text(json.dumps({'business_state':'paused','new_machine_tested':False,'files':rows},ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps({'verified':sum(r['status']=='verified' for r in rows),'total':len(rows),'missing':sum(r['status']=='missing' for r in rows)}))

if __name__=='__main__': main()
