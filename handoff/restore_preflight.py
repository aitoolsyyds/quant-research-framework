"""Offline personal backup preflight. Never downloads, extracts or resumes work."""
import argparse,json
from pathlib import Path

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--access-confirmed',action='store_true')
    p.add_argument('--use-confirmed',action='store_true')
    a=p.parse_args()
    f=Path(__file__).absolute().parent/'docs/drive_restore/drive_restore_manifest.json'
    if any(d.is_symlink() for d in [f,*f.parents]): raise SystemExit('link refused')
    items=json.loads(f.read_bytes())['files']
    files=[r for r in items if r['mime_type']!='application/vnd.google-apps.folder']
    reasons=[]
    if not a.access_confirmed: reasons.append('confirm personal Drive access')
    if not a.use_confirmed: reasons.append('confirm personal use scope for the requested files')
    if len(files)!=18 or not all(r.get('id') and r.get('url') and len(r.get('sha256',''))==64 for r in files):
        reasons.append('unexpected legacy manifest')
    print(json.dumps(dict(blocked=reasons,legacy_files=len(files),business='paused',restored=0)))
    return 2 if reasons else 0

if __name__=='__main__':raise SystemExit(main())
