"""Read-only verification of the archived History2 payloads across a device change."""
from hashlib import file_digest
import json
from pathlib import Path
import sys

BASE = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/本地自动流水线_2026-12-03')
ROOTS = [BASE / f'history2_checkpoint_runtime_v{i}' / f'real_201001_v{i}' for i in (1,2)]


def pin(p):
    with p.open('rb') as stream:
        return dict(bytes=p.stat().st_size, sha256=file_digest(stream,'sha256').hexdigest())


def check(p, expected, before=False, old=None):
    if p.is_symlink() or pin(p) != {k:expected[k] for k in ('bytes','sha256')}:
        raise ValueError(p)
    st=p.stat()
    actual=[st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns]
    if old is not None and (old[2:]!=actual[2:] or (before and old!=actual)):
        raise ValueError(f'Unexpected original file state: {p}')
    return actual


def verify(before=False):
    details={}
    adoption=json.loads((ROOTS[1]/'ADOPTION.json').read_text())
    for root,phases in zip(ROOTS,[['input','expected'],['input','expected','compute','check']]):
        for phase in phases:
            folder=root/phase
            data=json.loads((folder/'COMMIT.json').read_text())
            if data['phase']!=phase or data['outcome']!='COMPLETE':
                raise ValueError(folder)
            if 'reused_from' in data:
                folder=ROOTS[0]/phase
                witness=adoption['phases'][phase]
                if (data['binding']!=adoption['binding'] or data['reused_from']!=str(folder)
                        or witness['source']!=str(folder)):
                    raise ValueError(phase)
                check(folder/'COMMIT.json',witness['source_commit'])
                for name,old in witness['member_stats'].items():
                    details[str(folder/name)]=check(folder/name,data['members'][name],before,old)
            for name,expected in data['members'].items():
                check(folder/name,expected)
    folder=ROOTS[0]/'input'
    objects=json.loads((folder/'INDEX.json').read_text())['objects']
    if len(objects)!=717:
        raise ValueError('Unexpected History2 object count')
    for item in objects.values():
        p=folder/item['copy']
        details[str(p)]=check(p,item['pin'],before,item['copy_stat'])
    return details


if __name__=='__main__':
    if len(sys.argv)==3 and Path(sys.argv[1]).resolve(strict=True)!=Path(sys.argv[2]):
        raise ValueError('Archive target changed')
    print('History2 archived data verified',len(verify()))
