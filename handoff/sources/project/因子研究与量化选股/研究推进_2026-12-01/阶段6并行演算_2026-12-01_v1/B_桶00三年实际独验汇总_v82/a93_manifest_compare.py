"""Let frozen B81 consume A93 year manifests with two named sibling receipt pins."""
from pathlib import Path
import json
import shutil
import sys

HERE = Path(__file__).resolve().parent
NUM = HERE.parent
B81 = NUM/'B_A92合并独立审查与桶00比较准备_v81'
sys.path.insert(0,str(B81))
import compare_bucket00 as b81
sys.path.pop(0)
MANIFEST_SHA = '81c613d0b85875267c2a088cc4e955451d6b501b1a9342ef6cf4d96829611d70'


def launcher():
    man = json.loads(b81.read(B81/'delivery_manifest.json',MANIFEST_SHA))
    ref, = [r for r in man['files'] if r['relative_path']=='compare_bucket00.py']
    b81.read(B81/ref['relative_path'],ref['sha256'])
    v, _ = b81.load_annual()
    old = v.listed
    year_by_path = {b81.A93/f'year_{y}': y for y in b81.YEARS}
    def listed(doc,root):
        if root not in year_by_path:
            return old(doc,root)
        year = year_by_path[root]
        expected = {
            root/'production_result.json',
            b81.A93/'native'/f'exit_{year}.json',
            b81.A93/'native'/f'native_{year}.log',
        }
        files = doc['files']
        b81.need(doc['status']=='PRODUCED_AWAITING_B80_INDEPENDENT_COMPARISON' and
                 isinstance(files,list) and len(files)==len(expected)==3 and
                 {Path(r['path']) for r in files}==expected and all(
                     type(r['bytes']) is int and r['bytes']>0 and len(r['sha256'])==64 and
                     all(k in '0123456789abcdef' for k in r['sha256']) for r in files),
                 'EXACT_A93_YEAR_MANIFEST_RESULT_PLUS_TWO_NATIVE_RECEIPT_PINS')
        return {Path(r['path']).name:r for r in files if Path(r['path']).parent==root}
    v.listed = listed
    return v


def main():
    b81.need(len(sys.argv)==5 and sys.argv[1]=='--compare','EXACT_CONTROLLER_RESULT_READSET_REQUIRED')
    path, hs, output = Path(sys.argv[2]), sys.argv[3], Path(sys.argv[4])
    b81.need(path.resolve()==path and path.parent==b81.CTL and output.resolve()==output and output.parent==NUM and
             not output.exists() and shutil.disk_usage(NUM).free>=8*2**30,'EXACT_READSET_NEW_RESULT_AND_DISK_RESERVE')
    return launcher().compare_released(path,hs,output)


if __name__=='__main__':
    raise SystemExit(main())
