"""Rebuild the native candle operators from fixed official source bytes for comparison."""
from collections import Counter
import ctypes as c
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import random
import re
import subprocess
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import yaml

HERE = Path(__file__).resolve().parent
FACTORS = HERE.parents[1]
AUDIT = FACTORS / '定义权威复核_2026-12-10'
STAGE = FACTORS / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
ROUTES = STAGE / 'C_蜡烛61共享上下文_v41'
AUTHOR_COMMIT = '092329eef3c36a7d7894cede70d8c685e0673516'
RANGE_IDS = {'RealBody':0, 'HighLow':1, 'Shadows':2}
POINTER = c.POINTER(c.c_double)


def load(path):
    return json.loads(path.read_text())


def sha(data):
    return hashlib.sha256(data).hexdigest()


def compile_library(folder, archive, temp):
    wrapped = folder / 'source_reference.c'
    source = wrapped.read_text()
    global_settings = archive.read(f'ta-lib-{AUTHOR_COMMIT}/src/ta_common/ta_global.c').decode()
    settings = {
        name: (RANGE_IDS[r], int(n), Decimal(k))
        for name,r,n,k in re.findall(r'\{ TA_(\w+), TA_RangeType_(\w+), (\d+), ([.\d]+) \}', global_settings)
    }
    assert len(settings) == 11
    for name, (kind, window, factor) in settings.items():
        for setting, expected in [('rangeType',kind),('avgPeriod',window),('factor',factor)]:
            actual = re.search(rf'^#define {name}_{setting} ([.\d]+)$', source, re.M)
            assert actual and Decimal(actual[1]) == expected, (folder.name, name, setting)
    pins = {}

    def replace_include(m):
        path = Path(m[1]); rel = m[1].split('/sources/pinned/',1)[1]
        data = archive.read(f'ta-lib-{AUTHOR_COMMIT}/{rel}')
        assert path.read_bytes() == data, path
        pins[rel] = sha(data)
        dest = temp / rel
        dest.parent.mkdir(parents=True,exist_ok=True)
        dest.write_bytes(data)
        return f'#include "{dest}"'

    prepared = re.sub(r'^#include "(/.*?/sources/pinned/[^"\n]+)"$',replace_include,source,flags=re.M)
    assert pins
    cpp = temp / f'{folder.name}.c'; cpp.write_text(prepared)
    lib = cpp.with_suffix('.dylib')
    sdk = subprocess.check_output(['/usr/bin/xcrun','--sdk','macosx','--show-sdk-path'], text=True).strip()
    compiler = subprocess.check_output(['/usr/bin/xcrun','--find','clang'], text=True).strip()
    cmd = [compiler,'-isysroot',sdk,'-shared','-fPIC','-O2','-fno-fast-math','-ffp-contract=off',str(cpp),'-o',str(lib)]
    run = subprocess.run(cmd, capture_output=True, text=True)
    if run.returncode:
        raise RuntimeError(run.stderr)
    frozen = (folder / 'source_reference.dylib').read_bytes()
    frozen_pin = load(folder/'compile_receipt.json')['library']['sha256']
    assert sha(frozen)==frozen_pin
    return c.CDLL(str(lib)), c.CDLL(str(folder/'source_reference.dylib')), pins


def invoke(lib,name,values,params):
    size = len(values[0])
    output = (c.c_int*size)(); begin,n = c.c_int(),c.c_int()
    data = [(c.c_double*size)(*v) for v in values]
    look = getattr(lib,name+'_lookback'); look.argtypes = [c.c_double]*len(params); look.restype = c.c_int
    fn = getattr(lib,name)
    fn.argtypes = [c.c_int,c.c_int]+[POINTER]*4+[c.c_double]*len(params)+[c.POINTER(c.c_int)]*3
    fn.restype = c.c_int
    assert fn(0,size-1,*data,*params,c.byref(begin),c.byref(n),output) == 0
    return look(*params),begin.value,list(output[:n.value])


def sample():
    rng = random.Random(48112)
    out = [[] for _ in range(4)]
    center = 1000
    for idx in range(4096):
        if idx % 128 == 0:
            center = 1000
        op = center + rng.randrange(-28,29)/4
        close = op + rng.randrange(-25,26)/4
        high = max(op,close)+rng.randrange(0,21)/4
        low = min(op,close)-rng.randrange(0,21)/4
        for xs,x in zip(out,(op,high,low,close)):
            xs.append(x)
        center = close
    return out


def main():
    local = {r['_sid']:r for r in load(ROUTES/'routes61.json')['routes']}
    dep = load(ROUTES/'actual_OHLC_dependencies.json')
    catalog = load(STAGE/'D_REAL统一计算入口_v46/catalog.json')['records']
    bind = load(STAGE/'C_REAL价格265共享接入_v44/plan.json')['records']
    assert set(local)==set(dep)=={x for x in catalog if x.startswith('TALIB::CDL')} and len(local)==61
    fixed = load(HERE/'蜡烛61_本轮有界执行/result.json'); assert fixed['source_count']==61 and fixed['count']==148
    rare_cases_path = STAGE/'A_蜡烛53与技术排程_v4/discovered_fixtures.json'
    rare_cases = load(rare_cases_path)
    with ZipFile(AUDIT/'talib_official_pinned.zip') as archive, TemporaryDirectory(prefix='talib-candle-authority-') as temp:
        libs = {r['group']:compile_library(STAGE/r['group'],archive,Path(temp)) for r in {r['group']:r for r in local.values()}.values()}
        prices = sample(); rows={}
        for sid, r in local.items():
            current = catalog[sid]; route = bind[sid]; entry = r['source_entry']; name = entry['name']
            params = {key:float(value) for key,value in current['parameters'].items()}
            assert current['parameters']==r['parameters']==route['parameters']
            assert current['source_version']==r['_source_version']==AUTHOR_COMMIT
            assert route['selected_route_id']==r['route_id']
            assert current['components']==r['outputs'] and len(current['components'])==1
            compiled, old, pins = libs[r['group']]
            rel = f'ta_codegen/input/{name}/{name}'
            spec_bytes = archive.read(f'ta-lib-{AUTHOR_COMMIT}/{rel}.yaml')
            spec = yaml.safe_load(spec_bytes)
            assert spec['name']==sid.split('::')[1] and spec['outputs'][0]['type']=='integer'
            assert params=={p['name']:p['default'] for p in spec.get('optional_inputs',[]) or []}
            assert pins[rel+'.c']==entry['source_C']['sha256'] and sha(spec_bytes)==entry['source_yaml']['sha256']
            rebuilt = invoke(compiled,name,prices,list(params.values()))
            frozen = invoke(old,name,prices,list(params.values()))
            assert rebuilt==frozen,(sid,rebuilt[:2],frozen[:2])
            lookback, start, values=rebuilt
            assert lookback==start==entry['container_bars']-1==dep[sid]['container_bars']-1,(sid,lookback,start)
            known_nonzero = []
            if set(values) == {0}:
                for case in rare_cases[sid]:
                    assert case['case']=='native_guided_artificial_nonzero_witness' and case['synthetic_seed']==20261201
                    cols = [case['columns'][f] for f in ('open','high','low','close')]
                    expected = case['expected_exact_rational']
                    observed = invoke(compiled,name,cols,list(params.values()))
                    assert expected and observed == invoke(old,name,cols,list(params.values()))
                    assert observed == (lookback, lookback, [expected]), (sid, observed, expected)
                    known_nonzero.append({'synthetic_position':case['synthetic_position'],'exact_rational_expected':expected,'matched':True})
                assert known_nonzero, sid
            source_lines=archive.read(f'ta-lib-{AUTHOR_COMMIT}/{rel}.c').decode().splitlines()
            rows[sid]={'output_positions_compared':len(values),'counts_by_code':dict(Counter(values)),
                       'rare_nonzero_witnesses':known_nonzero,'lookback':lookback,'minimum_input_bars':lookback+1,'parameters':params,
                       'local_output_id':current['components'][0],'author_output_id':spec['outputs'][0]['name'],
                       'actual_field_dependencies':dep[sid]['actual_fields'],'effective_project_version':r['project_version'],
                       'production_lane':r['primary_lane'],'source_C_sha256':pins[rel+'.c'],'source_yaml_sha256':sha(spec_bytes),
                       'source_url':f'https://github.com/TA-Lib/ta-lib/blob/{AUTHOR_COMMIT}/{rel}.c',
                       'write_lines':[i for i,x in enumerate(source_lines,1) if re.search(r'out\w*\[outIdx\+\+\]',x)]}
        receipt={'rows':rows,'source_set':'fixed official C source rebuilt with the project wrapper and 11 official default candle settings','comparison_scope':'exact integer comparison of the existing native library to the fresh official-source rebuild, 4096 synthetic OHLC per indicator; project_exact route is separately tested','rare_cases_source_sha256':sha(rare_cases_path.read_bytes()),'rare_nonzero_checks':sum(len(r['rare_nonzero_witnesses']) for r in rows.values()),'rows_verified':len(rows),'output_positions':sum(r['output_positions_compared'] for r in rows.values()),'historical_run_started':False}
        (HERE/'蜡烛61_作者源码重编与已用库比对.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n')
        print('definitions',len(rows),'exact native positions',receipt['output_positions'], 'rare nonzero', receipt['rare_nonzero_checks'])


if __name__=='__main__':
    main()
