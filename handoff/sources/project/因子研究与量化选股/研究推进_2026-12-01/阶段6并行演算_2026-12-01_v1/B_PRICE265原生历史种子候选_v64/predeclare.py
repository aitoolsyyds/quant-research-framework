"""Freeze synthetic output identities before native calculation."""
from hashlib import sha256
import json
import os
from pathlib import Path

HERE = Path(__file__).resolve().parent
B63 = HERE.parent / 'B_PRICE265正式种子与状态配置审查_v63'
PIN = '2dcc5b67403b8abb5abbf84ed0e6c190270f60caf217b76bc798785937813f9d'
IDS = ('SHARADAR:981001', 'SHARADAR:981002')
DAYS = ('2010-01-29', '2010-05-31')


def main():
    manifest = (B63/'delivery_manifest.json').read_bytes()
    assert sha256(manifest).hexdigest() == PIN
    refs = json.loads(manifest)['files']
    ref = next(f for f in refs if f['relative_path']=='source_profile265.json')
    data = (B63/ref['relative_path']).read_bytes()
    assert (len(data),sha256(data).hexdigest()) == (ref['bytes'],ref['sha256'])
    definitions = json.loads(data)['records']
    keys = sorted([r['source_id'], d, s, c] for r in definitions for d in DAYS for s in IDS for c in r['components'])
    assert len({tuple(k) for k in keys}) == len(keys) == 1264
    expect = {
        'status':'FROZEN_BEFORE_NATIVE_CANDIDATE_CALCULATION',
        'keys':keys,'definition_manifest_sha256':PIN,'definition_bytes':len(data),
        'sources':265,'components':316,'artificial_only':True,
        'scenarios':{
            'main':'Two artificial native-shape classes with distinct verified first observations, two 2010 weekday-fixture month ends; candidate STC explicitly enabled.',
            'ema':'First exact arithmetic mean of 30 prices, then (2*x+29*previous)/31 with Fraction; compare selected frozen float behavior with fixed small tolerance.',
            'rsi':'First 14 gains/losses averaged; Wilder (13*previous+move)/14; 50 on flat, no price from before first observed.',
            'stc':'For bounded oscillatory rational input, independently use aligned SMA-seeded EMAs, rolling stochastic stages, exact previous carry on zero range, first fraction as initial state and half blending; exact Fraction must be enclosed in locked rational interval and certified binary64 must satisfy each endpoint tolerance. Also test explicit disable/profile boundary.',
            'holes':'Earlier unknown proof, omitted leading snapshot slice, first observed incomplete required role, known interior absent, bad quality, unknown clock and late model clock retain keys and distinct diagnostics. Later valid bars do not reset. A class starting after anchor gives neither future seed identity nor value.',
            'clocks':'Month anchor has qualification decision exact independent modeled quote readiness plus one second. Role clock equality at score accepted; one second later HELD. Explicit artificial event tests preserve both Hikkake pattern/confirmation timing, FRACTAL confirmation/Ichimoku raw anchor.',
            'arrays':'All 316 components per native-period; whole prefix versus append or reversed schedules preserves raw, types, clocks, dependencies and certificates. No assertion of algorithm state continuation.'
        }
    }
    for name,obj in [('predeclared_keys.json',expect),('predeclare_receipt.json',{'pid':os.getpid(),'factor_calls':0,'read_bytes':len(data)+len(manifest)})]:
        with (HERE/name).open('x') as out:
            json.dump(obj,out,ensure_ascii=False,separators=(',',':'))
            out.write('\n')
    print(f'Predeclared 1264 keys PID={os.getpid()}',flush=True)


if __name__=='__main__':
    main()
