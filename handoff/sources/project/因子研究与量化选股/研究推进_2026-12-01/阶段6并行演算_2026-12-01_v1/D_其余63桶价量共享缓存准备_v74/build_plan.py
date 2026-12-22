"""Freeze the small authority and exact D62 range plans without opening any quote files."""
import hashlib
import io
import json
from pathlib import Path
import sys

import numpy as np

H = Path(__file__).resolve().parent
BASE = H.parent
PROJECT = BASE.parents[2]
CTL = BASE.parents[1] / '中控/新中控接手_2026-12-01'
A73 = BASE / 'A_首完整桶年共享输入与薄接入_v73'
A66 = BASE / 'A_正式月度61网格与列式原型_v66'
B52 = BASE / 'B_正式供给采用与参考准备_v52'
D62 = BASE / 'D_剩余39真实供给与共享读集_v62'
D67 = BASE / 'D_剩余39共享输入适配_v67'
CAPS = dict(rss_bytes=2**31, output_bytes=128*2**20,
            disk_reserve_bytes=8*2**30, arrow_cpu_threads=2, arrow_io_threads=2)
RANGE = ['1997-12-31', '2025-12-31']


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def wire(obj):
    return json.dumps(obj, sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()


def load(path, want=None):
    raw = path.read_bytes()
    p = dict(path=str(path), bytes=len(raw), sha256=digest(raw))
    if want:
        assert p['sha256'] == want, path
    return raw,p


def members(raw):
    obj = json.loads(raw)
    items = obj.get('files', obj.get('members'))
    return items if isinstance(items,dict) else {v['relative_path']:v for v in items}


def write(path, obj):
    with path.open('xb') as f:
        f.write(wire(obj)+b'\n')


def main():
    d62, d62_pin = load(D62/'delivery_manifest.json','48974149b3394c8a7300c8c8a97d72c3ea29ce9f33f851acf16bbb6b1d331bed')
    rpin = members(d62)['run/shared_quote_readset.json']
    z, zpin = load(D62/'run/shared_quote_readset.json',rpin['sha256'])
    assert zpin['bytes']==rpin['bytes']
    quotes = json.loads(z)
    _, a73 = load(A73/'prepare_bucket.py','097c6719cde6fa3953564b53b60cf21e72af5518bd3663680058741179eedb33')
    am, ampin = load(A73/'INPUT_DATA_MANIFEST.json','8305bca727f68bd519950a100f3601ee13b194d96ebf789beb1898094bbb1e29')
    assert next(p for p in json.loads(am)['files'] if p.get('relative_path')=='prepare_bucket.py')['sha256']==a73['sha256']
    _, c79 = load(CTL/'C79全期分母与首桶年资格轴中控独立核验_v1.json','42eeecf0531d6e65d4f43e9cb0e55d6e33dab9ec3f8bd0cc2b2e8e697251f572')
    a66, a66pin = load(A66/'delivery_manifest.json','ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28')
    axpin = members(a66)['eligibility_axes.npz']
    axis, ax = load(A66/'eligibility_axes.npz',axpin['sha256'])
    assert axpin['bytes']==ax['bytes']
    with np.load(io.BytesIO(axis),allow_pickle=False) as f:
        ids = f['ids']
        months = f['periods']
        ever = np.unpackbits(f['next_session_eligible'],axis=1,count=len(ids),bitorder='little').any(axis=0)
    assert ids.dtype==np.int64 and len(ids)==21052 and len(months)==192
    assert (ids>0).all() and (ids[1:]>ids[:-1]).all()

    market, d67pin = load(D67/'readset.json','4913caad101b4bc70a7aa23bfdee6a3101b91de1442c5cd0bfbd1a2ebe2673af')
    d67 = json.loads(market)
    d67_buckets = {x['pin']['bucket']:x for x in d67['stage1_market']['original_quote_parts']}
    _, gpin = load(D67/'geometry_v1/geometry.json','b5c90397b1d0239536e5a1c024640bfd5c24e557a13f145c127b13403ed507cc')
    _, mppin = load(D67/'market_prepare.py','ce17f36a33f64435f51eb9a50a4084e675ab20926d80f0c783e705be0a59b23d')
    _, sppin = load(D67/'supply.py','28c4430be5e7ef3abb3b8984a0bd91d031bc857fb3191421dd28e185f64c9a31')
    bm, b52pin = load(B52/'delivery_manifest.json','ecfedd50a13b245d738bc8b5cfd0b5239a1ce94bca25f8660c7ef3ec57b9b5cc')
    bobj = json.loads(bm)
    rp = bobj.get('files',bobj.get('members'))
    if isinstance(rp,list):
        rp={r['relative_path']:r for r in rp}
    refs = {Path(k).name:dict(path=str(B52/k),bytes=v['bytes'],sha256=v['sha256'])
            for k,v in rp.items() if k.startswith('public_reference_buffers/')}
    assert len(refs)==3 and sum(p['bytes'] for p in refs.values())==301548
    assert refs['XNAS_alias_schedule_1971_2026.csv.gz']['sha256']==d67['XNAS_calendar']['sha256']

    buckets={}
    reuse=None
    for part in quotes['physical_parts']:
        pin = part['pin']
        b = pin['bucket']
        owns = [int(n) for n in ids if n%64==b]
        active = [int(n) for n in ids[ever] if n%64==b]
        assert owns==sorted(set(owns)) and set(active)<=set(owns)
        stat=Path(pin['path']).stat()
        assert [stat.st_dev,stat.st_ino,stat.st_size,stat.st_mtime_ns]==part['source_identity']['before_after_stat']
        groups=part['groups']
        assert [g['row_group'] for g in groups]==list(range(pin['row_groups']))
        cols=quotes['columns']
        assert len(cols)==len(set(cols))==14
        cursor=body=decoded=0
        for g in groups:
            assert set(g['chunks'])==set(cols) and g['file_row_start']==cursor
            cursor+=g['rows']
            ranges=sorted(g['chunks'].values())
            assert all(4<=lo<hi<=part['source_identity']['footer_span']['start'] and u>0 for lo,hi,u in ranges)
            assert all(left[1]<=right[0] for left,right in zip(ranges,ranges[1:]))
            body+=sum(hi-lo for lo,hi,u in ranges)
            decoded+=sum(u for lo,hi,u in ranges)
        assert cursor==pin['rows']
        footer=part['source_identity']['footer_span']['bytes']+12
        if b==8:
            assert len(owns)==354 and len(active)==106
            reuse=dict(bucket=8,source_original_body_bytes=0,source_footer_bytes=0,
                       observed_rows=790079,manifest=ampin,
                       atom_prepared_pin=d67['stage1_market']['bucket08_cache'],
                       full_provider_off_axis_census_proven=False)
            continue
        other=d67_buckets[b]
        assert {k:other[k] for k in part}==part and (other['body_bytes'],other['footer_bytes'])==(body,footer)
        assert b not in buckets
        source=part['source_identity']
        buckets[b]=dict(bucket=b,part_sha256=digest(wire(part)),path=pin['path'],
                        source_stat=source['before_after_stat'],footer_sha256=source['footer_span']['sha256'],
                        row_groups=len(groups),physical_rows=cursor,body_bytes=body,
                        footer_bytes=footer,encoded_metadata_uncompressed_upper=decoded,
                        candidate_ids=owns,ever_qualified_ids=active,output_child=f'bucket_{b:02d}_input_v1')
    assert set(buckets)==set(range(64))-{8}
    assert sum(x['body_bytes'] for x in buckets.values())==1525232845
    assert sum(x['footer_bytes'] for x in buckets.values())==1378863
    assert sum(x['row_groups'] for x in buckets.values())==718
    assert sum(len(x['candidate_ids']) for x in buckets.values())==21052-354
    order=sorted(buckets)
    write(H/'market_plan.json',dict(
        status='D74_METADATA_AND_ARTIFICIAL_ONLY_REAL_NOT_RELEASED', version='D74_SHARED_BASE_QUOTE_INPUT_V1',
        a73_code=a73, d62_manifest=d62_pin, d62_readset=zpin, a66_manifest=a66pin, a66_axis=ax, c79_receipt=c79,
        public_refs_authority=b52pin, public_references=refs, calendar=refs['XNAS_alias_schedule_1971_2026.csv.gz'],
        d67_readset=d67pin, d67_geometry=gpin, d67_market_code=mppin,d67_supply_code=sppin,
        columns=quotes['columns'], date_bounds=RANGE, terminal_model_session='2026-01-02',
        bucket08_reuse=reuse, buckets=buckets, resource_caps=CAPS,
        max_concurrent_source_processes=2, waves=[order[i:i+2] for i in range(0,len(order),2)],
        new_original_reads=dict(files=63, row_groups=718, body_bytes=1525232845,
                                footer_header_trailer_bytes=1378863,
                                physical_rows=sum(x['physical_rows'] for x in buckets.values())),
        original_quote_body_reads_in_planning=0, original_quote_footer_reads_in_planning=0,
        overlay_policy=dict(consume=False,namespace=2,base_namespace=1),
        publish_requires_independent_input_QA=True, factor_label_effect_authorized=False))
    print('D74_METADATA_READY',len(buckets),len(order[::2]),sum(len(x['candidate_ids']) for x in buckets.values()))


if __name__=='__main__':
    main()
