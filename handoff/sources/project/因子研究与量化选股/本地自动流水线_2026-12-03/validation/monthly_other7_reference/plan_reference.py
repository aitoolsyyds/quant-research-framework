"""Pin the two-factor source and freeze output samples from non-price membership data."""
import hashlib
from io import BytesIO
import json
from pathlib import Path

import numpy as np

from reference import SOURCES, WINDOWS, need

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
AUTHOR = ROOT/'monthly_other7'
PROJECT = ROOT.parent
MANIFEST_SHA = 'da769e3bfa988930744cc579ddc32bec517f2c62da6b0ace63fdbc5be7f4e1fa'
SIGNAL='2010-02-01T21:00:01+00:00'
VERSION='MONTHLY_MOM2_INDEPENDENT_201001_V1'


def wire(obj):
    return json.dumps(obj,sort_keys=True,separators=(',',':'),allow_nan=False).encode()+b'\n'


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def read(path, expected=None, *, cap=8<<20):
    path = Path(path)
    need(path.is_absolute() and path.resolve()==path and path.is_relative_to(PROJECT)
         and not any('dependency_windows' in word for word in path.parts),'LOCAL_KNOWN_SCOPE')
    with path.open('rb') as f:
        content = f.read(cap+1)
    actual={'path':str(path),'bytes':len(content),'sha256':sha(content)}
    need(0<len(content)<=cap and (expected is None or actual==expected),'BOUNDED_SOURCE_PIN')
    return content,actual


def save(path,obj):
    with path.open('xb') as f:
        f.write(wire(obj))


def author_controls():
    raw, manifest = read(AUTHOR/'delivery_manifest.json')
    need(manifest['sha256']==MANIFEST_SHA, 'AUTHOR_CODE_MANIFEST')
    doc=json.loads(raw)
    need(len(doc['members'])==doc['member_count']==69 and doc['effects_authorized'] is False,
         'FROZEN_ARTIFICIAL_DELIVERY')
    refs={Path(r['path']).relative_to(AUTHOR).as_posix():r for r in doc['members']}
    need(len(refs)==69,'AUTHOR_UNIQUE_MANIFEST')
    return manifest,refs


def main():
    manifest,refs=author_controls()
    content,readset_pin=read(AUTHOR/'first_month_readset.json',refs['first_month_readset.json'])
    source=json.loads(content)
    need(source['period']=='201001' and tuple(source['source_ids'])==SOURCES and not source['execution_enabled']
         and source['clocks']==dict(score=SIGNAL,strict_session_price_ready='2010-02-01T21:00:00+00:00',
                                    actual_publication_at=None,actual_available_at=None), 'FROZEN_PERIOD_CLOCK')
    axis_pin=source['output']['locator']
    raw,_=read(axis_pin['path'],axis_pin,cap=256<<10)
    with np.load(BytesIO(raw),allow_pickle=False) as axis:
        ids=axis['ids']
        j=axis['periods'].tolist().index('201001')
        masks=[np.unpackbits(axis[name][j],bitorder='little')[:len(ids)].astype(bool)
               for name in ['next_session_eligible','next_session_unknown']]
        need(len(ids)==21052 and np.all(ids[:-1]<ids[1:]) and not (masks[0]&masks[1]).any(),'INDEPENDENT_AXIS')
        eligible=ids[masks[0]].tolist()
        unknown=ids[masks[1]].tolist()
    ref=source['reference']
    need(len(eligible)==source['output']['count']==ref['count']==2595
         and sha(wire(eligible))==source['output']['native_ids_sha256']==ref['native_ids_sha256']
         and len(unknown)==ref['conditional_unknown_excluded']==210
         and ref['alternate_month_end_count']==2597 and ref['node']['key']=='DELAYED:201001',
         'CONDITIONAL_DELAYED_ROSTER_NOT_MONTH_END')
    keys=[[k,f'SHARADAR:{n}','201001'] for k in SOURCES for n in eligible]
    pref=[eligible[(2*i+1)*len(eligible)//24] for i in range(12)]
    hashed=sorted(set(eligible)-set(pref),key=lambda n:sha(f'{VERSION}|{n}'.encode()))[:12]
    sample=sorted(pref+hashed)
    expect=[[k,f'SHARADAR:{n}','201001'] for k in SOURCES for n in sample]
    months=source['calendar']['months']
    explicit={label:{'field':field,'months':[months[i] for i in indices],'groups':q}
              for label,(field,indices,q) in WINDOWS.items()}
    codes={}
    for name in ['plan.py','supply.py','project.py','calculate.py','check.py','frozen_dependencies.json']:
        code,pin=read(AUTHOR/name,refs[name])
        codes[name]=pin
        if name=='frozen_dependencies.json':
            dependencies=json.loads(code)
    upstream={}
    for dependency in [dependencies['c86'],dependencies['d67'],*dependencies['support']]:
        if Path(dependency['path']).name in {'component.py','consumer.py','supply.py','source_qcut.py','exact34_specs.json'}:
            _,pin=read(dependency['path'],dependency)
            upstream[pin['path']]=pin
    control=[manifest,readset_pin,axis_pin,*codes.values(),*upstream.values()]
    record=dict(status='FROZEN_MOM2_SAMPLE_COORDINATES_BEFORE_PRICE_OR_FACTOR_BODY',version=VERSION,period='201001',
         signal_model_at=SIGNAL,actual_available_at=None,actual_published_at=None,
         full_output_keys=len(keys),full_output_key_sha256=sha(wire(keys)),
         output_count=len(eligible),output_native_id_sha256=sha(wire(eligible)),
         reference_count=ref['count'],reference_native_id_sha256=ref['native_ids_sha256'],
         expected_reference_node=ref['node'], reference_locator_pin=ref['locator'],
         canonical_calendar_pin=source['calendar']['pin'],months=months,
         price_terminal_sessions=source['calendar']['price_terminal_sessions'],
         volume_sessions=source['calendar']['volume_sessions'],
         alternate_month_end_count=2597,conditional_unknown_excluded=210,unknown_axis_digest=sha(wire(unknown)),
         selection={'predeclared_native_axis_spacing':pref,'predeclared_hashed_natives':hashed,
                    'seed':VERSION,'ranking_values_used_to_select':0},
         expected_sample_keys=expect,expected_sample_key_sha256=sha(wire(expect)),rank_nodes=explicit,
         control_pins=control,control_bytes=sum(x['bytes'] for x in control),
         qualification_key_bitmap_reads=1,qualification_key_bitmap_bytes=axis_pin['bytes'],
         quote_body_opens=0,prepared_price_or_volume_body_opens=0,real_formula_calls=0,effects=False)
    save(HERE/'PRESPECIFIED_READY.json',record)
    print(json.dumps({k:record[k] for k in ('status','full_output_keys','full_output_key_sha256','reference_count',
                                          'control_bytes','expected_sample_key_sha256')},ensure_ascii=False))


if __name__=='__main__':
    main()
