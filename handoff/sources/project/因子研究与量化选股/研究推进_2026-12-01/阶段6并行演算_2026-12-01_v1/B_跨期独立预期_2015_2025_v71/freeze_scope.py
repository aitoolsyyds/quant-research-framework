"""Rebuild bucket 08 eligibility keys and freeze deterministic metadata-only samples."""
from collections import Counter
from datetime import date
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import json
import os
import resource
import sys

import numpy as np

H = Path(__file__).resolve().parent
N = H.parent
A66 = N/'A_正式月度61网格与列式原型_v66'
C79 = N/'C_正式MONTH61资格批次轴_v79'
A73 = N/'A_首完整桶年共享输入与薄接入_v73'
LIVE = A73/'bucket08_input_v1'
B65 = N/'B_首完整桶年独立核验准备_v65'
MANIFEST_PINS = {A66:'ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28',
                 C79:'7368e59f9cb616800d51b472b92df0f9ed08526686064d7dcec1567d65d2c82e',
                 B65:'103f5a3a03d734057b3251997b6695b5acfde7e7aed1a696219d5337d0325b9e'}
A73_PIN = '8305bca727f68bd519950a100f3601ee13b194d96ebf789beb1898094bbb1e29'
A73_RUN = 'A73_INPUT_053e54e5267d4e6cb147d5f17870d9e7'
YEARS = ('2015','2025')
MIB = 1<<20


def require(ok, message):
    if not ok:
        raise ValueError(message)


def wire(value):
    return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()


def pin(path, raw):
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform=='darwin' else 1024)


class Reader:
    def __init__(self):
        self.reads = {}
        self.bytes = Counter()

    def get(self, path, expected, lane='control'):
        path=Path(path)
        require(path.resolve()==path and path not in self.reads and path.is_file() and
                'dependency_windows' not in path.name,'EXACT_SINGLE_ALLOWED_READ')
        before=path.stat()
        cap=80*MIB if lane=='payload' else 64*MIB
        require(self.bytes[lane]+before.st_size<=cap and rss()<=1024*MIB,'ENCODED_OR_CONTROL_CAP')
        if isinstance(expected,dict):
            require(before.st_size==expected['bytes'] and ('path' not in expected or str(path)==expected['path']),
                    f'FROZEN_SIZE_OR_PATH:{path.name}')
            expected=expected['sha256']
        raw=path.read_bytes()
        record=pin(path,raw)
        self.reads[path]=dict(record,lane=lane,opens=1)
        self.bytes[lane]+=len(raw)
        identity=lambda s:(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns)
        require(record['sha256']==expected and len(raw)==before.st_size and identity(before)==identity(path.stat()),
                f'FROZEN_SHA_OR_STAT:{path.name}')
        return raw

    def json(self,path,expected,lane='control'):
        return json.loads(self.get(path,expected,lane))


def members(root,reader):
    manifest=reader.json(root/'delivery_manifest.json',MANIFEST_PINS[root])
    rows=manifest.get('files') or manifest['members']
    if isinstance(rows,dict):
        return rows
    return {r.get('relative_path') or str(Path(r['path']).relative_to(root)):r for r in rows}


def save(path,value):
    raw=wire(value)+b'\n'
    require(sum(x.stat().st_size for x in H.rglob('*') if x.is_file())+len(raw)<=64*MIB,'OUTPUT_CAP')
    with path.open('xb') as stream:
        stream.write(raw)
    return pin(path,raw)


def scope_keys(membership,sources):
    return [[period,n,source,'raw'] for period,natives in sorted(membership.items())
            for n in sorted(natives) for source in sources]


def choose(period,native,idx,transitions,endpoint):
    windows=idx['observations'][str(native)]['windows']
    starts=[x['day_start'] for x in windows if x['day_start']<=endpoint]
    start=min(starts,default=None)
    exact=any(endpoint in (x['day_start'],x['day_end']) for x in windows)
    bracketed=any(x['day_start']<=endpoint<=x['day_end'] for x in windows)
    presence=('CONFIRMED_WINDOW_BOUNDARY' if exact else 'UNKNOWN_INSIDE_WINDOW' if bracketed else
              'OUTSIDE_ALL_OBSERVED_WINDOWS')
    days=(date.fromisoformat(endpoint)-date.fromisoformat(start)).days if start else -1
    return dict(period_id=period,native=native,earliest_observation_in_prefix=start,
                elapsed_calendar_span_days=days,endpoint_evidence=presence,transition=native in transitions)


def load_A73(reader):
    manifest=reader.json(A73/'INPUT_DATA_MANIFEST.json',dict(bytes=21764,sha256=A73_PIN))
    refs={x['path']:x for x in manifest['files']}
    require(manifest['run_id']==A73_RUN and len(refs)==manifest['member_count']==50 and
            manifest['bytes']==66880960,'A73_INPUT_MANIFEST_EXACT')
    complete=reader.json(LIVE/'INPUT_COMPLETE.json',refs[str(LIVE/'INPUT_COMPLETE.json')])
    require(complete['run_id']==A73_RUN and complete['formula_calls']==0 and
            complete['status']=='SHARED_BUCKET08_INPUT_COMPLETE_PENDING_INDEPENDENT_QA','A73_INPUT_COMPLETION')
    return refs,complete


def main():
    reader=Reader()
    a66=members(A66,reader)
    c79=members(C79,reader)
    recipe=reader.json(C79/'axis_recipe.json',c79['axis_recipe.json'])
    summary=reader.json(C79/'batch_summaries_1024.json',c79['batch_summaries_1024.json'])
    published={(str(r['year']),r['bucket']):r for r in summary}
    sources=recipe['source_ids']
    require(sources==sorted(set(sources)) and len(sources)==61,'EXACT_MONTH61_SOURCES')
    # Eligibility bits and native index windows are the sole inputs to sample selection.
    raw=reader.get(A66/'eligibility_axes.npz',a66['eligibility_axes.npz'])
    with np.load(BytesIO(raw),allow_pickle=False) as axis:
        ids=axis['ids']
        require(ids.dtype==np.int64 and len(ids)==21052 and np.all(ids[1:]>ids[:-1]),'AXIS_NATIVE_KEYS')
        periods=axis['periods'].tolist()
        use=ids%64==8
        vectors={k:axis[k] for k in ('next_session_eligible','next_session_transition')}
        require(all(v.shape==(192,2632) for v in vectors.values()),'AXIS_BIT_SHAPE')
    refs,complete=load_A73(reader)
    idx=reader.json(LIVE/'native_index.json',refs[str(LIVE/'native_index.json')])
    qual=reader.json(LIVE/'qualification_binding.json',refs[str(LIVE/'qualification_binding.json')])
    require(idx['run_id']==qual['run_id']==A73_RUN and len(idx['observations'])==354 and
            qual['actual_vendor_published_at'] is None,'NATIVE_INDEX_QUALIFICATION_SCOPE')
    require(set(qual['monthly_eligible'])==set(idx['observations']),'A73_NATIVE_AXIS')
    used_stress=set()
    records={}
    pins=[]
    for yr in YEARS:
        wanted=[f'{yr}{m:02d}' for m in range(1,13)]
        bits={}
        for key,v in vectors.items():
            un=np.unpackbits(v[[periods.index(p) for p in wanted]],axis=1,bitorder='little')
            require(not un[:,len(ids):].any(),'AXIS_ZERO_PADDING')
            bits[key]={p:ids[use&row[:len(ids)].astype(bool)].tolist() for p,row in zip(wanted,un,strict=True)}
        members_by_month=bits['next_session_eligible']
        transition={k:set(v) for k,v in bits['next_session_transition'].items()}
        axes={p:recipe['clocks'][p] for p in wanted}
        full=scope_keys(members_by_month,sources)
        digest=sha256(wire(full)).hexdigest()
        year_ref=published[yr,8]
        require(len(full)==len(set(map(tuple,full)))==year_ref['output_rows'] and
                digest==year_ref['canonical_key_sha256'] and len({k[1] for k in full})==year_ref['unique_native_this_year'],
                'REBUILT_COMPLETE_C79_KEYS')
        picks={}
        sampled={}
        for p,natives in sorted(members_by_month.items()):
            facts=year_ref['months'][p]
            require(natives and natives==sorted(int(n) for n,v in qual['monthly_eligible'].items() if p in v) and
                    len(natives)==facts['eligible']==facts['typed_base_eligible'] and facts['overlay_eligible']==0 and
                    len(set(natives)&transition[p])==facts['transition_uncertain_among_eligible'],
                    f'EXACT_TYPED_ONLY_QUALIFICATION:{p}')
            end=axes[p]['observation_endpoint']
            describe=lambda n:choose(p,n,idx,transition[p],end)
            base=describe(natives[0])
            remaining=[describe(n) for n in natives[1:] if n not in used_stress]
            # Unknown interior observations do not rank as missing. Breaking ties
            # after known absence uses only elapsed archive span and native ID.
            score=lambda q:(not q['transition'],q['endpoint_evidence']!='OUTSIDE_ALL_OBSERVED_WINDOWS',
                            q['elapsed_calendar_span_days'],q['native'])
            stress=min(remaining,key=score) if remaining else None
            if stress is not None:
                used_stress.add(stress['native'])
            picks[p]=dict(control=base,stress=stress,score_at=axes[p]['score_at'],observation_endpoint=end)
            sampled[p]=[base['native']]+([stress['native']] if stress is not None else [])
        sample=scope_keys(sampled,sources)
        require(len(set(map(tuple,sample)))==len(sample) and set(map(tuple,sample))<=set(map(tuple,full)),
                'SAMPLE_WITHIN_C79_SCOPE')
        pins.append(save(H/f'full_keys_{yr}.json',full))
        records[yr]=dict(full_key_sha256=digest,full_keys=len(full),unique_native=year_ref['unique_native_this_year'],
                         qualified_security_months=year_ref['eligible_security_months'],monthly_axis=axes,
                         membership=members_by_month,sample=sample,picks=picks,
                         unfilled_second_seats=[p for p,t in picks.items() if t['stress'] is None],
                         sample_key_sha256=sha256(wire(sample)).hexdigest())
    pins.append(save(H/'prespecified_scope.json',dict(bucket=8,years=records,sources=sources,
        archive_span_is_not_listing_age=True,actual_vendor_publication=None,
        rule='Each month lowest eligible ID; second seat is an unused distinct stress native over both years. Prioritize qualification transition, then known absence outside all archive windows, then shortest elapsed prefix span and smallest ID. Endpoint inside a window is unproven by its bounds. Never inspect values or outputs before freeze.')))
    groups=complete['source_groups']
    require(len(groups)==13 and sum(g['facts']['bytes'] for g in groups)==63320321 and
            sum(g['rows'] for g in groups)==790079,'A73_EXACT_NEXT_READSET')
    require(len(complete['public_references'])==3 and sum(x['bytes'] for x in complete['public_references'].values())==301548,
            'EXACT_NEXT_PUBLIC_READSET')
    pins.append(save(H/'scope_native.json',dict(pid=os.getpid(),mode='METADATA_ONLY',peak_rss_bytes=rss(),
        reads=list(reader.reads.values()),control_bytes=reader.bytes['control'],quote_body_reads=0,formula_calls=0,
        previous_control_inspection_bytes_reported_separately=True)))
    ready=save(H/'SAMPLE_FROZEN.json',dict(status='METADATA_ONLY_SAMPLE_FROZEN_BEFORE_QUOTE_VALUES',files=pins,
        planned_A73_manifest=A73_PIN,planned_A73_run=A73_RUN,price_body_opens=0,
        full_key_counts={y:r['full_keys'] for y,r in records.items()},sample_key_counts={y:len(r['sample']) for y,r in records.items()}))
    print(json.dumps(dict(pid=os.getpid(),ready=ready,years={y:(r['full_keys'],len(r['sample']),r['sample_key_sha256'])
        for y,r in records.items()}),ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
