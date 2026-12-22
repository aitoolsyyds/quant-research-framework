"""Test the actual entry's day serialization and anchor parity with the frozen artificial backend."""
import io
import json
import os
from pathlib import Path
import sys

import numpy as np
import entry as e

controls=[]
b,rules,io_helper,adopted,template,proof,pins,anchors,price=e.setup(controls)
roles=template['reference_sources_trace_only_never_open']
forbid={r['path'] for r in roles}|{pins['compressed_prepared_intervals']['path'],pins['independent_monthly_anchor_bits']['path']}
def audit(event,args):
    if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
        path=Path(os.fsdecode(args[0]))
        if str(path) in forbid or path.suffix in ('.parquet','.zip','.gz') or (
                path.suffix=='.npz' and not path.is_relative_to(e.HERE)):
            raise AssertionError(f'forbidden non-artificial body {path.name}')
sys.addaudithook(audit)
sys.path.insert(0,str(e.D))
try:
    fixture=b.load_frozen(e.D,'test_artificial.py',e.PUBLIC[e.D/'delivery_manifest.json'],'_c123_d65_artificial')
finally:
    sys.path.pop(0)
consumer=b.consumer()
canon,payload,calendar,locator,rows=fixture.fixture()
prepared_source={k:e.control(Path(pins[k]['path']),pins[k],controls) for k in ('engine','predicate')}
backend=rules.bind_engine(prepared_source['engine'],prepared_source['predicate'],fixture.CANON,
                          canon,payload,calendar,locator)
days=['2019-12-31','2020-01-02','2020-01-03']
apps=list(b.schedule(rows,days))
q=rules.Qualification(backend,origin='ARTIFICIAL',source_pins=locator,trusted_nodes=[x['qualification_node'] for x in apps])
checks=[]
def check(name,value):
    assert value,name
    checks.append(name)
def rejects(name,action):
    try:
        action()
    except (ValueError,FileExistsError):
        checks.append(name)
    else:
        raise AssertionError(name)

check('exact_real_eight_dates_metadata',len(adopted)==8 and tuple(x['observation_session'] for x in adopted)==e.DATES)
check('real_qualification_prepared_scope_only',
      sum(pins[k]['bytes'] for k in ('compressed_prepared_intervals','independent_monthly_anchor_bits'))==1657022
      and len(pins)==6 and len(roles)==7 and len(price)==6 and sorted(anchors)==[35,44])
check('four_exact_a66_month_roles', list(e.ANCHOR.values())==
      [('201001','month_end'),('201001','next_session'),('202012','month_end'),('202012','next_session')])
check('holiday_and_distinct_two_clocks',apps[0]['decision_session']=='2020-01-02' and
      apps[0]['qualification_asof_at']=='2020-01-02T21:00:00+00:00' and apps[0]['score_at'].endswith('21:00:01+00:00'))
out=e.HERE/'artificial_run_v1'
out.mkdir()
result=e.materialize(out,b,consumer,q,rows,apps,lambda day,axes: None,None,rss=io_helper.rss)
check('all_candidate_axes_committed',result['dates']==3 and result['candidate_positions']==63156)
for app,ref in zip(apps,result['commits'],strict=True):
 data=json.loads(Path(ref['path']).read_bytes())
 check('actual_clocks_null_'+app['observation_session'],data['actual_available_at'] is data['actual_published_at'] is None)
 with np.load(data['files']['array']['path'],allow_pickle=False) as arr:
    x={k:arr[k] for k in arr.files}
 mock_ids=np.flip(x['native'])
 ix=list(range(len(mock_ids)-1,-1,-1))
 packed={s:np.packbits((x['state'][:,ix]==k),axis=1,bitorder='little')
         for s,k in [('eligible',1),('unknown',2)]}
 synth=dict(ids=mock_ids,periods=np.array(['SYNTHETIC']),
      next_session_eligible=packed['eligible'],next_session_unknown=packed['unknown'])
 check('per_native_anchor_reordered_axis_'+app['observation_session'],
       e.compare_anchor(x,synth,'SYNTHETIC','next_session')['compared_native_count']==21052)
 wrong=synth|{'next_session_unknown':packed['unknown'].copy()}
 wrong['next_session_unknown'][0,0]^=1
 rejects('anchor_wrong_1bit_'+app['observation_session'],lambda:e.compare_anchor(x,wrong,'SYNTHETIC','next_session'))
 check('state_and_provenance_arrays_'+app['observation_session'],
       x['state'].shape==(1,21052) and int(x['state'].max())==2
       and {'reason','transition_packbits','venue_flags','venue_basis','exchange_line','life_line','sic_line'}<=set(x))
rejects('no_repeat_publish',lambda:e.materialize(out,b,consumer,q,rows,apps,lambda day,axes: None,None,rss=io_helper.rss))
bad=e.HERE/'artificial_failure_v1'
bad.mkdir()
def forced_mismatch(day,axes):
    if day==days[1]:raise ValueError('ARTIFICIAL_SECOND_DATE_MISMATCH')
rejects('local_failure_stops_future_commits',lambda:e.materialize(bad,b,consumer,q,rows,apps,forced_mismatch,None,rss=io_helper.rss))
check('failure_preserves_first_commit_without_ready',len(list(bad.glob('*.commit.json')))==1 and not (bad/'READY.json').exists())
check('bounded_gzip_decode',io_helper.inflate_prepared(__import__('gzip').compress(b'fixture'),7,cap=64)==b'fixture')
rejects('inflate_length_drift',lambda:io_helper.inflate_prepared(__import__('gzip').compress(b'fixture'),6,cap=64))
with (e.HERE/'artificial_result.json').open('x') as h:
    json.dump(dict(status='PUBLIC_ARTIFICIAL_ENTRY_PASS',checks=checks,pid=os.getpid(),peak_rss=io_helper.rss(),
                   dates=3,candidate_positions=63156,real_qualification_body_reads=0,price_reads=0,effects=False),h,indent=2)
print(f'C123_PUBLIC_PASS pid={os.getpid()} checks={len(checks)} candidates=63156',flush=True)
