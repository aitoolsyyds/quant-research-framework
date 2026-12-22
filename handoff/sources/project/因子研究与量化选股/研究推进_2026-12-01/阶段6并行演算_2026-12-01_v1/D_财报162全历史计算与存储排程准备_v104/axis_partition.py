"""Read A66's small qualification-control bitmap, never bodies of fiscal inputs."""
from collections import Counter
from io import BytesIO
from pathlib import Path
import hashlib
import json
import numpy as np

from plan_storage import H,A66,SOURCES


def digest(ids):
    return hashlib.sha256(''.join(f'SHARADAR:{n}\n' for n in ids).encode()).hexdigest()


def main():
    p=A66/'eligibility_axes.npz'
    buf=p.read_bytes()
    sha=hashlib.sha256(buf).hexdigest()
    assert (len(buf),sha)==(118206,'560038328d109fcfe489b55ec818b357917af1ea8d6e4c7f09a4f2a3518ac9f0')
    calendar=json.loads((H/'monthly_schedule.json').read_bytes())
    months=calendar['months']
    with np.load(BytesIO(buf),allow_pickle=False) as z:
        ids,periods=z['ids'],z['periods'].tolist()
        assert len(ids)==21052 and len(set(ids))==len(ids)
        def load(name):
            return np.unpackbits(z[name],axis=1,bitorder='little')[:,:len(ids)].astype(bool)
        eligible=load('next_session_eligible')
        unknown=load('next_session_unknown')
        transition=load('next_session_transition')
        assert not np.any(eligible&unknown)
        records=[]
        sample=Counter()
        for i,m in enumerate(months):
            assert periods[i]==m['period']
            natives=sorted(int(n) for n in ids[eligible[i]])
            assert len(natives)==m['eligible_natives'] and int(unknown[i].sum())==m['unknown_outside_required_axis']
            assert int((transition[i]&eligible[i]).sum())==m['included_transition_uncertain']
            groups={k:[] for k in range(64)}
            for n in natives:
                groups[n%64].append(n)
            records.append(dict(period=m['period'],clock=m['decision_at'],count=len(natives),ordered_native_sha=digest(natives),
                 buckets=[dict(bucket=k,natives=len(v),keys=len(v)*162,native_sha=digest(v)) for k,v in groups.items()]))
            if m['period']=='201001':
                sample.update({n:1 for n in natives})
        assert sum(r['count'] for r in records)==calendar['security_months']==489677
        now=next(r for r in records if r['period']=='202012')
        i=periods.index('202012')
        expected_D99=json.loads((H.parent/'D_财报75严格四季流量完整月池准备_v99/execution_plan.json').read_bytes())['targets']
        assert set(expected_D99)=={f'SHARADAR:{int(n)}' for n in ids[eligible[i]]} and now['count']==2590
    out=dict(status='D104_192_A66_NATIVE_BITSETS_GEOMETRY_VERIFIED',
      axes=dict(path=str(p),bytes=len(buf),sha256=sha),scope=records,
      native_count=21052,unknown_not_fabricated=True,month_count=len(records),accepted_202012_exact_set_matches=True)
    with (H/'axis_partition_audit.json').open('x') as f:json.dump(out,f,ensure_ascii=False,separators=(',',':'))
    first=records[0]
    assert first['period']=='201001'
    first.update(eligible_native_ids=sorted(sample),
          sources_by_lane={k:n for k,(_,n) in SOURCES.items()},
          keys_by_lane=months[0]['keys_by_group'],expected_keys=months[0]['total_keys'])
    with (H/'candidate_first_month_scope.json').open('x') as f:
        json.dump(dict(status='D104_PROPOSED_FIRST_NEW_MONTH_NOT_RELEASED',scope=first,scope_census_clock='next-session close+1s',
          axes=out['axes'],operating_policy='201001 all 162 lanes on the exact 2595 historical eligible natives. '
              'Before executing real formulas, verify 202012 reversible codec on fixed seeds and obtain independent 201001 predeclared expectations. '
              'No labels or effects.',next_candidate='201002 all 162 only after pilot acceptance'),
          f,ensure_ascii=False,separators=(',',':'))
    print('D104_AXIS',len(records),sum(x['count'] for x in records),first['count'],first['expected_keys'],first['ordered_native_sha'])

if __name__=='__main__':
    main()
