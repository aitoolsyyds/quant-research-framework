"""Read verified prepared wave input and create each independent monthly roster DTO."""
from pathlib import Path
import hashlib
import io
import json

import numpy as np


def load(root,period):
    root=Path(root)
    ready=json.loads((root/'READY.json').read_bytes())
    if period not in ready['months'] or ready['status']!='PREPARED_INPUT_ONLY_AWAITING_STAGE_ACCEPTANCE':
        raise ValueError('EXACT_PREPARED_MONTH')
    def take(name):
        b=(root/name).read_bytes()
        p=ready['members'][name]
        if len(b)!=p['bytes'] or hashlib.sha256(b).hexdigest()!=p['sha256']:
            raise ValueError('PREPARED_MONTH_DTO_MEMBER_DRIFT')
        return b
    dto=json.loads(take(period+'.dto.json'))
    meta=json.loads(take('WAVE_NODES.json'))
    with np.load(io.BytesIO(take('WAVE_RASTER.npz')),allow_pickle=False) as archive:
        axes=archive['keys'].tolist()
        indexes=[axes.index(k) for k in dto['rows']]
        if len(indexes)!=19 or len(set(indexes))!=19:
            raise ValueError('18_OWN_HISTORICAL_NODES_AND_ONE_DELAYED_OUTPUT')
        if dto['rows'][:-1]!=list(dto['references']) or dto['rows'][-1]!='DELAYED:'+period:
            raise ValueError('EXACT_DTO_REFERENCES_AND_DELAYED_ORDER')
        result={k:archive[k][indexes] for k in ('state','reason','exchange_line','sic_line','life_line')}
        result.update(native=archive['native'],master_line=archive['master_line'],
                      date=np.asarray([meta['nodes'][k]['node']['date_key'] for k in dto['rows']]))
    if len(result['native'])!=21052 or result['state'].shape!=(19,21052):
        raise ValueError('EXACT_DTO_NATIVE_AXIS')
    for i,k in enumerate(dto['rows']):
        slot=meta['nodes'][k]
        actual={s:int(np.count_nonzero(result['state'][i]==v)) for s,v in meta['state_codes'].items()}
        if actual!=slot['census']:
            raise ValueError('DTO_CENSUS_DIFF')
    eligible={f'SHARADAR:{int(n)}' for n in result['native'][result['state'][-1]==1]}
    if eligible!=set(dto['task']['output_ids']):
        raise ValueError('DTO_OUTPUT_ELIGIBILITY_DIFF')
    index=dict(nodes=dto['references'],state_codes=meta['state_codes'],reason_codes=meta['reason_codes'])
    return dto,index,result
