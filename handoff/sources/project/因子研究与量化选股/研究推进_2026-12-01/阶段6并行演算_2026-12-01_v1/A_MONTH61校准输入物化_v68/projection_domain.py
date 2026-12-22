"""A68 narrow Arrow mapping. No filesystem access or numerical factors."""
from datetime import date, datetime, timezone
from hashlib import sha256
import json

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

COLUMNS=('ticker','date','permaticker','source_row_id','field_issue_mask','lastupdated','available_at',
         'high','low','close','closeadj','closeunadj','volume')
PRICES=COLUMNS[7:]
OVERLAY_COLUMNS=COLUMNS+('source_ticker','security_id','snapshot_id','ordinary_start',
       'identity_mapping_version','mapping_basis','ordinary_observation_ready','mapping_confirmed_in_fixed_snapshot')
UTC=pa.timestamp('ns',tz='UTC')
T=pa

SCHEMA=pa.schema([
    ('native_security_id',pa.int64()),('ticker',pa.string()),('date',pa.date32()),
    ('source_row_id',pa.int64()),('original_row_group',pa.int32()),('original_row_offset',pa.int64()),
    ('source_namespace_id',pa.uint8()),('carrier_row_group',pa.int32()),('carrier_row_offset',pa.int64()),
    ('carrier_physical_ordinal',pa.int64()),('field_issue_mask',pa.uint16()),('source_lastupdated_date',pa.date32()),
    ('assumed_available_at',UTC),('published_at',UTC),('available_at',UTC),('ordinary_observation_ready',pa.bool_()),
    *[(name,pa.float64()) for name in PRICES],
    *[(name+'_purpose_quality_ready',pa.bool_()) for name in PRICES],
    *[(name+'_domain_ready',pa.bool_()) for name in PRICES],
])


def known_day(values):
    t=values.type
    if pa.types.is_date32(t):
        return values
    if not (pa.types.is_date64(t) or pa.types.is_timestamp(t) and t.tz is None):
        raise ValueError('DATE_ONLY_OR_TIMEZONELESS_MIDNIGHT_REQUIRED:'+str(t))
    d=pc.cast(values,pa.date32(),safe=True)
    assert pc.all(pc.fill_null(pc.equal(pc.cast(d,t,safe=True),values),True)).as_py() is not False
    return d


def validate_schema(schema,overlay):
    names=OVERLAY_COLUMNS if overlay else COLUMNS
    assert set(names)<=set(schema.names) and len(schema.names)==len(set(schema.names))
    for col in names:
        t=schema.field(col).type
        if col in ('date','lastupdated','ordinary_start'):
            assert pa.types.is_date32(t) or overlay and (
                pa.types.is_date64(t) or pa.types.is_timestamp(t) and t.tz is None), (col,str(t))
        elif col=='available_at':
            assert t==UTC,(col,str(t))
        elif col in ('permaticker','source_row_id'):
            assert pa.types.is_int64(t),(col,str(t))
        elif col=='field_issue_mask':
            assert pa.types.is_uint16(t)
        elif col in PRICES:
            assert pa.types.is_float64(t),(col,str(t))
        elif col in ('ordinary_observation_ready','mapping_confirmed_in_fixed_snapshot'):
            assert pa.types.is_boolean(t),(col,str(t))
        else:
            assert pa.types.is_string(t) or pa.types.is_large_string(t),(col,str(t))
    return {name:str(schema.field(name).type) for name in names}


def check_overlay(table,mapping,snapshot):
    cols=['permaticker','ticker','source_ticker','security_id','snapshot_id','identity_mapping_version',
          'mapping_basis','ordinary_observation_ready','mapping_confirmed_in_fixed_snapshot']
    assumed=known_day(table['ordinary_start']).to_pylist()
    observed=known_day(table['date']).to_pylist()
    for r,sep,day in zip(table.select(cols).to_pylist(),assumed,observed,strict=True):
        n=r['permaticker']
        m=mapping[n]
        assert r['ticker']==r['source_ticker']==m['source_ticker']
        assert r['security_id']==m['security_id'] and r['snapshot_id']==snapshot
        assert r['identity_mapping_version']=='missing-prices-overlay-v1'
        assert r['mapping_basis']=='DIRECT_SAME_NATIVE_FIGI_CUSIP_AND_EXPLICIT_SEPARATION'
        assert r['ordinary_observation_ready'] is r['mapping_confirmed_in_fixed_snapshot'] is True
        assert sep==date.fromisoformat(m['ordinary_observation_start']) and day>=sep


def exact_hash(table, columns=None):
    """Compare logical buffers including NULL mask, IEEE value bits and row order."""
    h=sha256()
    for k in table.column_names if columns is None else columns:
        column=table[k].combine_chunks()
        t=column.type
        h.update(json.dumps([k,str(t),len(column)],ensure_ascii=False).encode()+b'\n')
        h.update(np.packbits(pc.is_null(column).to_numpy(zero_copy_only=False),bitorder='little').tobytes())
        if pa.types.is_string(t) or pa.types.is_large_string(t):
            h.update(json.dumps(column.to_pylist(),ensure_ascii=False,separators=(',',':')).encode())
        else:
            if pa.types.is_timestamp(t):
                column=pc.cast(column,pa.int64())
            elif pa.types.is_date32(t):
                column=pc.cast(column,pa.int32())
            fill=False if pa.types.is_boolean(column.type) else 0
            a=pc.fill_null(column,pa.scalar(fill,type=column.type)).to_numpy(zero_copy_only=False)
            h.update(a.tobytes())
        h.update(b'\n')
    return h.hexdigest()


def select(table,bounds):
    """Vectorized physical early filter by native bound; preserve offset."""
    d=known_day(table['date'])
    vals=pa.array(sorted(bounds),pa.int64())
    pos=pc.index_in(table['permaticker'],value_set=vals)
    maxima=pa.array([bounds[n] for n in sorted(bounds)],pa.date32())
    day_min=pa.array([date(1997,12,31)]*len(vals),pa.date32())
    lo=pc.take(day_min,pos)
    hi=pc.take(maxima,pos)
    ok=pc.fill_null(pc.and_kleene(pc.greater_equal(d,lo),pc.less_equal(d,hi)),False)
    offset=pa.array(np.flatnonzero(ok.to_numpy(zero_copy_only=False)),pa.int64())
    return table.filter(ok),offset


def normalize(raw,offset,reader,source,rg,carrier_start,overlay_map):
    """Identity passthrough for price/volume plus exact physical provenance."""
    ns=2 if overlay_map else 1
    if overlay_map:
        check_overlay(raw,overlay_map,source['source_snapshot_id'])
    ordinal=raw['source_row_id'].to_pylist()
    original=reader.locate(ordinal)
    n=len(raw)
    loc_group=pa.array(np.full(n,rg,dtype=np.int32))
    logical={
        'native_security_id':raw['permaticker'],
        'ticker':pc.cast(raw['ticker'],pa.string()),
        'date':known_day(raw['date']),
        'source_row_id':raw['source_row_id'],
        'original_row_group':original['source_row_group'],
        'original_row_offset':original['source_row_offset'],
        'source_namespace_id':pa.array(np.full(n,ns,dtype=np.uint8)),
        'carrier_row_group':loc_group,'carrier_row_offset':offset,
        'carrier_physical_ordinal':pc.add(offset,pa.scalar(carrier_start,pa.int64())),
        'field_issue_mask':raw['field_issue_mask'],
        'source_lastupdated_date':known_day(raw['lastupdated']),
        'assumed_available_at':raw['available_at'],
        'published_at':pa.nulls(n,UTC),'available_at':pa.nulls(n,UTC),
        'ordinary_observation_ready':raw['ordinary_observation_ready'] if overlay_map else pa.nulls(n,pa.bool_()),
    }
    assert raw['permaticker'].null_count==raw['source_row_id'].null_count==0
    for f in PRICES:
        x=raw[f]
        logical[f]=x
        logical[f+'_purpose_quality_ready']=reader.purpose_field_quality(raw,[f])
        lo=pc.greater_equal(x,0) if f=='volume' else pc.greater(x,0)
        logical[f+'_domain_ready']=pc.and_kleene(pc.is_finite(x),lo)
    prepared=pa.Table.from_arrays([logical[field.name] for field in SCHEMA],schema=SCHEMA)
    input_prices=exact_hash(raw,PRICES)
    assert input_prices==exact_hash(prepared,PRICES)
    return prepared,input_prices


def fixture(reader):
    # Use the same conversion and rejects before opening either real source.
    from types import SimpleNamespace
    original=reader.spec
    reader.spec=dict(source_row_group_prefix=[0,5,10],source={'source_rows':10})
    dt=datetime(2024,5,13)
    raw=pa.table(dict(ticker=['BKHA']*3,date=pa.array([dt]*3,pa.timestamp('ns')),
        permaticker=pa.array([641563]*3,pa.int64()),source_row_id=pa.array([1,5,7],pa.int64()),
        field_issue_mask=pa.array([0,8,512],pa.uint16()),
        lastupdated=pa.array([dt]*3,pa.timestamp('ns')),
        available_at=pa.array([datetime(2024,5,14,20,tzinfo=timezone.utc),None,None],UTC),
        **{f:pa.array([None,0.0,-0.0] if f=='volume' else [1.25,None,2.5],pa.float64()) for f in PRICES},
        source_ticker=['BKHA']*3,security_id=['SHARADAR:641563']*3,snapshot_id=['S']*3,
        ordinary_start=pa.array([dt]*3,pa.timestamp('ns')),
        identity_mapping_version=['missing-prices-overlay-v1']*3,
        mapping_basis=['DIRECT_SAME_NATIVE_FIGI_CUSIP_AND_EXPLICIT_SEPARATION']*3,
        ordinary_observation_ready=[True]*3,mapping_confirmed_in_fixed_snapshot=[True]*3))
    m={641563:dict(source_ticker='BKHA',security_id='SHARADAR:641563',ordinary_observation_start='2024-05-13')}
    validate_schema(raw.schema,True)
    t,_=normalize(raw,pa.array([0,1,2],pa.int64()),reader,{'source_snapshot_id':'S'},0,0,m)
    assert t['close_purpose_quality_ready'].to_pylist()==[True,False,False]
    assert t['original_row_group'].to_pylist()==[0,1,1] and t['original_row_offset'].to_pylist()==[1,0,2]
    assert t['assumed_available_at'].null_count==2 and t['available_at'].null_count==3
    assert t['volume'].to_pylist()==[None,0.0,-0.0] and np.signbit(t['volume'][2].as_py())
    assert select(raw,{641563:date(2024,5,12)})[0].num_rows==0
    for rejected in [raw.set_column(raw.schema.get_field_index('date'),'date',pa.array([datetime(2024,5,12)]*3,pa.timestamp('ns'))),
                     raw.set_column(raw.schema.get_field_index('date'),'date',pa.array([datetime(2024,5,13,1)]*3,pa.timestamp('ns'))),
                     raw.set_column(raw.schema.get_field_index('security_id'),'security_id',pa.array(['SHARADAR:641785']*3))]:
        try:
            check_overlay(rejected,m,'S')
        except (AssertionError,ValueError,pa.ArrowInvalid):
            pass
        else:
            raise ValueError('REJECTED_OVERLAY_FIXTURE_ADMITTED')
    reader.spec=original
    return dict(rows=3,bit_preservation=True,actual_available_at_null=True,missing_assumption_preserved=True,
                exact_separation_and_identity_negatives=3,strict_midnight_conversion=True,orig_locator_edges=True,
                zero_is_observation=True,range_filtered_before_output=True)
