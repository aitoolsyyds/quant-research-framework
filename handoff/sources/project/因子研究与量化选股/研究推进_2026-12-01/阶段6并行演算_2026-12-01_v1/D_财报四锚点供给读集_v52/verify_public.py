"""Read back D52 metadata, verify physical schema from two trailers, exercise synthetic key projection."""
from datetime import date
import json
from pathlib import Path
import os
import resource
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

import prepare_plan as plan_code
from project_keys import KeyPages, key_state, project, routing

HERE = Path(__file__).resolve().parent

def read_json(p):
    return json.loads(p.read_bytes())

def test_projection():
    with tempfile.TemporaryDirectory(dir=HERE) as out:
        root = Path(out)
        path = root/'synthetic.parquet'
        data = pa.table({'parquet_physical_ordinal': range(7),
                         'k0': ['ABC','ABC','ABC','ABC','ABC','ZZZ','OLD'],
                         'k1': ['ARY','MRY','ARQ','UNKNOWN','ARQ','ARQ','ARQ'],
                         'k2': ['2018-01-01','2018-01-03','2026-01-04',None,'invalid','2018-02-02','2018-01-20'],
                         'k3': ['2017-12-31']*7, 'forbidden_synthetic_payload':['never read']*7})
        pq.write_table(data,path,row_group_size=3)
        st = path.stat()
        fpin = {'path':path.name,'bytes':st.st_size,'mtime_ns':st.st_mtime_ns}
        footer, footer_offset = plan_code.Inputs().footer(path,fpin)
        meta = pq.ParquetFile(pa.BufferReader(footer)).metadata
        cursor = 0
        groups = []
        for i in range(meta.num_row_groups):
            rg = meta.row_group(i)
            spans = [plan_code.amount(rg,k) for k in range(5)]
            assert all(st+num<=footer_offset for st,num,_ in spans)
            groups.append(dict(rg=i,rows=rg.num_rows,ordinal_start=cursor,spans_by_column=spans))
            cursor += rg.num_rows
        routes = {'ARTIFICIAL:1':{'scope':'BOUND_TICKER_CANDIDATES', 'tickers':['ABC','OLD'],'evidence':'synthetic known'},
                  'ARTIFICIAL:2':{'scope':'PARTIAL_TICKER_CANDIDATES','tickers':['ABC'],'evidence':'synthetic collision'},
                  'ARTIFICIAL:3':{'scope':'UNRESOLVED','tickers':[],'evidence':'synthetic unknown'}}
        plan = {'g5_root':str(root),'targets':list(routes), 'key_columns':list(plan_code.KEYS),
                'anchors':[{'decision_date':'2026-01-02'}], 'footer_cache_sha256':plan_code.sha(footer),
                'next_key_only_cap_proposed':{'page_bytes':1<<20,'output_bytes':4<<20,'rss_bytes':1<<30,'max_seconds':10},
                'parts':[{'part_id':'artificial','key_pin':fpin,'row_groups':groups,
                          'key_footer_cache':[0,len(footer),plan_code.sha(footer)]}]}
        output = root/'key_run'
        project(plan,footer,routes,output)
        rows = [json.loads(x) for x in (output/'artificial.ndjson').read_text().splitlines()]
        assert [r['parquet_physical_ordinal'] for r in rows] == [0,3,4,6]
        assert rows[0]['candidate_security_ids']==['ARTIFICIAL:1','ARTIFICIAL:2'] and rows[-1]['candidate_security_ids']==['ARTIFICIAL:1']
        assert rows[1]['state']==rows[2]['state']=='UNKNOWN_KEY_CONTROL'
        audit = read_json(output/'key_io.json')
        assert audit['candidate_state_counts']=={'CANDIDATE_ARY_ARQ':2,'NON_CONSUMED_DIMENSION':1,
                                               'KNOWN_FUTURE_FILING_DAY':1,'UNKNOWN_KEY_CONTROL':2}
        assert audit['bytes']==sum(x[1] for g in groups for x in g['spans_by_column'])
        assert audit['status']=='COMPLETE_KEY_CANDIDATES_ONLY'
        assert key_state('ARY','2026-01-02',date(2026,1,2))=='CANDIDATE_ARY_ARQ'
        try:
            routing(list(routes), {'ARTIFICIAL:3':routes['ARTIFICIAL:3']})
        except ValueError:
            pass
        else:
            raise AssertionError('missing requested target accepted')
        ledger={'reads':[],'bytes':0}
        with KeyPages(path,ledger,cap=64) as file:
            try:
                file.read(4)
            except ValueError:
                pass
            else:
                raise AssertionError('read outside planned spans')
            file.spans=[(4,128)]
            file.seek(4)
            try:
                file.read(65)
            except ValueError:
                pass
            else:
                raise AssertionError('read beyond cap')
            assert ledger=={'reads':[],'bytes':0}
        return {'origin':'ARTIFICIAL', 'key_rows':7,'retained_ordinals':[0,3,4,6],
                'actual_selected_column_bytes':audit['bytes'], 'read_calls':len(audit['reads']),
                'cases':['overlapping ticker candidates','old ticker','known future',
                         'explicit excluded dimension','malformed filing and unknown dimension',
                         'decision day retained for calendar gate','missing requested ID rejected',
                         'range read rejected before body','cap rejected before body']}

def main():
    p = read_json(HERE/'key_plan.json')
    f = read_json(HERE/'field_map.json')
    body = (HERE/'key_footers.bin').read_bytes()
    assert plan_code.sha(body)==p['footer_cache_sha256']
    assert p['expected_output_keys']==len({(row['period_id'],sid,s['source_id']) for row in p['anchors']
                                          for sid in row['security_ids'] for s in f['sources']})
    assert len(p['parts'])==177==len({q['part_id'] for q in p['parts']})
    assert sum(g['rows'] for q in p['parts'] for g in q['row_groups'])==p['g5_key_rows']
    assert sum(v[1] for q in p['parts'] for g in q['row_groups']
               for v in g['spans_by_column'])==p['key_projected_compressed_bytes']
    end = 0
    for q in p['parts']:
        offset,size,hash_value=q['key_footer_cache']
        assert offset==end and plan_code.sha(body[offset:offset+size])==hash_value
        end += size
    assert end==len(body)
    extra = plan_code.Inputs()
    part = p['parts'][0]
    exemplar = {}
    for kind in ('facts','quality'):
        pin = part['fact_quality_candidates'][kind]
        cache, _ = extra.footer(Path(p['g5_root'])/pin['path'],pin)
        parquet = pq.ParquetFile(pa.BufferReader(cache))
        expected = f['fact_columns' if kind=='facts' else 'quality_columns']
        assert set(expected) <= set(parquet.schema_arrow.names)
        assert all(g['rows']==parquet.metadata.row_group(g['rg']).num_rows for g in part['row_groups'])
        exemplar[kind] = {'fields': len(expected), 'rgs':parquet.num_row_groups}
        if kind=='facts':
            assert not(set(f['G5_reader_virtual_clocks_always_null_not_physical_columns']) & set(parquet.schema_arrow.names))
    historical = extra.json(plan_code.A45/'exact_fact_quality_plan.json')
    aggregate = {'physical_rows_per_kind':{},'projected_column_bytes_per_kind':{}}
    for kind in ('facts','quality'):
        rows = [g for entry in historical['readset'] if entry['kind']==kind for g in entry['row_group_plan']]
        aggregate['physical_rows_per_kind'][kind] = sum(g['rows'] for g in rows)
        aggregate['projected_column_bytes_per_kind'][kind] = sum(g['compressed_bytes'] for g in rows)
    fixture = test_projection()
    result={'status':'PASS_METADATA_AND_ARTIFICIAL_KEY_PROJECTOR_ONLY','pid':os.getpid(),
            'native_readback_footer_bytes':extra.footer_bytes,'extra_footer_ledger':extra.footers,
            'extra_control_metadata_bytes':extra.control_bytes,'extra_control_metadata':extra.control,
            'real_per_part_exemplar_field_schema':exemplar, 'artificial_key_fixture':fixture,
            'historical_A45_footprint_not_D52_estimate':aggregate,
            'real_financial_key_or_numeric_pages_read':0, 'rss_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}
    plan_code.dump(HERE/'verification.json',result)
    print(json.dumps(result,ensure_ascii=False),flush=True)

if __name__=='__main__':
    main()
