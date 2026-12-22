"""Read one public Parquet footer for NEW coverage statistics, never value pages."""
import hashlib,io,json,struct
from pathlib import Path
import pyarrow.parquet as pq
import requests

H=Path(__file__).resolve().parent
BASE=H.parent
rows=json.loads((BASE/'527项完整证据.json').read_text())
wanted=[r['定义ID'].split(':')[-1]for r in rows if r['研究优先级']in ['P1','P2']and r['来源']=='OSAP'and '实际字段'in r['现成逐股值']]
tree=json.loads((BASE/'evidence/openap_panel_tree.json').read_text())
entry=next(r for r in tree if r['path']=='Firm Level Characteristics/Predictors.parquet')
url='https://huggingface.co/datasets/OpenSourceAP/CrossSection/resolve/Data-Release-2026.10/Firm%20Level%20Characteristics/Predictors.parquet'
output=H/'OPENAP_FOOTER_COVERAGE.json'
if output.exists():
    d=json.loads(output.read_text())
    assert d['file_bytes']==entry['size']and set(d['signals'])==set(wanted)
    print('Reused saved footer evidence; no network request.')
else:
    def get_range(a,b,cap):
        with requests.get(url+f'?coverage_footer={a}',headers={'Range':f'bytes={a}-{b}','Accept-Encoding':'identity'},timeout=40,stream=True)as r:
            if r.status_code!=206 or not r.headers.get('Content-Range','').startswith(f'bytes {a}-'):
                raise RuntimeError('Range refused; panel body NOT read')
            body=r.raw.read(cap+1,decode_content=True)
            if len(body)>cap:raise RuntimeError('Footer budget exceeded')
            return body,r.headers['Content-Range']
    size=entry['size'];tail,cr1=get_range(size-8,size-1,8)
    assert tail[-4:]==b'PAR1';n=struct.unpack('<I',tail[:4])[0];assert n<2_000_000
    footer,cr2=get_range(size-8-n,size-9,n);md=pq.read_metadata(io.BytesIO(b'PAR1'+footer+tail))
    names=md.schema.names;date_index=names.index('yyyymm');signal={}
    date_min=[];date_max=[]
    for i in range(md.num_row_groups):
        stats=md.row_group(i).column(date_index).statistics
        if stats and stats.has_min_max:date_min.append(int(stats.min));date_max.append(int(stats.max))
    for name in wanted:
        ci=names.index(name);known_nulls=0;covered_rows=0;missing_groups=0;nonempty_group_date_bounds=[]
        for i in range(md.num_row_groups):
            rg=md.row_group(i);st=rg.column(ci).statistics;dt=rg.column(date_index).statistics
            if st is None or st.null_count is None:missing_groups+=1;continue
            covered_rows+=rg.num_rows;known_nulls+=st.null_count
            if rg.num_rows>st.null_count and dt and dt.has_min_max:
                nonempty_group_date_bounds.append([int(dt.min),int(dt.max)])
        signal[name]={'row_groups':md.num_row_groups,'groups_missing_null_stats':missing_groups,
            'rows_with_null_metadata':covered_rows,'null_rows_metadata':known_nulls,
            'non_null_rows_metadata':covered_rows-known_nulls,
            'all_groups_have_null_stats':missing_groups==0,
            'nonempty_group_date_bounds':nonempty_group_date_bounds,
            'interpretation':'Footer non-null counts only. Non-null can include NaN. Group date ranges do NOT prove each stock/month or exact signal endpoint.',
            'project_version_equivalence_verified':False,'recent_years_per_security_coverage_verified':False}
    d={'url':url,'file_bytes':size,'received_bytes':len(footer)+8,'footer_sha256':hashlib.sha256(footer).hexdigest(),
        'ranges':[cr1,cr2],'total_rows_metadata':md.num_rows,'global_date_bounds':[min(date_min),max(date_max)],
        'signals':signal,'reason_for_incremental_read':'Previous schema check did not preserve null counts or date bounds; this request adds that evidence only.',
        'panel_data_pages_downloaded':False,'factor_values_computed':False}
    output.write_text(json.dumps(d,ensure_ascii=False,indent=2))
    print(json.dumps({'signals':len(signal),'bytes':d['received_bytes'],'global_date_bounds':d['global_date_bounds'],
        'non_null_rows_metadata':{k:v['non_null_rows_metadata']for k,v in signal.items()}},ensure_ascii=False))
