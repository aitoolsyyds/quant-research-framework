"""Exact C96 read set, C97 metadata-only capacity estimate; no source data reads."""
import collections,json,os,shutil
from hashlib import sha256
from pathlib import Path

H=Path(__file__).resolve().parent; N=H.parent
def raw(p,expected=None):
    b=p.read_bytes()
    if expected: assert sha256(b).hexdigest()==expected,p
    return b
def pin(p,b):return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
def read(p,expected=None):
    b=raw(p,expected)
    return json.loads(b),pin(p,b)
def main():
    c96=N/'C_技术77递归完整池准备_v96'
    c97=N/'C_递归77桶00实际演算_v97'
    s,sp=read(c96/'scope_and_readplan.json','10058b3143c6aebfe36036433c427ede43f0bd5bd19629183890fc8f7c763bf2')
    _,m96=read(c96/'delivery_manifest.json','a945d652eb6a1528e183bbaef207698f16570e2647afb456814bd0a8fa0019a8')
    m,m97=read(c97/'delivery_manifest.json','ff88479a278d13c77c987ee7f7f9800b9a9d74efed3403fc13fd0f7a6deb0608')
    rec,rp=read(c97/'execution_receipt.json',m['members']['execution_receipt.json']['sha256'])
    r,result_pin=read(c97/'run1/result.json',m['members']['run1/result.json']['sha256'])
    assert r['keys']==4280 and r['source_count']==77 and r['components']==107 and r['native_count']==40
    costs=rec['costs']; picked=[]; axis=set(); paths=set(); n_full=0
    t_full=costs['median_native_completion_gap_sec_by_stc_state']['FINITE']
    t_other=costs['median_native_completion_gap_sec_by_stc_state']['SOURCE_NULL']
    for b in s['buckets'][1:]:
        ids=[v['native'] for v in b['targets']]; parts=[x['pin'] for x in b['parts']]
        assert all(n%64==b['bucket'] for n in ids) and not axis.intersection(ids)
        assert not paths.intersection(x['path'] for x in parts)
        axis.update(ids); paths.update(x['path'] for x in parts)
        full=sum(x['fixed_stc_seed_metadata']=='ARCHIVE_FIRST_SESSION_OBSERVED' for x in b['targets'])
        n_full+=full
        picked.append(dict(bucket=b['bucket'],ids=ids,keys=b['expected_keys'],key_sha256=b['key_sha256'],
          authorized_parts_candidate=parts,encoded_bytes=b['encoded_bytes_upper'],frame_count=b['frames'],
          indexed_archive_first_session_count=full,other_first_session_count=len(ids)-full,
          modeled_worker_seconds=full*t_full+(len(ids)-full)*t_other))
    assert len(picked)==63 and len(axis)==2550 and len(paths)==719
    assert sum(x['keys'] for x in picked)==272850 and sum(x['encoded_bytes'] for x in picked)==3344681805
    totals=[0.,0.]; order=[[],[]]
    for b in sorted(picked,key=lambda x:(-x['modeled_worker_seconds'],x['bucket'])):
        w=min(range(2),key=totals.__getitem__)
        b['lane']=w; order[w].append(b['bucket']);totals[w]+=b['modeled_worker_seconds']
    # Count only C97-owned outputs by metadata. No factor JSON or Parquet body.
    size=sum(x['bytes'] for name,x in m['members'].items() if name.startswith('run1/'))
    avail=shutil.disk_usage(H).free; reserve=8<<30
    ratio=len(axis)/40
    parts_cpu=costs['elapsed']*ratio
    proj=dict(pilot_seconds=costs['elapsed'],pilot_natives=40,pilot_rss=costs['peak_rss'],
        pilot_total_owned_run_bytes=size,pilot_gzip_bytes=costs['own_output_gzip_bytes'],
        pilot_checkpoint_bytes=costs['own_window']['bytes'],
        workers=2,linear_worker_hours=parts_cpu/3600,linear_two_worker_hours=parts_cpu/7200,
        mix_weighted_worker_hours=sum(totals)/3600,planned_lane_hours=[x/3600 for x in totals],
        inflated_mix_wall_hours_scenario=max(totals)*1.3/3600,
        indexed_STC_first_session_present=n_full,indexed_STC_first_session_absent=len(axis)-n_full,
        projected_owned_total_bytes=round(size*ratio),projected_gzip_bytes=round(costs['own_output_gzip_bytes']*ratio),
        measured_free_bytes=avail,protected_reserve_bytes=reserve,proposed_global_output_cap=5<<30,
        current_space_for_proposed_cap=avail>=reserve+(5<<30),
        warning='Time and disk are extrapolations from one bucket. Earliest observation does not prove full quality or continuity.')
    a=dict(status='PREPARED_ONLY_NO_ACTUAL_LEVEL_RELEASE',pid=os.getpid(),scope=sp,basis={'C96':m96,'C97':m97,'C97_receipt':rp,'C97_result':result_pin},
      bucket0_frozen_not_repeated=True,profile='C96_RECURSIVE77_REGISTERED_B57_FIXED_SEEDS_V1',
      source_ids=[r['source_id'] for r in s['sources']],sources=77,components=107,
      targets=2550,expected_keys=272850,read_parts=719,cache_encoded_bytes=3344681805,
      lanes=order,buckets=picked,resources=proj,caps=dict(workers=2,rss_each=2<<30,threads_each=2,
         output_each=128<<20,output_total=5<<30,reserve=reserve),
      output_format='C97 canonical per-native gzip with complete ordered dependencies. No span codec used.',
      new_source_or_prepared_bodies_opened=0,real_calculation_calls=0,efficacy_calls=0)
    (H/'batch_plan.json').write_text(json.dumps(a,ensure_ascii=False,separators=(',',':'))+'\n')
    print(json.dumps(dict(targets=len(axis),keys=a['expected_keys'],n_full=n_full,resources=proj),ensure_ascii=False),flush=True)
if __name__=='__main__':main()
