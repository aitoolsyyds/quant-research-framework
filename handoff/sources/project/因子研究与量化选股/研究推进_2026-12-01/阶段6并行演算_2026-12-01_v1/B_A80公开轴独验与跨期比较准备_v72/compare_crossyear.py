"""B71-bound comparison primitives; no presumptive A81/new-result release."""
from bisect import bisect_right
from collections import Counter
from copy import deepcopy
from pathlib import Path
import ast
import json
import os

import pyarrow as pa
import pyarrow.parquet as pq

from audit_axis import (H,N,Control,A73,A80,B71,READY,INPUT,manifest,listing,need,wire,digest,rss,loaded_module,key_array,MIB)

A71=N/'A_月度61无损存储校准_v71'
A82=N/'A_MONTH61原档行组边界修复_v82'
B69=N/'B_A76上半年真实结果独立验收_v69'
B70=N/'B_A78全年结果比较准备_v70'
B66=N/'B_A73薄运行器独立验收_v66'
C78=N/'C_A70月度61真实结果独验_v78'
PINS={A71:'1067f5c992ab73e9ada96838f188d56bae3d88b4bfe391d17c213183d9ee672a',
      A82:'b0af25503a37b0f194ca89b141f1d7149d105412950069675ac2dfa927c90763',
      B69:'3e4901ed7eaa78a88c02ad9a6f299635809dfa564f926c7cdc9c41b6a46a6040',
      B70:'ff079f4154a1103bc007fd60327bb108c5df417b207c7f497a738f344666fae4',
      B66:'5518072c92b2dbad574088a6974ed8391a00430236ef5ae6ab2b3a70ee50dc36',
      C78:'57906567e7b436bce0f02fff96417da91c0fe442475536e6ce1f7ba4f52838d3'}
G2=N.parent/'阶段5顺序数据验收/G2_既有行情注册适配_v1/source_descriptor.json'
G2_PIN='4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674'
SCOPE='MONTH61_C79_FORMAL_BUCKET_YEAR_NEXT_CLOSE_PLUS_ONE_V1'
YEARS=(2015,2025)


def files(c,root):return listing(c.json(root/'delivery_manifest.json',PINS[root]))


def values(c):
    b71=manifest(c,B71)
    ready=c.json(B71/'EXPECTED_READY.json',dict(bytes=2986,sha256=READY))
    refs=listing(ready)
    selected=c.json(B71/'prespecified_scope.json',refs['prespecified_scope.json'])
    profiles={}
    for yr in YEARS:
        y=str(yr);a=ready['years'][y];s=selected['years'][y]
        ks=c.json(B71/f'full_keys_{y}.json',refs[f'full_keys_{y}.json'])
        need(ks==[list(k) for k in key_array(s['membership'],selected['sources'])] and
             digest(wire(ks))==a['full_key_sha256'] and len(ks)==a['full_keys'],'EXACT_B71_FROZEN_ALL_KEYS')
        sampled=set(map(tuple,s['sample']))
        need(len(sampled)==1464 and digest(wire(sorted(sampled)))==a['sample_key_sha256'],'EXACT_INDEPENDENT_1464')
        full={tuple(k) for k in ks};need(sampled<=full,'SAMPLE_IN_ALL_YEAR_KEYS')
        profiles[yr]=dict(full=full,sample=sampled,axes=s['monthly_axis'],membership=s['membership'],
                          sample_states=a['state_counts'],full_sha=a['full_key_sha256'])
    need(not(profiles[2015]['sample']&profiles[2025]['sample']),'CROSSYEAR_SAMPLE_DISJOINT')
    return profiles,refs,b71


def canonical_geometry(c):
    codec_refs=files(c,A71)
    path=A71/'pilot_v1/format_contract.json'; g=c.json(path,codec_refs['pilot_v1/format_contract.json'])
    d=c.json(G2,G2_PIN)
    need(type(g['original_limit']) is int and g['original_limit']==d['source']['source_rows'] and
         g['source_snapshot']==d['source'] and d['source_row_group_prefix']==g['original_prefix']+[g['original_limit']] and
         len(g['original_prefix'])==d['source']['source_row_groups']==372 and
         g['original_prefix'][0]==0 and all(a<b for a,b in zip(d['source_row_group_prefix'],d['source_row_group_prefix'][1:])),
         'INDEPENDENT_CANONICAL_G2_CODEC_PHYSICAL_GEOMETRY')
    return g,d


def prepared_geometry(c):
    g,d=canonical_geometry(c)
    m=listing(c.json(A73/'INPUT_DATA_MANIFEST.json',dict(bytes=21764,sha256=INPUT)))
    p='bucket08_input_v1/native_index.json';idx=c.json(A73/p,m[p]);groups=idx['source_carriers']
    ns1=[groups[f'1:{i}'] for i in range(len(groups))]
    ranges=[[r['start'],r['rows']] for r in ns1]
    need(len(ns1)==13 and ranges[0][0]==0 and all(n>0 for a,n in ranges) and
         all(a+n==b for (a,n),(b,_) in zip(ranges,ranges[1:])),'B71_BUCKET08_CARRIER_GEOMETRY')
    # A80 creates the second schema slot but bucket 08 has no overlay inputs.
    g['carrier_ranges']={'1':ranges,'2':[[0,1]]}
    return g


def check_geometry_patch(c):
    g,d=canonical_geometry(c)
    ar=files(c,A82);ao=manifest(c,A80)
    old=c.get(A80/'thinrunner.py',ao['thinrunner.py']);new=c.get(A82/'thinrunner.py',ar['thinrunner.py'])
    funcs=lambda raw:{x.name:x for x in ast.parse(raw).body if isinstance(x,(ast.FunctionDef,ast.ClassDef))}
    x,y=map(funcs,(old,new))
    need(set(y)-set(x)=={'require_same_original_archive'} and {k for k in x if ast.dump(x[k])!=ast.dump(y[k])}=={'real_packet'},
         'A82_ONLY_ARCHIVE_BOUNDARY_FUNCTIONAL_DIFF')
    for name in ('batch_axis.py','runtime_config.json','commit_guard.py','frozen_a73.py','artificial_fixture.py'):
        need(ar[name]['sha256']==ao[name]['sha256'] and c.get(A82/name,ar[name])==c.get(A80/name,ao[name]),
             'A82_RETAINS_OTHER_IMPLEMENTATION:'+name)
    env=dict(need=need);fn=y['require_same_original_archive']
    exec(compile(ast.Module([fn],type_ignores=[]),'<A82 exact geometry function>','exec'),env)
    compare=env[fn.name]
    need(g['original_prefix']!=d['source_row_group_prefix'],'OLD_A80_FALSE_MISMATCH_REPRODUCED')
    compare(g,d)
    starts=g['original_prefix'];limit=g['original_limit']
    # Use the old and new lookup representations at every boundary and last row.
    coords=sorted({k for s in d['source_row_group_prefix'] for k in (s-1,s) if 0<=k<limit})
    require_eq=lambda item,prefix:(bisect_right(prefix,item)-1,item-prefix[bisect_right(prefix,item)-1])
    need(all(require_eq(n,starts)==require_eq(n,d['source_row_group_prefix']) for n in coords),'SEMANTIC_PHYSICAL_COORDINATE_EQUIVALENCE')
    wrong=[]
    for condition in ('middle_start','wrong_terminal','wrong_limit','wrong_source_rows','wrong_source_snapshot','extra_terminal','missing_terminal'):
        q=deepcopy(g);r=deepcopy(d)
        if condition=='middle_start':r['source_row_group_prefix'][len(starts)//2]+=1
        if condition=='wrong_terminal':r['source_row_group_prefix'][-1]-=1
        if condition=='wrong_limit':q['original_limit']+=1
        if condition=='wrong_source_rows':r['source']['source_rows']-=1
        if condition=='wrong_source_snapshot':q['source_snapshot']['sha256']='a'*64
        if condition=='extra_terminal':r['source_row_group_prefix'].append(limit)
        if condition=='missing_terminal':r['source_row_group_prefix'].pop()
        try:compare(q,r)
        except ValueError as exc:need(str(exc)=='SAME_ORIGINAL_PHYSICAL_ARCHIVE','WRONG_GEOMETRY_FAILURE_REASON')
        else:raise AssertionError('A82 accepted '+condition)
        wrong.append(condition)
    return dict(old_false_rejection=True,new_real_metadata_accepted=True,starts=len(starts),terminal=limit,
        equivalent_original_coordinates=len(coords),rejected_mutations=wrong,manifest=PINS[A82],
        launcher=ar['thinrunner.py']['sha256'],source_reads=0,other_code_pins_equal=5)


def bootstrap(c):
    def load(r,name):
        members=files(c,r);b=c.get(r/name,members[name])
        return loaded_module(f'_b72_{r.name[-3:]}_{name[:-3]}',r/name,b),b
    cmp,_=load(B70,'compare_year.py'); base,source=load(B69,'compare_h1.py')
    b66,_=load(B66,'result_compare.py'); core,_=load(C78,'compare.py'); codec,_=load(A71,'codec.py')
    # C78 validates the same generic YYYYMM/native shape. The old B66 key was 2010-only.
    b66.key=core.key
    core.SCOPE=SCOPE
    node=next(x for x in ast.parse(source).body if isinstance(x,ast.FunctionDef) and x.name=='reference_models')
    cap=[x for x in ast.walk(node) if isinstance(x,ast.Constant) and x.value=='2010-06']
    need(len(cap)==1,'ONE_PUBLIC_REFERENCE_RANGE_EXTENSION')
    cap[0].value='2025-12'
    env=vars(base).copy()
    exec(compile(ast.Module([node],type_ignores=[]),'<B69 preserved public clock model through Dec2025>','exec'),env)
    return cmp,base,b66,core,codec,env['reference_models']


def load_b71_oracle(get, get_arrow, geometry, core, profiles, refs):
    """Caller supplies separately released B71 reads, all expected payload single-buffer."""
    inp=json.loads(get(B71/'verified_input_v1/input_receipt.json',refs['verified_input_v1/input_receipt.json'],'own_control'))
    signed=json.loads(get(B71/'expected_v1/oracle_receipt.json',refs['expected_v1/oracle_receipt.json'],'own_control'))
    need(inp['status']=='PASS_INPUT_ONLY' and inp['prepared_sample_rows']==16302 and signed['keys']==2928 and
         signed['fixed_tolerance']=={'abs':1e-12,'rel':1e-10},'EXACT_B71_INDEPENDENT_ORACLE_SCOPE')
    sam=refs['verified_input_v1/sample_prefix.parquet'];want=set.union(*(q['sample'] for q in profiles.values()))
    columns=('native_security_id','date','source_namespace_id','carrier_row_group','carrier_row_offset','carrier_physical_ordinal',
             'original_row_group','original_row_offset','source_row_id','assumed_available_at')
    table=pq.ParquetFile(pa.BufferReader(get(B71/sam['relative_path'],sam,'own_payload'))).read(columns=list(columns),use_threads=False)
    get_arrow(table.nbytes)
    locations={}
    for r in table.to_pylist():
        k=(r['source_namespace_id'],r['carrier_physical_ordinal']);need(k not in locations,'UNIQUE_B71_SAMPLE_LOCATORS')
        locations[k]=core.Coordinates(r['carrier_row_group'],r['carrier_row_offset'],r['original_row_group'],r['original_row_offset'],
             r['source_row_id'],r['native_security_id'],r['date'].isoformat(),r['assumed_available_at'].isoformat())
    index=core.Index(locations)
    rows={}
    for name in ('expected_rows.jsonl.gz','dependency_nodes.jsonl.gz'):
        leaf=name.startswith('dependency_');p=f'expected_v1/{name}'
        iterator=core.lines(get(B71/p,refs[p],'own_payload'))
        if not leaf:
            for row,_ in iterator:
                k=tuple(row['key']);need(k in want and k not in rows,'EXACT_FROZEN_B71_ROW_KEYS')
                core.check_expected(row);rows[k]=row
            need(set(rows)==want,'ALL_2928_INDEPENDENT_ROWS')
        else:
            nodes={};needed={v['sha256'] for s in rows.values() for v in [s['direct_node'],*s['month_nodes'].values()]}
            for raw,_ in iterator:
                key,node=core.Node.parse(raw,index);need(key in needed and key not in nodes,'EXACT_B71_EXPECTED_GRAPH');nodes[key]=node
            need(set(nodes)==needed,'ALL_B71_EXPECTED_GRAPH_NODES')
    return signed['source_contracts'],inp,rows,nodes,index


class ScopedBranch:
    """A generalized B70 branch with an explicit phase count and no current-run discovery."""
    def __init__(self,root,identity,members,commits,budget,expected_parts):
        self.root=Path(root);self.layout='baseline';self.identity=identity;self.budget=budget
        self.approved={Path(x['path']):x for x in members};self.commits={Path(x['path']):x for x in commits};self.read=set()
        need(len(members)==len(self.approved) and len(commits)==len(self.commits)==expected_parts and
             not self.approved.keys()&self.commits.keys(),'EXACT_B72_FROZEN_READSET')
        for p in self.approved:
            need(p.parent==self.root/'native_coordinates' and p.suffix in {'.json','.parquet'} or
                 p.parent.parent==self.root/self.layout and p.suffix=='.parquet','OUTSIDE_B72_RESULT_BRANCH')
        for p in self.commits:
            need(p.parent.parent==self.root/self.layout and p.name=='commit.json','OUTSIDE_B72_COMMIT_BRANCH')

    def get(self,p,role):
        p=Path(p);need(p not in self.read,'B72_PER_MEMBER_ONE_READ')
        record=(self.commits if role=='control' else self.approved)[p]
        self.read.add(p);return self.budget.get(p,record,role)

    def arrow(self,n):self.budget.arrow(n)

    def check_all_used(self):need(self.read==self.approved.keys()|self.commits.keys(),'B72_ALL_AND_ONLY_ADOPTED_ARTIFACTS')


def audit_batch(year,plan,output,clock_models,geo,contracts,expected,nodes,index,modules,verified_commit_pins,profile):
    # Only the future launcher may supply output or verifier pins, after an
    # exact frozen A81/A82 result release. Layout and expected keys are B71.
    cmp,base,b66,core,codec,_=modules
    need(year in YEARS and plan['exact_scope']['bucket']==8 and plan['exact_scope']['year']==year and
         plan['exact_scope']['canonical_keys_sha256']==profile['full_sha'] and
         plan['exact_scope']['membership']==profile['membership'],'EXACT_YEAR_PLAN_ORACLE_JOIN')
    need(set(verified_commit_pins)=={'commit_schema_version','commit_verifier_sha256','checkpoint_launcher_sha256',
         'checkpoint_runtime_config_sha256'},'NEED_EXACT_ADOPTED_BUILD_PINS')
    cmp.PROFILES['_CROSSYEAR']=verified_commit_pins.copy()
    wc=Counter();independent=base.independent_codec(codec,wc);independent.VERSION=codec.VERSION
    clock=base.LeafClock(geo,clock_models,b66)
    check=b66.ResultComparison(profile['full'],profile['axes'],contracts,origin='REAL',run_identity=output.identity)
    caps={n:max(profile['axes'][p]['observation_endpoint'] for p,ns in profile['membership'].items() if n in ns)
          for n in plan['exact_scope']['native_ids']}
    seen=set();tested=set();new_sidecars={};coord=set();status=Counter();sample_status=Counter()
    diffs=[];samples=[];receipts=[];max_abs=0.;exact_bits=0
    for phase,w in plan['phase_keys'].items():
        for nd in w['microbatches']:
            subset={k for k in profile['full'] if k[0] in w['periods'] and k[1] in nd['native_ids']}
            c,rows=cmp.decode_bound(output,'_CROSSYEAR',phase,nd,subset,b66,independent,geo,new_sidecars)
            for record in c['coordinate_pins']:
                pp=Path(record['path']);n=int(pp.stem)
                if pp not in coord:
                    clock.add(new_sidecars[pp][2],n,caps[n]);coord.add(pp)
            for r in rows:
                k=b66.key(r);need(k not in seen,'NO_REPEATED_CROSSYEAR_KEY');seen.add(k);status[r['state']]+=1
                try:
                    check.add(r)
                    need(r['scope_profile']==SCOPE and r['kernel_scope_profile']=='A69_MONTH61_DENSE08_AND_B5_OVERLAY_CALIBRATION_CLOSE_PLUS_ONE_V1' and
                         r['source_file_id']==base.RTC['source_file_id'] and r['source_snapshot_id']==base.RTC['source_snapshot_id'] and
                         r['physical_locator_convention']==core.SUFFIX and r['assumed_model_id']==core.MODE and r['qualification_model_id']==core.QUAL and
                         r['commit_schema_version']==verified_commit_pins['commit_schema_version'] and all(r.get(f) is None for f in
                         ('actual_qualification_published_at','actual_published_available_at','actual_historical_publication_at','actual_historical_available_at')),
                         'CROSS_YEAR_ARCHIVE_ROLES_VERSION_AND_ACTUAL_NULL')
                    if k[2] in core.RF_NAMES:
                        need(r.get('FF3_is_boolean_only') is True and r.get('RF_role')=='JKP_FF_MONTHLY_DIV21_FALLBACK_VINTAGE_202609','REFERENCE_ROLE')
                    else:need(r.get('input_role_units')==contracts[k[2]]['input_fields'],'FROZEN_FIELD_ROLE_UNITS')
                    need(clock.audit(r)==b66.clock(r['latest_input_available_at']),'EXACT_LAST_MODELED_LEAF_CLOCK')
                except (ValueError,TypeError,KeyError) as exc:diffs.append(dict(key=k,problem=str(exc)))
                if k in profile['sample']:
                    e=expected[k];tested.add(k);sample_status[r['state']]+=1
                    try:bad,detail=core.compare_row(r,e,index,nodes,base.RTC,output.identity)
                    except (ValueError,TypeError,KeyError) as exc:bad=['INDEPENDENT_SAMPLE_COMPARE_ERROR'];detail={'error':str(exc)}
                    if r['state']==e['state']=='FINITE':
                        max_abs=max(max_abs,abs(r['raw_value']-e['raw_value']))
                        exact_bits+=b66.bits(r['raw_value'])==e['raw_float64_bits']
                    if bad:samples.append(dict(key=k,fields=bad,details=detail,current=r['raw_value'],expected=e['raw_value']))
            del rows
            receipts.append(dict(part=c['part'],keys=c['keys'],states=c['states'],plain_sha256=c['plain_sha256']))
    need(seen==profile['full'] and tested==profile['sample'] and wc['typed_rows']==len(seen),'EXACT_COMPLETE_CROSSYEAR_COMPARISON')
    output.check_all_used()
    return dict(year=year,full_keys=len(seen),numerical_keys=len(tested),all_states=dict(status),expected_sample_states=profile['sample_states'],
                actual_sample_states=dict(sample_status),structural_differences=diffs,independent_sample_differences=samples,
                maximum_sample_abs_error=max_abs,exact_sample_finite_bits=exact_bits,typed_order_wire=dict(wc),
                modeled_clock_and_locator_counts=dict(clock.counts),part_receipts=receipts)


def main():
    c=Control();pa.set_cpu_count(2);pa.set_io_thread_count(2)
    profiles,_,_=values(c);geometry=prepared_geometry(c);fix=check_geometry_patch(c)
    cmp,base,b66,core,codec,_=bootstrap(c)
    for y in YEARS:
        ky=next(iter(profiles[y]['sample']))
        p,n,s,k=ky
        need(b66.key(dict(period_id=p,native_security_id=n,source_id=s,component_id=k,security_id=f'SHARADAR:{n}'))==ky,
             'ACTIVE_B66_YEAR_ADAPTER')
    bad=dict(period_id='202513',native_security_id=8,source_id='synthetic',component_id='raw',security_id='SHARADAR:8')
    try:b66.key(bad)
    except ValueError:pass
    else:raise AssertionError('negative key test')
    r=dict(status='PASS_PUBLIC_COMPARATOR_AND_GEOMETRY_READY',pid=os.getpid(),geometry=fix,
           source_carriers=len(geometry['carrier_ranges']['1']),year_keys={y:len(p['full']) for y,p in profiles.items()},
           years_independent={y:len(p['sample']) for y,p in profiles.items()},cap_of_reference_controls='2025-12',
           control_bytes=c.bytes,read_events=c.events,peak_rss_bytes=rss(),real_result_opens=0,quote_opens=0,expectation_body_opens=0)
    (H/'comparison_preflight.json').write_bytes(wire(r)+b'\n')
    print(json.dumps({k:v for k,v in r.items() if k!='read_events'},ensure_ascii=False),flush=True)


if __name__=='__main__':main()
