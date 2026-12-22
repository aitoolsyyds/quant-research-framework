"""Join one or more explicitly released annual outputs to immutable B75 expectations."""
from collections import Counter
from hashlib import sha256
from pathlib import Path
from types import ModuleType, SimpleNamespace
import json
import os
import resource
import sys
import time
import traceback

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=H.parent
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
A84=N/'A_MONTH61预检与全价量缓存接入_v84'
A85=N/'A_MONTH61桶08余13年生产计划_v85'
A87=N/'A_MONTH61桶08余13年真实核算_v87'
B72=N/'B_A80公开轴独验与跨期比较准备_v72'
B75=N/'B_桶08余13年独立预期_v75'
B72_MANIFEST='4f4c7d5f4f7d35cda46a01cce04503b1d88383ec95d85e1f684f4e8bc7b69196'
B75_MANIFEST='9ad3b8819cb30737973e9e85bf632ce978fd5ddf6453335e8b93b2513e06680e'
B75_READY='8d6aae4c046bfa161748cc2a3bee89df5414070f1169daa6759430a4daaf177b'
A84_MANIFEST='a7ee917008d22f2509d9ac533e1f88618d291b67423cd79950b2875f48fde625'
A85_MANIFEST='add4845dd82f8f2488aa3bd1828b303f650508a4540878ea46c6b32ffc5acb4b'
A85_PLAN='4926144e98276ff1b0c62e2dbcf9e9d0e53e6bc63fa761615d4e311b183193a8'
RELEASE_INDEX='b69a1fa4ccf5162edaa55e5e64ca744b887bbcf03ab54580de75e5d37e34c7fb'
YEARS=tuple(y for y in range(2010,2026) if y not in (2010,2015,2025))
MIB=1<<20
CAPS=dict(encoded=32*MIB,arrow=256*MIB,control=64*MIB,rss=1024*MIB,output=64*MIB)


def need(ok,reason):
    if not ok:raise ValueError(reason)


def canonical(x):return json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()

def digest(b):return sha256(b).hexdigest()

def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)

def listed(doc,root):
    entries=doc.get('files') or doc['members']
    if isinstance(entries,dict):return entries
    return {e.get('relative_path') or str(Path(e['path']).relative_to(root)):e for e in entries}


def load_b72():
    data=(B72/'delivery_manifest.json').read_bytes();need(digest(data)==B72_MANIFEST,'FROZEN_B72_CODE')
    refs=listed(json.loads(data),B72);used=len(data)
    for name in ('audit_axis','compare_crossyear'):
        m=ModuleType(name);p=B72/(name+'.py');b=p.read_bytes();row=refs[p.name];used+=len(b)
        need(len(b)==row['bytes'] and digest(b)==row['sha256'],'B72_CODE_MEMBER_PIN')
        m.__file__=str(p);sys.modules[name]=m;exec(compile(b,str(p),'exec'),vars(m))
    m.YEARS=YEARS
    return m,sys.modules['audit_axis'],used


def source_controls(c,ax):
    """All public inputs. Build per-year full key hashes without keeping all rows."""
    release_idx=c.json(CTL/'A87余13年正式计算放行索引_v1.json',RELEASE_INDEX)
    need(release_idx['status']=='A87_THIRTEEN_YEAR_FORMAL_VALUES_RELEASED' and release_idx['stop_before_efficacy'] is True and
         release_idx['expected_ready']['sha256']==B75_READY and release_idx['source_cache']['sha256']==ax.INPUT,
         'EXACT_A87_SOURCE_RELEASE')
    rels={x['year']:x for x in release_idx['years']}
    need(tuple(sorted(rels))==YEARS and len(rels)==len(release_idx['years']),'PINNED_13_DISTINCT_RELEASES')
    b75=listed(c.json(B75/'delivery_manifest.json',B75_MANIFEST),B75)
    ready=c.json(B75/'EXPECTED_READY.json',release_idx['expected_ready']); refs=listed(ready,B75)
    for name,ref in refs.items():need(b75[name]==ref,'B75_READY_FILE_IN_DELIVERY:'+name)
    sel=c.json(B75/'prespecified_scope.json',refs['prespecified_scope.json'])
    need(ready['status']=='B75_EXPECTED_READY_BEFORE_PRODUCTION' and ready['full_structure_keys']==455182 and
         ready['independent_samples']==sel['coverage']['sample_keys']==20008 and sel['new_result_opens']==0,'PREFROZEN_SCOPE')
    a85=listed(c.json(A85/'delivery_manifest.json',A85_MANIFEST),A85)
    plan_ref=a85['remaining_13_bucket08.json'];need(plan_ref['sha256']==A85_PLAN,'A85_PLAN_PIN')
    plans=c.json(A85/'remaining_13_bucket08.json',plan_ref)
    by={i['year']:i for i in plans['serialized_year_plans']}
    a84=listed(c.json(A84/'delivery_manifest.json',A84_MANIFEST),A84)
    builds=dict(commit_schema_version='A80_BUCKET_YEAR_MICROBATCH_CHECKPOINT_V1',
        commit_verifier_sha256=a84['commit_guard.py']['sha256'],checkpoint_launcher_sha256=a84['thinrunner.py']['sha256'],
        checkpoint_runtime_config_sha256=a84['runtime_config.json']['sha256'])
    for name in ('batch_axis.py','commit_guard.py','runtime_config.json','thinrunner.py'):
        c.get(A84/name,a84[name])
    summaries={};records={}
    for y in YEARS:
        rr=rels[y];release_path=CTL/f'A87桶08_{y}正式因子值计算放行_v1.json'
        r=c.json(release_path,rr);s=sel['years'][str(y)];b=ready['years'][str(y)];d=by[y]
        p=A85/f'bucket08_{y}_plan.json'; pp=r['batch_plan']
        need({k:pp[k] for k in ('path','bytes','sha256')}=={k:a85[p.name][k] for k in ('path','bytes','sha256')},'A85_ORIGINAL_BATCH_PLAN_PIN')
        plan=c.json(p,pp);scope=plan['exact_scope']
        full=ax.key_array(scope['membership'],sel['sources'])
        sample={tuple(k) for k in s['sample']}
        need(r['year']==scope['year']==y and scope['bucket']==r['bucket']==8 and r['run_path']==str(A84/f'run_bucket08_{y}_a87') and
             r['real_factor_execution_released'] is True and r['efficacy_started'] is False and
             r['independent_expectations_sha256']==B75_READY and r['prepared_manifest']==release_idx['source_cache'] and
             r['batch_axis_code_sha256']==a84['batch_axis.py']['sha256'] and r['launcher_sha256']==builds['checkpoint_launcher_sha256'] and
             r['checkpoint_schema_version']==builds['commit_schema_version'] and r['verifier_sha256']==builds['commit_verifier_sha256'] and
             r['runtime_config_sha256']==builds['checkpoint_runtime_config_sha256'],'A87_EXACT_ANNUAL_RELEASE_LINK')
        need(len(set(full))==len(full)==r['expected_keys']==d['keys']==b['full_keys'] and
             digest(canonical(full))==r['batch_key_sha256']==scope['canonical_keys_sha256']==b['full_key_sha256'] and
             len(sample)==len(s['sample'])==b['sample_keys'] and digest(canonical(sorted(sample)))==b['sample_key_sha256'] and
             sample.issubset(full) and sum(b['states'].values())==len(sample),'EXACT_SCOPE_AND_SAMPLES_'+str(y))
        need(set(s['monthly_axis'])==set(scope['scheduled_clocks']) and all(
              (t['observation_endpoint'],t['signal_available_at'],t['qualification_model_clock'],t['observation_ready_at'])==
              tuple(s['monthly_axis'][k][f] for f in ('observation_endpoint','score_at','qualification_model_at','baseline_B53_at'))
              for k,t in scope['scheduled_clocks'].items()),'UNCHANGED_ANNUAL_SCORE_CLOCKS')
        summaries[y]=dict(full_keys=len(full),sample_keys=len(sample),full_sha=b['full_key_sha256'],sample_sha=b['sample_key_sha256'],
                          plan_sha=pp['sha256'],release_sha=rr['sha256'],parts=sum(len(ph['microbatches']) for ph in plan['phase_keys'].values()))
        records[y]=dict(plan=plan,release=r,release_ref=rr,profile=dict(sample=sample,full_sha=b['full_key_sha256'],
            axes=s['monthly_axis'],membership=scope['membership'],sample_states=b['states']))
    need(sum(v['full_keys'] for v in summaries.values())==455182 and sum(v['sample_keys'] for v in summaries.values())==20008,
         'THE_13_B75_TOTALS')
    return refs,builds,summaries,records


def check_product(b,record,summary,year):
    """Bind a separately released finalizer's year envelope before touching parts."""
    p=record['plan'];r=record['release'];root=Path(r['run_path'])
    need(b['year']==year and b['bucket']==8 and b['run_path']==str(root) and b['native_exit']==0 and type(b['pid']) is int and b['pid']>0 and
         isinstance(b['identity'],str) and len(b['identity'])==64 and all(ch in '0123456789abcdef' for ch in b['identity']) and
         b['key_sha256']==summary['full_sha'] and b['actual_keys']==b['expected_keys']==summary['full_keys'] and b['exact_planned_keys'] is True and
         not b.get('part_failures') and not b.get('uncommitted_attempts') and b['plan']==r['batch_plan'] and
         b['prepared_input']==r['prepared_manifest'] and all(b['release'][k]==record['release_ref'][k] for k in ('path','bytes','sha256')),
         'PINNED_YEAR_PRODUCT_PROFILE')
    refs={x['path']:x for x in b['output_pins']}
    need(len(refs)==len(b['output_pins']) and sum(x['bytes'] for x in refs.values())==b['output_pinned_bytes'],
         'NO_DUPLICATE_PRODUCT_PINS_AND_EXACT_BYTES')
    commits={u['part']:u for u in b['commits']};c=[];t=Counter()
    need(len(commits)==len(b['commits'])==summary['parts'],'EXACT_ANNUAL_COMMIT_INVENTORY')
    for phase,pd in p['phase_keys'].items():
        need(pd['keys']==b['phase_keys'][phase],'PINNED_PHASE_CARDINALITY')
        for n in pd['microbatches']:
            tag=f'{phase}_{n["sequence"]:02d}';cp=commits[tag];ref=cp['commit']
            need(cp['phase']==phase and cp['keys']==n['keys'] and cp['key_sha256']==n['expected_canonical_key_sha256'] and
                 ref['path']==str(root/'baseline'/tag/'commit.json') and refs.pop(ref['path'])==ref,'EXACT_COMMIT_KEY_AND_HASH_PIN')
            c.append(ref);t.update(cp['states'])
    need(t==b['states'] and sum(t.values())==summary['full_keys'],'COMMIT_AND_YEAR_STATE_TOTALS')
    need(set(refs)==expected_output_paths(root,p),'COMPLETE_EXPECTED_PARQUET_AND_COORDINATE_INVENTORY')
    return root,list(refs.values()),c,commits


def expected_output_paths(root,plan):
    kinds=('facts','dictionaries','atoms','paths','derived','graphs','states')
    bypart={str(root/'baseline'/f'{phase}_{node["sequence"]:02d}'/(kind+'.parquet'))
            for phase,p in plan['phase_keys'].items() for node in p['microbatches'] for kind in kinds}
    coordinates={str(root/'native_coordinates'/f'{n}.{kind}')
                 for n in plan['exact_scope']['native_ids'] for kind in ('parquet','json')}
    return bypart|coordinates


def approved_product(c,item,record,summary,year):
    mf_ref=item['manifest'];pr_ref=item['production_result'];p=Path(mf_ref['path']);r=Path(pr_ref['path'])
    need(p.name=='delivery_manifest.json' and p.is_relative_to(N) and r.parent==p.parent,'ONLY_ADOPTED_A87_FROZEN_PRODUCT')
    manifest=c.json(p,mf_ref);refs=listed(manifest,p.parent)
    need(all(refs[r.name][k]==pr_ref[k] for k in ('bytes','sha256')) and
         refs[r.name].get('path',str(r))==str(r),'YEAR_PRODUCT_PIN_IN_DELIVERY')
    doc=c.json(r,pr_ref)
    need(not doc.get('effects_started',False) and not doc.get('labels_ic_or_effect_tests_started',False),'NUMERICAL_ONLY')
    if 'batches' in doc:
        rows=[b for b in doc['batches'] if b['year']==year];need(len(rows)==1,'ONE_EXACT_YEAR_RECORD');b=rows[0]
    else:b=doc['batch'] if 'batch' in doc else doc
    bound=check_product(b,record,summary,year)
    for ref in (*bound[1],*bound[2]):
        p=Path(ref['path']);need(p.resolve()==p and p.stat().st_size==ref['bytes'],'PRODUCT_FILE_PREFLIGHT:'+p.name)
    return b,bound


def choose_expected_rows(core,raw,requested):
    """Stream frozen B75 bytes with an immutable requested-year keyset."""
    want=set.union(*(p['sample'] for p in requested.values()));owned={}
    for row,_ in core.lines(raw):
        k=tuple(row['key'])
        if k[0][:4] in requested:
            need(k in want and k not in owned,'EXACT_RELEASED_YEAR_ORACLE_KEY');core.check_expected(row);owned[k]=row
    need(owned.keys()==want,'NO_DROPPED_OR_EXTRA_SELECTED_B75_KEYS')
    return owned


def load_expectations(c,budget,refs,requested,core):
    def b(n):
        p=B75/n;return budget.get(p,dict(refs[n],path=str(p)),'current_payload')
    inp=c.json(B75/'verified_input_v1/input_receipt.json',refs['verified_input_v1/input_receipt.json'])
    receipt=c.json(B75/'expected_v1/oracle_receipt.json',refs['expected_v1/oracle_receipt.json'])
    need(inp['status']=='PASS_INPUT_ONLY' and inp['prepared_sample_rows']==45450 and receipt['keys']==20008 and
         receipt['fixed_tolerance']=={'abs':1e-12,'rel':1e-10},'SAME_B75_INPUT_AND_ORACLE_RECEIPTS')
    columns=('native_security_id','date','source_namespace_id','carrier_row_group','carrier_row_offset',
             'carrier_physical_ordinal','original_row_group','original_row_offset','source_row_id','assumed_available_at')
    table=pq.ParquetFile(pa.BufferReader(b('verified_input_v1/sample_prefix.parquet'))).read(columns=list(columns),use_threads=False)
    budget.arrow(table.nbytes);locations={}
    for r in table.to_pylist():
        k=(r['source_namespace_id'],r['carrier_physical_ordinal']);need(k not in locations,'B75_UNIQUE_COORDS')
        locations[k]=core.Coordinates(r['carrier_row_group'],r['carrier_row_offset'],r['original_row_group'],r['original_row_offset'],
            r['source_row_id'],r['native_security_id'],r['date'].isoformat(),r['assumed_available_at'].isoformat())
    index=core.Index(locations);del table
    rows=choose_expected_rows(core,b('expected_v1/expected_rows.jsonl.gz'),requested)
    required={p['sha256'] for r in rows.values() for p in (r['direct_node'],*r['month_nodes'].values())}
    nodes={}
    for row,_ in core.lines(b('expected_v1/dependency_nodes.jsonl.gz')):
        if row[0] in required:
            k,n=core.Node.parse(row,index);need(k not in nodes,'B75_NODE_DUPLICATE');nodes[k]=n
    need(nodes.keys()==required,'B75_SELECTED_NODE_CLOSURE')
    for year,profile in requested.items():
        need(Counter(e['state'] for k,e in rows.items() if k[0][:4]==year)==profile['sample_states'],'B75_YEAR_STATE_BINDING')
    return receipt['source_contracts'],inp,rows,nodes,index


def compare_released(readset,readset_sha,outdir):
    """Call only with the exact result-read pins from the separate controller release."""
    x,ax,bootstrap_bytes=load_b72();c=ax.Control()
    need(outdir.resolve()==outdir and outdir.parent==H.parent and outdir!=H and not outdir.exists(),'NEW_EXCLUSIVE_B76_RESULT_DIRECTORY')
    outdir.mkdir()
    began=time.monotonic();bud=None;result={};pa.set_cpu_count(2);pa.set_io_thread_count(2)
    print(f'Annual B76 comparator PID {os.getpid()}',flush=True)
    def save(name,r):
        b=canonical(r)+b'\n'
        need(sum(p.stat().st_size for p in outdir.iterdir() if p.is_file())+len(b)<=CAPS['output'],'B76_OUTPUT_LIMIT')
        with (outdir/name).open('xb') as f:f.write(b)
        return digest(b)
    try:
        receipt=c.json(readset,readset_sha)
        choices=receipt['years']
        need(receipt['B75_expected_ready_sha256']==B75_READY and receipt['efficacy'] is False and
             isinstance(choices,list) and 0<len(choices)<=2,'EXACT_OUTPUT_READ_SCOPE_MAX_TWO_YEARS_PER_INVOCATION')
        years={r['year']:r for r in choices};need(len(years)==len(choices) and set(years)<=set(YEARS),'ONLY_DISTINCT_RELEASED_A87_YEARS')
        declared,bld,summaries,records=source_controls(c,ax)
        bound={y:approved_product(c,item,records[y],summaries[y],y) for y,item in sorted(years.items())}
        targets={str(y):records[y]['profile'] for y in years}
        for yy,p in targets.items():p['full']=set(ax.key_array(p['membership'],records[int(yy)]['plan']['exact_scope']['source_ids']))
        geo=x.prepared_geometry(c);modules=x.bootstrap(c);cmp,_,_,core,_,parse_public=modules
        bud=cmp.OutputReadBudget(CAPS['encoded'],CAPS['arrow'],CAPS['rss'],rss)
        body_estimate=sum(f['bytes'] for _,(_,rs,_,_) in bound.values() for f in rs)+sum(declared[n]['bytes'] for n in (
                       'verified_input_v1/sample_prefix.parquet','expected_v1/expected_rows.jsonl.gz','expected_v1/dependency_nodes.jsonl.gz'))+301548
        need(body_estimate<=CAPS['encoded'],'EXACT_CUMULATIVE_A87_PLUS_B75_ENCODED_CAP')
        contracts,inp,expect,nodes,index=load_expectations(c,bud,declared,targets,core)
        allowed={Path(v['path']):v for v in inp['public_reference_checkpoints'].values()}
        need(len(allowed)==3 and all(p.parent==B75/'verified_input_v1' for p in allowed) and sum(v['bytes'] for v in allowed.values())==301548,
             'EXACT_B75_REFERENCE_ROOT_AND_BYTES')
        def public(path,pin,role='control'):
            if role=='public':
                need(allowed[path]==pin,'B75_FIXED_PUBLIC_REFERENCE_PIN')
                decl=declared[str(path.relative_to(B75))]
                need(pin['bytes']==decl['bytes'] and pin['sha256']==decl['sha256'],'REFERENCE_IN_FROZEN_B75_MANIFEST')
                return bud.get(path,pin,'current_payload')
            return c.get(path,pin)
        models=parse_public(SimpleNamespace(get=public),inp)
        need(all(models[0][a['observation_endpoint']].isoformat()==a['baseline_B53_at'] for x in targets.values() for a in x['axes'].values()),
             'A87_ACTIVE_ANCHOR_TIMELINE')
        need(c.bytes+bootstrap_bytes+sum(f['bytes'] for _,(_,_,cm,_) in bound.values() for f in cm)<=CAPS['control'],
             'A87_TOTAL_CONTROL_CAP')
        result['years']={}
        for year,(product,(root,parts,commits,bytag)) in bound.items():
            branch=x.ScopedBranch(root,product['identity'],parts,commits,bud,summaries[year]['parts'])
            reader=branch.get
            def get(path,role):
                buf=reader(path,role)
                if role=='control':
                    p=json.loads(buf);v=bytag[Path(path).parent.name]
                    need(all(p[k]==v[k] for k in ('part','phase','keys','key_sha256','plain_sha256','states')),
                         'A87_EXACT_PRODUCT_COMMIT_WIRE')
                    print(f'A87 {year} {p["part"]} bound; {p["keys"]} keys',flush=True)
                return buf
            branch.get=get
            p=x.audit_batch(year,records[year]['plan'],branch,models,geo,contracts,expect,nodes,index,modules,bld,targets[str(year)])
            need(p['all_states']==product['states'],'A87_INDEPENDENT_FULL_STATE_COUNTS')
            count=dict(structure=len(p['structural_differences']),sample=len(p['independent_sample_differences']))
            p.update(difference_counts=count,producer_pid=product['pid'],identity=product['identity'],used_result_files=len(branch.read))
            ref=save(f'comparison_{year}.json',p)
            result['years'][year]=dict(result_sha256=ref,full_keys=p['full_keys'],sample_keys=p['numerical_keys'],differences=count,
                                      max_abs_error=p['maximum_sample_abs_error'],sample_states=p['actual_sample_states'])
            print(json.dumps(dict(year=year,**result['years'][year])),flush=True)
        result['status']='FAIL_DIFFERENCES_RETAINED' if any(any(y['differences'].values()) for y in result['years'].values()) else 'PASS_A87_RELEASED_ANNUAL_RESULTS'
    except Exception:
        result.update(status='FAIL_INDEPENDENT_COMPARISON_PROCESS',exception=traceback.format_exc())
        print(result['exception'],flush=True)
    finally:
        result.update(pid=os.getpid(),wall_seconds=time.monotonic()-began,peak_rss_bytes=rss(),
            metered_control_bytes=c.bytes+bootstrap_bytes+(bud.counts['control'] if bud else 0),
            readset_sha256=readset_sha,real_output_and_oracle_budget=dict(bud.counts) if bud else {},
            real_output_and_oracle_read_events=bud.events if bud else [],control_read_events=c.events,
            raw_market_opens=0,A73_quote_payload_opens=0,not_released_results_opened=0,labels_or_effects=0)
        save('result.json',result)
    return 0 if result['status']=='PASS_A87_RELEASED_ANNUAL_RESULTS' else 1


if __name__=='__main__':
    need(len(sys.argv)==5 and sys.argv[1]=='--compare','EXPLICIT_ADOPTED_RESULT_PINS_REQUIRED_FOR_ACTUAL_LANE')
    raise SystemExit(compare_released(Path(sys.argv[2]),sys.argv[3],Path(sys.argv[4])))
