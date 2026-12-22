"""Execute the frozen B72 audit against only the adopted A83/B71 inventories."""
from collections import Counter
from hashlib import sha256
from pathlib import Path
from types import ModuleType, SimpleNamespace
import json
import os
import sys
import time
import traceback

import pyarrow as pa

H=Path(__file__).resolve().parent
N=H.parent
A83=N/'A_MONTH61跨期真实重启_v83'
B72=N/'B_A80公开轴独验与跨期比较准备_v72'
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
B72_SHA='4f4c7d5f4f7d35cda46a01cce04503b1d88383ec95d85e1f684f4e8bc7b69196'
A83_SHA='318522c587c82d5f06b58177188237534a1a577f415fd00d0e8b2c99b70d705f'
PRODUCT_SHA='34f598cee71cbe9e16370a0da54032be0f4aeb2a1d1b79be2085ae799b6c3ad3'
MIB=1<<20
CAPS=dict(encoded=32*MIB,arrow=256*MIB,control=64*MIB,rss=1024*MIB,out=64*MIB)
DOSSIERS={2015:dict(pid=23442,parts=20,pins=258,encoded=6669249,phases={'H1':16897,'H2':17446},
                   run_id='9475c9f033a5338b9eacd173f045cb132f4de244aa99ad34b275b30f636a60fe'),
          2025:dict(pid=23452,parts=18,pins=236,encoded=6868630,phases={'H1':15982,'H2':15189},
                   run_id='f7e16a50ebb9f83bd1035c6c94dcf5c10ef901bf4b57e87d6ec96624628a06a7')}
RELEASE={2015:'a21e2d5ca1d1eec983abcc724ff8f0046be020960b8b3bf5b07abe05944fc5b5',
         2025:'a4a0b907360241864aa1beaaf15a6eb9005e9c06cc76f696c5e343add7a3bb4f'}
INITIAL_CONTROL_NOTE='Named same-buffer contract reads; two initial exact A83 inventories inspected before this wrapper.'


def require(ok,reason):
    if not ok:raise ValueError(reason)


def pin_body(path,n,sha):
    raw=path.read_bytes()
    require(len(raw)==n and sha256(raw).hexdigest()==sha,'BOOTSTRAP_PIN:'+str(path))
    return raw


def bootstrap_b72():
    m=json.loads(pin_body(B72/'delivery_manifest.json',1890,B72_SHA))
    rows={r['relative_path']:r for r in m['files']}
    require(m['members']==11 and m['status']=='B72_CONTROL_QA_AND_COMPARATOR_FROZEN_AWAIT_ACTUAL_OUTPUTS','B72_FROZEN_DELIVERY')
    total=1890
    for name in ('audit_axis','compare_crossyear'):
        file=name+'.py';p=B72/file;ref=rows[file]
        raw=pin_body(p,ref['bytes'],ref['sha256']);total+=len(raw)
        mod=ModuleType(name);mod.__file__=str(p);sys.modules[name]=mod
        exec(compile(raw,str(p),'exec'),vars(mod))
    return mod,sys.modules['audit_axis'],total


def exact_control_ref(path,binding):
    require(binding['path']==str(path),'EXACT_CONTROL_PATH:'+str(path))
    return binding


def control_plan(c,x,ax,profiles):
    m=c.json(A83/'delivery_manifest.json',dict(bytes=2872,sha256=A83_SHA))
    require(m['linked_parts']==38 and m['raw_data_copies']==0 and len(m['files'])==10,'A83_FROZEN_OUTPUT_MANIFEST')
    refs={Path(r['path']).name:r for r in m['files']}
    product=c.json(A83/'production_result.json',dict(path=str(A83/'production_result.json'),bytes=185050,sha256=PRODUCT_SHA))
    require(refs['production_result.json']==dict(path=str(A83/'production_result.json'),bytes=185050,sha256=PRODUCT_SHA) and
         product['sample_sha256']==ax.READY and product['independent_samples']==2928 and
         product['total_expected_keys']==product['total_committed_keys']==65514 and product['labels_ic_or_effect_tests_started'] is False and
         product['raw_market_bodies_opened_by_finalizer']==0,'A83_EXACT_PINNED_RESULT_CONTRACT')
    need_by_year={b['year']:b for b in product['batches']}
    require(len(need_by_year)==len(product['batches'])==2 and set(need_by_year)==set(DOSSIERS),'EXACT_B73_TWO_YEARS')
    a82=x.files(c,x.A82)
    predecessor=ax.manifest(c,ax.A80)
    for code in ('thinrunner.py','commit_guard.py','runtime_config.json','batch_axis.py'):
        c.get(x.A82/code,a82[code])
    builds=dict(commit_schema_version='A80_BUCKET_YEAR_MICROBATCH_CHECKPOINT_V1',
       commit_verifier_sha256=a82['commit_guard.py']['sha256'],checkpoint_launcher_sha256=a82['thinrunner.py']['sha256'],
       checkpoint_runtime_config_sha256=a82['runtime_config.json']['sha256'])
    handoff={}
    for year,b in sorted(need_by_year.items()):
        p=profiles[year];known=DOSSIERS[year];root=x.A82/f'run_bucket08_{year}_a82'
        require(b['run_path']==str(root) and b['bucket']==8 and b['native_exit']==0 and (b['identity'],b['pid'])==(known['run_id'],known['pid']) and
                b['actual_keys']==b['expected_keys']==len(p['full']) and b['key_sha256']==p['full_sha'] and b['exact_planned_keys'] is True and
                not b['part_failures'] and not b['uncommitted_attempts'] and b['phase_keys']==known['phases'],f'A83_PINNED_YEAR_IDENTITY:{year}')
        out_exit=A83/f'exit_{year}.json';doc=c.json(out_exit,exact_control_ref(out_exit,refs[out_exit.name]))
        require(doc['production_pid']==known['pid'] and doc['native_exit']==doc['tool_exit']==0,'ACTUAL_NATIVE_EXIT_PIN')
        relpath=CTL/f'A82桶08_{year}因子值实际重启放行_v1.json'
        require(b['release']['sha256']==RELEASE[year],'EXACT_A82_RELEASE_PIN')
        rel=c.json(relpath,exact_control_ref(relpath,b['release']))
        require(rel['year']==year and rel['bucket']==8 and rel['run_path']==str(root) and rel['batch_key_sha256']==p['full_sha'] and
                rel['real_factor_execution_released'] is True and rel['efficacy_started'] is False and
                rel['independent_expectations_sha256']==ax.READY and rel['prepared_manifest']==b['prepared_input'] and
                rel['prepared_manifest']['sha256']==ax.INPUT and rel['batch_axis_code_sha256']==a82['batch_axis.py']['sha256'] and
                all(rel[k]==v for k,v in [('checkpoint_schema_version',builds['commit_schema_version']),
                 ('verifier_sha256',builds['commit_verifier_sha256']),('launcher_sha256',builds['checkpoint_launcher_sha256']),
                 ('runtime_config_sha256',builds['checkpoint_runtime_config_sha256'])]),'A82_BUILD_SCOPE_AND_APPROVAL')
        nam=f'bucket08_{year}_plan.json';plan_path=ax.A80/nam
        require(b['plan']==rel['batch_plan']=={k:predecessor[nam][k] for k in ('path','bytes','sha256')},'EXACT_A80_PLAN_SOURCE_PIN')
        plan=c.json(plan_path,b['plan'])
        require(plan['exact_scope']['membership']==p['membership'] and plan['exact_scope']['canonical_keys_sha256']==p['full_sha'] and
                plan['exact_scope']['native_ids']==sorted({k[1] for k in p['full']}),'PRECHECK_B71_FULL_A83_PLAN_JOIN')
        commits={t['part']:t for t in b['commits']}
        nodes=[(phase,v) for phase,s in plan['phase_keys'].items() for v in s['microbatches']]
        require(len(nodes)==len(commits)==len(b['commits'])==known['parts'],'EXACT_PHASE_PART_COUNT')
        all_refs={r['path']:r for r in b['output_pins']}
        require(len(all_refs)==len(b['output_pins'])==known['pins'] and sum(r['bytes'] for r in all_refs.values())==known['encoded']==b['output_pinned_bytes'],
                'EXACT_FROZEN_A83_OUT_PIN_COUNTERS')
        commit_refs=[]
        observed=set()
        for phase,node in nodes:
            tag=f'{phase}_{node["sequence"]:02d}';ref=commits[tag];cp=ref['commit']
            sub={k for k in p['full'] if k[0] in plan['phase_keys'][phase]['periods'] and k[1] in node['native_ids']}
            require(ref['phase']==phase and len(sub)==node['keys']==ref['keys'] and not sub&observed and
                    ax.digest(ax.wire(sorted(sub)))==node['expected_canonical_key_sha256']==ref['key_sha256'] and
                    cp['path']==str(root/'baseline'/tag/'commit.json') and all_refs.pop(cp['path'])==cp,
                    f'PRECHECK_A83_MICROBATCH_EXACT_PIN:{year}:{tag}')
            observed.update(sub);commit_refs.append(cp)
        require(observed==p['full'],'A83_EXACT_CROSS_PHASE_UNION')
        for ref in [*all_refs.values(),*commit_refs]:
            path=Path(ref['path']);require(path.resolve()==path and path.stat().st_size==ref['bytes'] and path.is_relative_to(root),
                                          'A83_STAT_BEFORE_ANY_BODY:'+path.name)
        handoff[year]=dict(plan=plan,product=b,root=root,commits=commits,commit_refs=commit_refs,output_refs=list(all_refs.values()))
    return builds,handoff,product


def store(name,obj):
    b=json.dumps(obj,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()+b'\n'
    require(sum(p.stat().st_size for p in H.rglob('*') if p.is_file())+len(b)<CAPS['out'],'B73_OUTPUT_CAP')
    with (H/name).open('xb') as f:f.write(b)
    return sha256(b).hexdigest()


def main():
    print(f'B73 independent comparison PID={os.getpid()}',flush=True)
    start=time.monotonic();pa.set_cpu_count(2);pa.set_io_thread_count(2)
    control=budget=ax=None;result={};setup_bytes=0;confine={}
    preflight='--control-only' in sys.argv
    try:
        x,ax,setup_bytes=bootstrap_b72();control=ax.Control()
        profiles,own,_=x.values(control)
        builds,targets,product=control_plan(control,x,ax,profiles)
        geometry=x.prepared_geometry(control)
        modules=x.bootstrap(control)
        cmp,base,b66,core,codec,public_parser=modules
        if preflight:
            print(json.dumps(dict(status='B73_BOUND_CONTROL_ONLY',outputs_by_year={y:len(t['output_refs'])+len(t['commit_refs'])
               for y,t in targets.items()},control_bytes=control.bytes+setup_bytes,prepared_payload_opens=0,output_opens=0)),flush=True)
            return 0

        budget=cmp.OutputReadBudget(CAPS['encoded'],CAPS['arrow'],CAPS['rss'],ax.rss)
        expect_paths={x.B71/p:own[p] for p in ('verified_input_v1/sample_prefix.parquet','expected_v1/expected_rows.jsonl.gz','expected_v1/dependency_nodes.jsonl.gz')}
        expect_ctrl={x.B71/p:own[p] for p in ('verified_input_v1/input_receipt.json','expected_v1/oracle_receipt.json')}
        def expect_get(path,ref,typ):
            require((expect_ctrl if typ=='own_control' else expect_paths).get(path)==ref,'ONLY_B71_OWN_DECLARED_ORACLE_FILES')
            if typ=='own_control':return control.get(path,ref)
            return budget.get(path,dict(ref,path=str(path)),'current_payload')
        contracts,inp,expected,nodes,index=x.load_b71_oracle(expect_get,budget.arrow,geometry,core,profiles,own)
        own_public={Path(v['path']):v for v in inp['public_reference_checkpoints'].values()}
        require(len(own_public)==3 and all(p.parent==x.B71/'verified_input_v1' for p in own_public),'EXACT_OWNED_PUBLIC_REF_ROOT')
        def get_public(path,pin,role='control'):
            if role=='public':
                require(own_public.get(path)==pin,'EXACT_OWNED_PUBLIC_REF_PIN')
                return budget.get(path,pin,'current_payload')
            return control.get(path,pin)
        models=public_parser(SimpleNamespace(get=get_public),inp)
        require(all(models[0][a['observation_endpoint']].isoformat()==a['baseline_B53_at']
            for p in profiles.values() for a in p['axes'].values()),'B71_PUBLIC_NATIVE_MONTH_SCORE_BOUNDARIES')
        require(control.bytes+setup_bytes+sum(v['bytes'] for t in targets.values() for v in t['commit_refs'])<CAPS['control'],
                'GLOBAL_B73_CONTROL_CAP_PRECHECK')
        print('B73 fixed 65,514 full keys and 2,928 frozen numerical expectations bound',flush=True)
        years={}
        for y,t in sorted(targets.items()):
            output=x.ScopedBranch(t['root'],t['product']['identity'],t['output_refs'],t['commit_refs'],budget,len(t['commits']))
            actual_get=output.get
            def checked_get(path,role):
                raw=actual_get(path,role)
                if role=='control':
                    tag=Path(path).parent.name;doc=json.loads(raw);record=t['commits'][tag]
                    require(all(doc[k]==record[k] for k in ('part','phase','plain_sha256','keys','key_sha256','states')),
                            'EXACT_A83_COMMIT_METADATA:'+tag)
                    print(f'B73 {y} {tag} pinned, checking {doc["keys"]} rows',flush=True)
                return raw
            output.get=checked_get
            q=x.audit_batch(y,t['plan'],output,models,geometry,contracts,expected,nodes,index,modules,builds,profiles[y])
            require(q['all_states']==t['product']['states'] and q['full_keys']==t['product']['actual_keys'],'A83_COMMIT_AND_FULL_DECODE_STATE_COUNTS')
            q['year_result_identity']=t['product']['identity'];q['producer_pid']=t['product']['pid']
            q['accepted_pins']=len(output.read)
            q['difference_counts']={'structure_or_clock':len(q['structural_differences']),'independent_samples':len(q['independent_sample_differences'])}
            ref=store(f'comparison_{y}.json',q)
            years[y]=dict(path=f'comparison_{y}.json',sha256=ref,full_keys=q['full_keys'],numerical_keys=q['numerical_keys'],
                         differences=q['difference_counts'],states=q['all_states'],sample_states=q['actual_sample_states'],
                         expected_sample_states=q['expected_sample_states'],max_abs_error=q['maximum_sample_abs_error'],
                         accepted_pins=q['accepted_pins'])
            result['years']=years
            print(json.dumps(dict(year=y,**years[y]),ensure_ascii=False),flush=True)
        require(sum(y['full_keys'] for y in years.values())==65514 and sum(y['numerical_keys'] for y in years.values())==2928,
                'EXACT_B73_CROSSYEAR_COMPLETENESS')
        result.update(status=('B73_COMPARISON_DIFFERENCES' if any(any(a['differences'].values()) for a in years.values()) else
              'PASS_A83_65514_KEYS_2928_INDEPENDENT_EXPECTATIONS'),formula_pass_scope=2928,structure_keys=65514)
    except Exception:
        result.update(status='FAILED_B73_VALIDATION_PROCESS',error=traceback.format_exc())
        print(result['error'],flush=True)
    finally:
        if not preflight:
            result.update(pid=os.getpid(),elapsed_seconds=time.monotonic()-start,peak_rss_bytes=ax.rss() if ax else None,
                exact_A83_manifest_sha256=A83_SHA,exact_A83_product_sha256=PRODUCT_SHA,exact_B72_manifest_sha256=B72_SHA,
                B71_prespecified_scope_unchanged=True,output_oracle_and_reference_read_bytes=dict(budget.counts) if budget else {},
                output_oracle_and_reference_read_events=budget.events if budget else [],control_read_events=control.events if control else [],
                scripted_control_bytes=(control.bytes if control else 0)+setup_bytes+(budget.counts['control'] if budget else 0),
                earlier_control_reads=INITIAL_CONTROL_NOTE,raw_market_body_opens=0,A73_quote_cache_opens=0,other_result_body_opens=0,
                labels_or_efficacy_runs=0,threads=2)
            store('result.json',result)
            print(json.dumps({k:result[k] for k in ('status','pid','structure_keys','formula_pass_scope','output_oracle_and_reference_read_bytes','peak_rss_bytes') if k in result}),flush=True)
    return 0 if result.get('status')=='PASS_A83_65514_KEYS_2928_INDEPENDENT_EXPECTATIONS' else 1


if __name__=='__main__':raise SystemExit(main())
