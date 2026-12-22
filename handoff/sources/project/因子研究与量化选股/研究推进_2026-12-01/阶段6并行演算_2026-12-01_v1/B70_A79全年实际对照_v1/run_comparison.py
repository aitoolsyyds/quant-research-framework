"""Bind the actual A79 and A76 result receipts to the frozen B70 comparator."""
from collections import Counter
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import json
import os
import sys
import time
import traceback
from unittest.mock import patch

import pyarrow as pa

H = Path(__file__).resolve().parent
N = H.parent
CTL = N.parents[1] / '中控/新中控接手_2026-12-01'
FROZEN = N / 'B_A78全年结果比较准备_v70'
A79 = N / 'A_首桶全年真实核算_v79'
AUTH = CTL / 'A79全年真实结果清单核对与B70数值独验放行_v1.json'
IDENTITY = '71108ebf1d58869bed03bdf2757c7a5b9afd9595e56031fed92984c1d3430d4f'
AUTH_SHA = '5d3dccb618c14c1eccb11a8f9f1d5c7b2687916f5cfdcf5d56e841fb9258f505'
MANIFEST_SHA = '46918649575f7d63391a009f937e5a91b71e98d1d47b79fe93da90407ab10899'
PRODUCT_SHA = 'f305db3353b4db5de699e5d768246b9155658972d3216a53d1558d40a5240cc5'
FROZEN_SHA = 'ff079f4154a1103bc007fd60327bb108c5df417b207c7f497a738f344666fae4'
MIB = 2**20
CAPS = dict(encoded=32*MIB, arrow=256*MIB, control=64*MIB, output=64*MIB, rss=1024*MIB)
STATES = dict(FINITE=28489, HELD=765, SOURCE_NULL=7590)
PEEK_CONTROL_BYTES = 273552


def need(ok, error):
    if not ok:
        raise ValueError(error)


def read_control(path, sha, n):
    raw = path.read_bytes()
    need(len(raw) == n and sha256(raw).hexdigest() == sha, f'CONTROL_PIN:{path.name}')
    return raw


def frozen_comparator():
    manifest = json.loads(read_control(FROZEN/'delivery_manifest.json', FROZEN_SHA, 1394))
    spec = next(x for x in manifest['files'] if x['relative_path'] == 'compare_year.py')
    path = FROZEN / spec['relative_path']
    raw = read_control(path, spec['sha256'], spec['bytes'])
    loader = spec_from_file_location('_b70_frozen_year_compare', path)
    mod = module_from_spec(loader)
    sys.modules[loader.name] = mod
    exec(compile(raw, str(path), 'exec'), vars(mod))
    return mod


def current_product(base, reader, cmp):
    auth = reader.json(AUTH, dict(bytes=889, sha256=AUTH_SHA))
    need(auth['status'] == 'A79_FULL36844_PRODUCED_INVENTORY_ACCEPTED_B70_REAL_COMPARISON_RELEASED' and
         (auth['identity'],auth['native_pid'],auth['native_exit']) == (IDENTITY,18121,0) and
         (auth['parts'],auth['keys'],auth['linked_output_count'],auth['linked_encoded_bytes']) == (21,36844,276,6319528) and
         auth['states'] == STATES and auth['threads'] == 2 and auth['efficacy_started'] is False and
         all(auth[f'{name}_cap']==CAPS[name] for name in ('encoded','control','output','rss')) and
         auth['decoded_arrow_cap']==CAPS['arrow'], 'CURRENT_COMPARISON_RELEASE')
    manifest = reader.json(A79/'delivery_manifest.json',dict(bytes=1807,sha256=MANIFEST_SHA))
    pins = {Path(x['path']).name:x for x in manifest['files']}
    need(len(pins)==6 and pins['production_result.json']==dict(path=str(A79/'production_result.json'),
         bytes=101530,sha256=PRODUCT_SHA), 'EXACT_PRODUCT_REPORT')
    p = reader.json(A79/'production_result.json',pins['production_result.json'])
    ext = reader.json(A79/'exit_receipt.json',pins['exit_receipt.json'])
    need((ext['production_pid'],ext['native_exit'],ext['tool_exit'])==(18121,0,0) and
         (p['identity'],p['pid'],p['native_exit'])==(IDENTITY,18121,0) and
         (p['committed_keys'],p['h1_recomputed_for_new_identity'],p['h2_first_production'])==(36844,18666,18178) and
         p['h1_h2_no_overlap'] is True and p['effects_started'] is False and
         p['actual_key_sha256']==cmp.YEAR_SHA and p['actual_states']==STATES and
         len(p['linked_pins'])==manifest['linked_outputs']==276 and
         sum(x['bytes'] for x in p['linked_pins'])==p['linked_bytes']==6319528 and
         len(p['parts'])==manifest['linked_parts']==21 and
         p['tool_time_maximum_resident_set_size']==auth['peak_rss_bytes'], 'ACTUAL_A79_OUTPUT_LINEAGE')
    need(Path(p['run_path'])==cmp.A78/'run_bucket08_2010_a78' and p['release']['sha256']==cmp.RELEASE,
         'ACTUAL_A78_RUN_AND_RELEASE')
    return p


def plan_parts(product, scope, old):
    parts=product['committed_parts' if old else 'parts']
    phases=('H1',) if old else ('H1','H2')
    wanted=[(phase,f'{phase}_{node["sequence"]:02d}',node['keys'],node['expected_canonical_key_sha256'])
        for phase in phases for node in scope['phase_keys'][phase]['microbatches']]
    need([(p['part'].split('_')[0] if old else p['phase'],p['part'],p['keys'],p['key_sha256']) for p in parts]
         ==wanted,'EXACT_PLAN_PART_BINDINGS')
    return [p['commit'] for p in parts]


def interpret(cmp, result, new):
    need(result['state_counts']==new['actual_states'] and
         result['sample_expected_states']==dict(FINITE=970,SOURCE_NULL=460,HELD=34), 'STATES_CROSS_CHECK')
    need(result['part_receipts']==[dict(part=p['part'],keys=p['keys'],states=p['states'],
         plain_wire_sha=p['plain_sha256']) for p in new['parts']], 'DECODED_RECEIPTS_MATCH_A79')
    return 'COMPARISON_DIFFERENCES' if any(result[k] for k in ('structural','sample','A76_H1_differences')) else 'PASS_B70_LIMITED_A79_FULL_YEAR_COMPUTATION'


def run(preflight=False):
    print(f'B70 independent QA PID {os.getpid()}',flush=True)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    trusted_payload = set()
    physical_reads = Counter(control=PEEK_CONTROL_BYTES)
    physical_path = Path.read_bytes
    budget = reader = None
    result = {}
    start = time.monotonic()

    def counted_path_read(path):
        lane = 'encoded' if path in trusted_payload else 'control'
        count = path.stat().st_size
        need(physical_reads[lane]+count<=CAPS[lane], f'PHYSICAL_{lane.upper()}_CAP')
        raw = physical_path(path)
        physical_reads[lane] += len(raw)
        return raw

    try:
        with patch.object(Path,'read_bytes',counted_path_read):
            cmp = frozen_comparator()
            base, public_model, _ = cmp.setup_control()
            reader = base.Reader()
            current = current_product(base,reader,cmp)
            old,scope,old_root,_ = base.preflight(reader)
            need(current['plan']==old['plan'],'SAME_FROZEN_AXIS_PLAN')
            new_commits=plan_parts(current,scope,False)
            old_commits=plan_parts(old,scope,True)
            _,b66,_,core,codec,geometry = base.bootstrap(reader)
            axes = cmp.year_axes()
            wrap_independent = base.independent_codec

            def versioned_independent_codec(native, counts):
                wrapped = wrap_independent(native,counts)
                wrapped.VERSION = native.VERSION
                return wrapped

            base.independent_codec = versioned_independent_codec
            assert base.independent_codec(codec,Counter()).VERSION==codec.VERSION

            def actual_rss():
                return base.rss()

            budget=cmp.OutputReadBudget(CAPS['encoded'],CAPS['arrow'],CAPS['rss'],actual_rss)
            # A79 includes commit references among the 276 linked pins; B70's
            # branch API accepts control and payload sets separately.
            linked={x['path']:x for x in current['linked_pins']}
            need(len(linked)==276 and all(linked.pop(x['path'])==x for x in new_commits) and len(linked)==255,
                 'EXACT_EMBEDDED_A79_COMMIT_PINS')
            new_result=cmp.Branch(current['run_path'],'baseline',current['identity'],list(linked.values()),new_commits,budget)
            old_result=cmp.Branch(old_root,'committed',old['identity'],old['output_pins'],old_commits,budget)
            trusted_payload.update(new_result.approved)
            trusted_payload.update(old_result.approved)
            for ref in [*new_result.approved.values(),*old_result.approved.values(),*new_commits,*old_commits]:
                path = Path(ref['path'])
                need(path.resolve()==path and path.stat().st_size==ref['bytes'],'DECLARED_ARTIFACT_SIZE_OR_PATH')
            if preflight:
                print(json.dumps(dict(status='PUBLIC_METADATA_PREFLIGHT_PASS',pid=os.getpid(),
                    actual_result_opens=len(budget.opened),encoded_expected=sum(r['bytes'] for r in [
                    *new_result.approved.values(),*old_result.approved.values()]),controls=physical_reads['control'])))
                return 0

            get_base = reader.get

            def get_expected(path, ref, role='control'):
                if role in {'expected','public'}:
                    need(Path(path).is_relative_to(cmp.B65),'ONLY_B65_OWNED_EXPECTATIONS_AND_REFERENCES')
                    trusted_payload.add(Path(path))
                return get_base(path,ref,role)

            reader.get=get_expected
            contracts, input_receipt, expected, nodes, index=base.load_expectations(reader,axes,core)
            public=public_model(reader,input_receipt)
            budget.arrow(reader.bytes['decoded_arrow'])
            print('B70 full-year oracle and public clock models bound; starting 21 part comparison',flush=True)
            result=cmp.audit_bound_year(base,b66,core,codec,geometry,scope,axes,new_result,old_result,
                                       contracts,public,expected,nodes,index)
            result['status']=interpret(cmp,result,current)
    except Exception:
        result.update(status='FAILED_VALIDATION_PROCESS',error=traceback.format_exc())
        print(result['error'],flush=True)
    finally:
        if not preflight:
            elapsed=time.monotonic()-start
            result.update(pid=os.getpid(),elapsed_seconds=elapsed,peak_rss_bytes=__import__('resource').getrusage(0).ru_maxrss,
                exact_pins=dict(A79_manifest=MANIFEST_SHA,A79_result=PRODUCT_SHA,A79_identity=IDENTITY,
                    authority=AUTH_SHA,B70_preparation_manifest=FROZEN_SHA),physical_read_bytes=dict(physical_reads),
                earlier_metadata_peeks_bytes=PEEK_CONTROL_BYTES,decode_arrow_bytes=budget.counts['arrow'] if budget else 0,
                product_read_events=budget.events if budget else [],expectation_and_public_reader_events=reader.ledger if reader else [],
                original_quotes_opened=0,A73_source_cache_opened=0,A70_old_answers_opened=0,efficacy_started=False)
            out=json.dumps(result,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()+b'\n'
            need(sum(f.stat().st_size for f in H.iterdir() if f.is_file())+len(out)<CAPS['output'],'B70_OUTPUT_ROOT_CAP')
            with (H/'result.json').open('xb') as f:
                f.write(out)
    if preflight:
        return 1
    print(json.dumps({k:result[k] for k in ['status','pid','keys','numerical_keys','A76_H1_paired_keys',
          'peak_rss_bytes','physical_read_bytes','decode_arrow_bytes','maximum_sample_absolute_error'] if k in result},
          ensure_ascii=False),flush=True)
    return 0 if result['status']=='PASS_B70_LIMITED_A79_FULL_YEAR_COMPUTATION' else 1


if __name__ == '__main__':
    raise SystemExit(run(preflight='--metadata-preflight' in sys.argv))
