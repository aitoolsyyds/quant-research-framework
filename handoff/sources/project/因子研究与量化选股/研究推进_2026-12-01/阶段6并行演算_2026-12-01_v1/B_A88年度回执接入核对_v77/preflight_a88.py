"""Contract-only A87/A88-to-B76 preflight. Opens no year receipts or result parts."""
from collections import Counter
from hashlib import sha256
from pathlib import Path
from types import ModuleType
import ast
import json
import os
import sys

H=Path(__file__).resolve().parent
N=H.parent
B76=N/'B_A87逐年独立比较准备_v76'
A87=N/'A_MONTH61桶08余13年真实核算_v87'
B76_PIN='4d09f9ee4b0638c03dd68b281447cba82d11eaf068803cdcdb88f70adc3e9ad4'


def check(ok,why):
    if not ok:raise ValueError(why)


def sha(b):return sha256(b).hexdigest()


def read(p,ref):
    raw=p.read_bytes();check(sha(raw)==(ref if isinstance(ref,str) else ref['sha256']) and
                              (isinstance(ref,str) or len(raw)==ref['bytes']),'PIN:'+p.name)
    return raw


def load_b76():
    refs={x['relative_path']:x for x in json.loads(read(B76/'delivery_manifest.json',B76_PIN))['files']}
    p=B76/'annual_compare.py';raw=read(p,refs[p.name]);m=ModuleType('_b77_b76_frozen');m.__file__=str(p);sys.modules[m.__name__]=m
    exec(compile(raw,str(p),'exec'),vars(m));return m,refs[p.name]


def declared_builder_fields(path):
    raw=path.read_bytes()
    tree=ast.parse(raw)
    fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='collect')
    cache=next(x.value for x in fn.body if isinstance(x,ast.Assign) and any(
        isinstance(n,ast.Name) and n.id=='cache' for n in x.targets))
    check(isinstance(cache,ast.Call) and isinstance(cache.func,ast.Name) and cache.func.id=='dict','A87_PUBLIC_CACHE_DEFINITION')
    return {k.arg for k in cache.keywords},dict(path=str(path),bytes=len(raw),sha256=sha(raw),kind='public-code-snapshot-only')


def raw_fixture(v,year,record,summary):
    p=record['plan'];r=record['release'];root=Path(r['run_path']);parts=[]
    for phase,s in p['phase_keys'].items():
        for n in s['microbatches']:
            tag=f'{phase}_{n["sequence"]:02d}'
            parts.append(dict(part=tag,phase=phase,keys=n['keys'],key_sha256=n['expected_canonical_key_sha256'],
                plain_sha256='b'*64,states={'SOURCE_NULL':n['keys']},commit=dict(path=str(root/'baseline'/tag/'commit.json'),bytes=1,sha256='a'*64)))
    output=[p['commit'] for p in parts]+[dict(path=p,bytes=1,sha256='c'*64) for p in sorted(v.expected_output_paths(root,record['plan']))]
    return dict(year=year,native_exit=0,pid=25,pty=16,scheduler_wall_s=1.,tool_receipt={'artificial':True},release={k:record['release_ref'][k] for k in ('bytes','path','sha256')},
                plan=r['batch_plan'],run_path=str(root),identity='d'*64,expected_keys=summary['full_keys'],committed_keys=summary['full_keys'],
                actual_key_sha256=summary['full_sha'],exact_planned_keys=True,states={'SOURCE_NULL':summary['full_keys']},parts=parts,
                linked_output_bytes=len(output),all_linked_output_pins=output,failure_receipts=[],uncommitted_attempts=[],invocation=None,io_receipt=None,runtime=None)


def map_artificial_for_check(raw,record):
    """Independent control fixture only. Future production adopts A88's frozen mapping bytes."""
    r=record['release'];p=record['plan'];ph=Counter()
    for n in raw['parts']:ph[n['phase']]+=n['keys']
    check(dict(ph)=={k:v['keys'] for k,v in p['phase_keys'].items()},'PHASE_CARDINALITY_FROM_THE_RECEIPT_NOT_DEFAULT')
    check(raw['native_exit']==0 and not raw['failure_receipts'] and not raw['uncommitted_attempts'],'NO_SUCCESS_ENVELOPE_FROM_FAILED_RUN')
    return dict(raw,bucket=r['bucket'],prepared_input=r['prepared_manifest'],
        actual_keys=raw['committed_keys'],key_sha256=raw['actual_key_sha256'],phase_keys=dict(ph),
        commits=raw['parts'],output_pins=raw['all_linked_output_pins'],output_pinned_bytes=raw['linked_output_bytes'],part_failures=raw['failure_receipts'])


def main():
    v,code=load_b76();_,ax,setup=v.load_b72();c=ax.Control();_,builds,summaries,records=v.source_controls(c,ax)
    fields,raw_pin=declared_builder_fields(A87/'collect_a87.py')
    mapping={'actual_keys':'committed_keys','key_sha256':'actual_key_sha256','commits':'parts',
             'output_pins':'all_linked_output_pins','output_pinned_bytes':'linked_output_bytes','part_failures':'failure_receipts',
             'bucket':'pinned annual release.bucket','prepared_input':'pinned annual release.prepared_manifest',
             'phase_keys':'sum part keys by phase; match pinned plan'}
    check(not set(mapping)&fields and set(mapping.values()).intersection(fields)=={'committed_keys','actual_key_sha256','parts',
          'all_linked_output_pins','linked_output_bytes','failure_receipts'},'A87_A83_FIELDS_SEPARATE')
    report={}
    for y in (2011,2012):
        p=records[y];s=summaries[y];raw=raw_fixture(v,y,p,s);check(set(raw)==fields,'A87_FIXTURE_SAME_FIELDS_AS_COLLECTOR')
        try:v.check_product(raw,p,s,y)
        except KeyError as e:check(str(e)=="'bucket'",'A87_RAW_FAILS_EXPLICITLY')
        else:raise AssertionError('Original receipt unexpectedly taken as B76 envelope')
        mapped=map_artificial_for_check(raw,p);_,payloads,commits,_=v.check_product(mapped,p,s,y)
        check(payloads+commits!=[] and len(payloads)+len(commits)==len(raw['all_linked_output_pins']) and
              {z['path']:z for z in payloads+commits}=={z['path']:z for z in raw['all_linked_output_pins']},'ZERO_CHANGED_COMMIT_AND_PAYLOAD_REFERENCES')
        for name,mutate in [('failed_native',dict(raw,native_exit=1)),('part_phase_count',dict(raw,parts=[dict(raw['parts'][0],keys=0),*raw['parts'][1:]])),
                             ('pending_work',dict(raw,uncommitted_attempts=[{'artificial':True}]))]:
            try:map_artificial_for_check(mutate,p)
            except ValueError:pass
            else:raise AssertionError(name)
        report[y]=dict(full_keys=s['full_keys'],independent_samples=s['sample_keys'],microbatches=len(commits),
                  synthetic_linked_objects=len(payloads)+len(commits),preflight_status='ARTIFICIAL_NORMALIZED_ENVELOPE_PASS',
                  plan_sha=s['plan_sha'],full_sha=s['full_sha'],sample_sha=s['sample_sha'],release_sha=s['release_sha'])
    doc=dict(status='B76_CURRENT_A87_RELEASE_ACCEPTED_PUBLIC_SHAPE_PRECHECK_READY',pid=os.getpid(),
        B76_delivery=B76_PIN,B76_comparator=code,A87_release_index=v.RELEASE_INDEX,B75_expected_ready_sha256=v.B75_READY,
        annual_release_count=len(summaries),full_keys=sum(x['full_keys'] for x in summaries.values()),
        independent_samples=sum(x['sample_keys'] for x in summaries.values()),preserved_producer_build=builds,
        producer_shape_fields=sorted(fields),mapping=mapping,collector_source=raw_pin,first_pair=report,
        warning='Before actual QA verify A88 exact frozen receipt has one A83-style normalized envelope per released year. Do not open original or unapproved output pins.',
        required_next='A88 product manifest and exact product pin plus separately communicated read authority; no results are fetched by this script.',
        A87_year_receipt_body_opens=0,A87_output_payload_opens=0,A73_cache_opens=0,B75_numerical_payload_opens=0,
        earlier_2013_failure_scope='NO_OBSERVED_INPUT_HISTORY unit mismatch owned by producer, preserve and keep separate from successful years.',
        metered_control_bytes=c.bytes+setup+raw_pin['bytes'],peak_rss_bytes=ax.rss(),receipt_inputs=c.events)
    with (H/'preflight_result.json').open('xb') as f:f.write(v.canonical(doc)+b'\n')
    print(json.dumps({k:doc[k] for k in ('status','pid','annual_release_count','full_keys','independent_samples','first_pair','metered_control_bytes','peak_rss_bytes')},ensure_ascii=False),flush=True)


if __name__=='__main__':main()
