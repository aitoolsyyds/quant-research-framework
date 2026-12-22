"""Exercise A93 envelopes without opening any output or numeric expectation."""
import json
import os
from pathlib import Path

import compare_bucket00 as b


def envelope(v, record, summary, year):
    plan = record['plan']; root = Path(record['release']['run_path'])
    output = {path: dict(path=path,sha256='a'*64,bytes=1) for path in v.expected_output_paths(root,plan)}
    commits = []
    for phase, scope in plan['phase_keys'].items():
        for node in scope['microbatches']:
            part = f'{phase}_{node["sequence"]:02d}'
            p = str(root/'baseline'/part/'commit.json')
            reference = dict(path=p,sha256='b'*64,bytes=2)
            output[p] = reference
            commits.append(dict(part=part,phase=phase,keys=node['keys'],key_sha256=node['expected_canonical_key_sha256'],
                                commit=reference,states={'SOURCE_NULL':node['keys']}))
    return dict(year=year,bucket=0,run_path=str(root),native_exit=0,pid=30000,identity='c'*64,
                key_sha256=summary['full_sha'],actual_keys=summary['full_keys'],expected_keys=summary['full_keys'],
                exact_planned_keys=True,part_failures=[],uncommitted_attempts=[],plan=record['release']['batch_plan'],
                prepared_input=record['release']['prepared_manifest'],release=record['release_ref'],commits=commits,
                phase_keys={k: q['keys'] for k,q in plan['phase_keys'].items()},states={'SOURCE_NULL':summary['full_keys']},
                output_pins=list(output.values()),output_pinned_bytes=sum(x['bytes'] for x in output.values()))


def main():
    v,m = b.load_annual(); x,ax,n = v.load_b72(); c=ax.Control()
    refs,builds,summaries,records=v.source_controls(c,ax)
    good=[]; negatives=[]
    for year, rec in records.items():
        doc=envelope(v,rec,summaries[year],year)
        root, buf, commits, _=v.check_product(doc,rec,summaries[year],year)
        b.need(len(commits)==summaries[year]['parts'] and len(buf)+len(commits)==len(doc['output_pins']),'ENVELOPE_COUNTS')
        good.append(dict(year=year,commits=len(commits),product_inventory=len(doc['output_pins'])))
        for label, corrupt in (
                ('wrong_bucket',dict(bucket=8)),('wrong_year_full_sha',dict(key_sha256='4'*64)),
                ('real_failure',dict(native_exit=1)),('pins_missing',dict(output_pins=doc['output_pins'][1:],
                    output_pinned_bytes=doc['output_pinned_bytes']-doc['output_pins'][0]['bytes'])),
                ('wrong_D75_manifest',dict(prepared_input=dict(doc['prepared_input'],sha256='d'*64)))):
            try:
                v.check_product(dict(doc,**corrupt),rec,summaries[year],year)
            except ValueError:
                negatives.append([year,label])
            else:
                raise AssertionError((year,label))
    out=dict(status='PASS_SYNTHETIC_A93_ENVELOPE_BINDING',pid=os.getpid(),positive=good,negative=negatives,
             example_shape_is_artificial=True,controls_mapped_bytes=c.bytes+m+n,peak_rss_bytes=v.rss(),
             numeric_oracle_loads=0,real_result_loads=0,data_cache_loads=0,efficacy=0)
    with (b.H/'product_envelope_result.json').open('xb') as f:f.write(b.canonical(out)+b'\n')
    print(json.dumps(out,ensure_ascii=False),flush=True)


if __name__ == '__main__':
    main()
