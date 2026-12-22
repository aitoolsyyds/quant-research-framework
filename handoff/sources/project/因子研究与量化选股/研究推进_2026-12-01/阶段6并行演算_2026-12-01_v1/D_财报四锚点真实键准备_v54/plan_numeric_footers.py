"""Determine fact/quality page budgets from committed ordinals and Parquet footers only."""
from collections import defaultdict
import hashlib
import json
import os
from pathlib import Path
import resource
import struct

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
D52 = HERE.parent/'D_财报四锚点供给读集_v52'
OLD_META = HERE.parent/'A_REAL财报162共享输入_v45/exact_fact_quality_plan.json'
OLD_SHA = '87b8442dd459a01f99fc6aa433e7f5badcf0702a0db4f439fea804119dcfe10e'
CAP = 4<<20
ORD = 'parquet_physical_ordinal'

def checked(condition,message):
    if not condition:
        raise ValueError(message)

def stat_pin(path,pin):
    st=path.stat()
    checked((st.st_size,st.st_mtime_ns)==(pin['bytes'],pin['mtime_ns']),f'committed file drift {path}')

class FooterReads:
    def __init__(self):
        self.log=[]
        self.bytes=0

    def read(self,path,at,n):
        checked(self.bytes+n<=CAP,'footer metadata cap before read')
        with path.open('rb',buffering=0) as f:
            f.seek(at)
            data=f.read(n)
        self.log.append(dict(path=str(path),offset=at,bytes=len(data)))
        self.bytes+=len(data)
        checked(len(data)==n,f'truncated footer range {path}')
        return data

    def tail(self,path,pin):
        stat_pin(path,pin)
        tail=self.read(path,pin['bytes']-8,8)
        n,magic=struct.unpack('<I4s',tail)
        checked(magic==b'PAR1' and 0<n<=pin['bytes']-12,f'bad footer trailer {path}')
        return tail,n

    def metadata(self,path,pin,tail,size):
        stat_pin(path,pin)
        at=pin['bytes']-8-size
        body=self.read(path,at,size)
        stat_pin(path,pin)
        return pq.ParquetFile(pa.BufferReader(b'PAR1'+body+tail)).metadata,at

def physical_groups(metadata,ordinals,columns,footer_offset):
    mapping={metadata.schema.column(i).name:i for i in range(metadata.num_columns)}
    wanted=[mapping[c] for c in columns]
    groups=[]
    covered=set()
    for i in range(metadata.num_row_groups):
        group=metadata.row_group(i)
        stat=group.column(mapping[ORD]).statistics
        checked(stat and stat.has_min_max and stat.null_count==0 and stat.max-stat.min+1==group.num_rows,
                'independent ordinal row group bounds unavailable')
        selected=sorted(q for q in ordinals if stat.min<=q<=stat.max)
        if not selected:
            continue
        checked(not covered.intersection(selected),'duplicate ordinal group coverage')
        covered.update(selected)
        spans=[]
        for col in wanted:
            c=group.column(col)
            offset=min(x for x in (c.data_page_offset,c.dictionary_page_offset) if x is not None and x>0)
            size=c.total_compressed_size
            checked(4<=offset<offset+size<=footer_offset,'invalid physical page range')
            spans.append([offset,size,c.total_uncompressed_size])
        groups.append(dict(row_group=i,rows=group.num_rows,ordinal_min=stat.min,ordinal_max=stat.max,
            selected_ordinals=selected,spans_by_column=spans,compressed_bytes=sum(x[1] for x in spans),
            uncompressed_bytes=sum(x[2] for x in spans)))
    checked(covered==ordinals,'unmapped locator ordinal')
    return groups

def use_old_exact(row,pin,columns,ordinals):
    if not row or row['committed_reference']!=pin or row['columns']!=columns:
        return None
    oldmap={int(rg):ordinals for rg,ordinals in row['selected_ordinals_by_RG'].items()}
    mapped={rg:sorted(ordinals.intersection(v)) for rg,v in oldmap.items() if ordinals.intersection(v)}
    if {x for v in mapped.values() for x in v}!=ordinals:
        return None
    return [dict(g,selected_ordinals=mapped[g['row_group']]) for g in row['row_group_plan'] if g['row_group'] in mapped]

def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    run=HERE/'run_v2'
    receipt=json.loads((run/'execution.json').read_bytes())
    checked(receipt['status']=='COMPLETE_KEY_AND_REFERENCE_CANDIDATES_ONLY','await real key terminal')
    checked(not (run/'numeric_footer_readset.json').exists(),'retain prior footer attempt')
    plan=json.loads((D52/'key_plan.json').read_bytes())
    fields=json.loads((D52/'field_map.json').read_bytes())
    old=OLD_META.read_bytes()
    checked(hashlib.sha256(old).hexdigest()==OLD_SHA,'old plan metadata hash drift')
    oldmap={(q['part_id'],q['kind']):q for q in json.loads(old)['readset']}
    raw_targets=defaultdict(set)
    seen=set()
    with (run/'candidate_locators.ndjson').open() as file:
        for line in file:
            r=json.loads(line)
            loc=r[ORD]
            checked(loc not in seen,'duplicate candidate ordinal')
            seen.add(loc)
            raw_targets[r['part_id']].add(loc)
    checked(len(seen)==receipt['keys']['selected'],'candidate count changed')
    g5=Path(plan['g5_root'])
    partmap={r['part_id']:r for r in plan['parts']}
    inputs=[]
    unresolved=[]
    ledger=FooterReads()
    todo=[]
    for part,ordinals in sorted(raw_targets.items()):
        for kind in ('facts','quality'):
            pin=partmap[part]['fact_quality_candidates'][kind]
            path=g5/pin['path']
            stat_pin(path,pin)
            columns=fields['fact_columns' if kind=='facts' else 'quality_columns']
            binding=dict(part_id=part,kind=kind,source_pin=pin,columns=columns,
                         required_ordinal_count=len(ordinals))
            reused=use_old_exact(oldmap.get((part,kind)),pin,columns,ordinals)
            if reused is not None:
                inputs.append(dict(binding,group_proof='ACCEPTED_A45_ORDINAL_AND_COLUMN_METADATA_BINDING',
                                   groups=reused))
            else:
                tail,size=ledger.tail(path,pin)
                todo.append((binding,path,ordinals,tail,size))
    required=ledger.bytes+sum(q[-1] for q in todo)
    for binding,path,ordinals,tail,size in todo:
        if ledger.bytes+size>CAP:
            unresolved.append(dict(binding,footer_metadata_bytes_remaining=size,
                                   pending_ordinals=sorted(ordinals)))
            continue
        meta,at=ledger.metadata(path,binding['source_pin'],tail,size)
        groups=physical_groups(meta,ordinals,binding['columns'],at)
        inputs.append(dict(binding,group_proof='DIRECT_ROLE_FOOTER_ORDINAL_STATISTICS',
                           groups=groups))
    side={}
    for kind in ('facts','quality'):
        k=[x for x in inputs if x['kind']==kind]
        groups=[g for x in k for g in x['groups']]
        side[kind]=dict(resolved_files=len(k),pending_files=sum(x['kind']==kind for x in unresolved),
            exact_projected_rows=sum(g['rows'] for g in groups),exact_compressed_bytes=sum(g['compressed_bytes'] for g in groups),
            exact_uncompressed_bytes=sum(g['uncompressed_bytes'] for g in groups))
    result=dict(status='COMPLETE_EXACT_FOOTER_BUDGET_NO_VALUE_PAGES' if not unresolved else 'PARTIAL_EXACT_FOOTER_BUDGET_CAP',
        pid=os.getpid(),source_numeric_quality_pages_bytes=0,footer_cap=CAP,footer_actual_read_bytes=ledger.bytes,
        footer_required_bytes_for_all_untested_candidates=required,
        footer_remaining_bytes=sum(r['footer_metadata_bytes_remaining'] for r in unresolved),
        footer_read_ranges=ledger.log,summary=side,files=inputs,pending_files=unresolved,
        peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    checked(result['peak_rss_bytes']<=1<<30,'analysis RSS limit')
    (run/'numeric_footer_readset.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({k:v for k,v in result.items() if k not in ('files','pending_files','footer_read_ranges')}),flush=True)

if __name__=='__main__':
    main()
