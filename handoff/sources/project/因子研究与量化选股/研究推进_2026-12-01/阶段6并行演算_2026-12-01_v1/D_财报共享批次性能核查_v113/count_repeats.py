"""Count repeated selected report-field evidence requests within artificial contexts."""
from collections import Counter
import json
import os
import sys
from types import SimpleNamespace

import pyarrow as pa

from profile_artificial import H, fixture, run


def main():
    old,rt,_,_=run.setup()
    paths={p['path'] for p in rt.pins}
    opened=[]
    def audit(event,args):
        if event=='open' and isinstance(args[0],(str,bytes)) and os.fsdecode(args[0]) in paths:
            opened.append(os.fsdecode(args[0]))
            raise ValueError('D113_REAL_BODY_FORBIDDEN')
    sys.addaudithook(audit)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    plans,pins,_=fixture(rt)
    d92=rt.provider.d92
    original=rt.stack.bridge
    counts={}
    anchors={}
    calls=Counter()

    def context_class(native,d51):
        Base=original.context_class(native,d51)
        class ObservedContext(Base):
            def cells(self,row,dim,rp,fields,*,anchor=None,policy='MONTH_START'):
                slots=counts.setdefault(self,Counter())
                by_anchor=anchors.setdefault(self,Counter())
                fields=tuple(fields)
                slots.update((dim,rp,field) for field in fields)
                by_anchor.update((dim,rp,field,anchor,policy) for field in fields)
                calls.update(cells_calls=1)
                return super().cells(row,dim,rp,fields,anchor=anchor,policy=policy)
        return ObservedContext

    bridge=SimpleNamespace(**(vars(original)|dict(context_class=context_class,
                           calculate=d92.clone(original.calculate,context_class=context_class))))
    stack=SimpleNamespace(**(vars(rt.stack)|{'bridge':bridge}))
    instrumented=SimpleNamespace(**(vars(rt)|{'stack':stack}))
    reader=d92.PreparedReader(pins,lambda e:None,sum(p['bytes'] for p in pins))
    data=run.prepare(old,rt,plans,reader,'ARTIFICIAL')
    n=0
    for p in plans.values():
        for target in p['targets']:
            view=run.month_view(old,p,data,target)
            original_rows=old.calculate_native(rt,p,view,'ARTIFICIAL',target)
            instrumented_rows=old.calculate_native(instrumented,p,view,'ARTIFICIAL',target)
            assert [d92.jsonline(r) for r in original_rows]==[d92.jsonline(r) for r in instrumented_rows]
            n+=len(original_rows)
    requests=sum(c.total() for c in counts.values())
    distinct=sum(len(c) for c in counts.values())
    distinct_with_anchor=sum(len(c) for c in anchors.values())
    assert n==486 and len(reader.seen)==5 and not opened and requests>distinct_with_anchor>distinct
    result=dict(status='D113_ARTIFICIAL_EXACT_ROW_CACHING_OPPORTUNITY',native_pid=os.getpid(),scopes_with_cells=len(counts),
        cell_calls=calls['cells_calls'],requested_report_fields=requests,distinct_context_report_fields=distinct,
        requests_after_first_context_report_field=requests-distinct,distinct_with_anchor=distinct_with_anchor,
        largest_context_report_field_count=max(map(len,counts.values())),
        output_rows_compared_exact=n,real_prepared_open_attempts=opened,effects=0)
    run.save(H/'repeat_counts.json',result)
    print(json.dumps(result,sort_keys=True))


if __name__=='__main__':
    main()
