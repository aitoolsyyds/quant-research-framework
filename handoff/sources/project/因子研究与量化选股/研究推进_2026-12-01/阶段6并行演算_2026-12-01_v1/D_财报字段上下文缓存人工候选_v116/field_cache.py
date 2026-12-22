"""Artificial-only same-context field evidence cache candidate."""
from collections import Counter
from copy import deepcopy
from types import SimpleNamespace


def with_field_cache(runtime):
    """Wrap one unmodified fiscal runtime and return counters for comparison."""
    bridge=runtime.stack.bridge
    d92=runtime.provider.d92
    counts=Counter()

    def context_class(native,d51):
        Base=bridge.context_class(native,d51)

        class CachedContext(Base):
            def __init__(self,*args,**kwargs):
                super().__init__(*args,**kwargs)
                self._field_evidence_cache={}

            def cells(self,row,dimension,report,fields,*,anchor=None,policy='MONTH_START'):
                # A Context already owns one native, cutoff, origin, notice view
                # and unit registry. Require precisely its own selected field.
                fs=tuple(fields)
                selected=row['field_cells']
                if any(self._cell_memo.get((dimension,report,f)) is not selected[f] for f in fs):
                    return super().cells(row,dimension,report,fs,anchor=anchor,policy=policy)
                cache=self._field_evidence_cache
                keys={f:(dimension,report,f,anchor,policy) for f in fs}
                missing=[f for f,k in keys.items() if k not in cache]
                if missing:
                    rows=super().cells(row,dimension,report,missing,anchor=anchor,policy=policy)
                    for f in missing:
                        cache[keys[f]]=deepcopy(rows[f])
                counts.update(lookups=len(fs),misses=len(missing),hits=len(fs)-len(missing))
                counts['largest_live_context']=max(counts['largest_live_context'],len(cache))
                return {f:deepcopy(cache[keys[f]]) for f in fs}

        return CachedContext

    b=SimpleNamespace(**(vars(bridge)|dict(context_class=context_class,
                      calculate=d92.clone(bridge.calculate,context_class=context_class))))
    stack=SimpleNamespace(**(vars(runtime.stack)|{'bridge':b}))
    return SimpleNamespace(**(vars(runtime)|{'stack':stack})),counts
