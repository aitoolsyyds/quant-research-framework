"""Optional next firstblock glue, not used in conversion and never auto-executed."""
from types import SimpleNamespace,FunctionType
from adapter import bind as daily_bind
from assembly import CompactDays
from bounded_reader import Reader

def bind_with_monitor(original_run,monitor):
    run=daily_bind(original_run)
    import compact
    reader=Reader(compact);run.__globals__['read_committed']=reader
    class ObservedDays(CompactDays):
        def add(self,rows):
            monitor.event('daily_before_encode',dict(rows=rows,book=self.book))
            result=super().add(rows)
            monitor.event('daily_after_pack',dict(rows=rows,book=self.book))
            return result
        def finish(self):
            monitor.event('daily_before_merge',dict(book=self.book))
            result=super().finish()
            monitor.event('daily_after_merge',dict(book=self.book))
            return result
    producer=run.__globals__['PRODUCER'];original_base=producer.frozen_base
    def frozen_base():
        base=original_base();original_runtime=base.runtime
        def runtime(req):
            batch,codec,rt,frame=original_runtime(req)
            monitor.api(rt[2]);monitor.event('api_bound')
            return batch,codec,rt,frame
        return SimpleNamespace(**(vars(base)|dict(runtime=runtime)))
    run.__globals__.update(CompactDays=ObservedDays,PRODUCER=SimpleNamespace(**(vars(producer)|dict(frozen_base=frozen_base))))
    run._bounded_compact_reader=reader
    return run

def firstblock_callable(observe,adapter,new_owner,monitor):
    # Reuse exact frozen firstblock driver; replace only its annual binder privately.
    original=observe.firstblock_compute
    private=FunctionType(original.__code__,dict(original.__globals__,bind=lambda run,mon:(bind_with_monitor(run,mon),None)),original.__name__,original.__defaults__,original.__closure__)
    private.__kwdefaults__=original.__kwdefaults__
    return private(adapter,new_owner,monitor)


def check_entry_facade(entry,reader):
    """Independent sample checker compiles vars(entry); bind this same reader there."""
    from bounded_reader import private_function
    return SimpleNamespace(**(vars(entry)|dict(read_committed=reader,check_product=private_function(entry.check_product,reader))))


def bind_all_entrypoints(annual,entry,wire_book,monitor):
    """One private Reader for publication, original resume and independent checker."""
    run=bind_with_monitor(annual.run,monitor);run.__globals__['Book']=wire_book
    reader=run._bounded_compact_reader
    producer=SimpleNamespace(**(vars(annual)|dict(run=run,read_committed=reader,Book=wire_book)))
    checker=check_entry_facade(entry,reader)
    if producer.run.__globals__['read_committed'] is not reader or checker.read_committed is not reader or checker.check_product.__globals__['read_committed'] is not reader:raise ValueError('ALL_ENTRY_READER_BINDINGS_MUST_MATCH')
    return producer,checker,reader
