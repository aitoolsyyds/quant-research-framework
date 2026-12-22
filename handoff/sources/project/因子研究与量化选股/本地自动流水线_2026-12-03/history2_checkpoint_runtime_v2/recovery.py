"""Durably resume one frozen source object's interrupted local copy."""
import errno
import hashlib
import os

from runtime import fsync_dir, metadata, pin, require, write

BLOCK=256<<10
TRANSIENT={errno.EAGAIN,errno.EINTR,errno.EIO,errno.ETIMEDOUT,errno.EBUSY}


class Retryable(RuntimeError):
    pass


def failure_is_transient(err):
    return isinstance(err,Retryable) or isinstance(err,OSError) and err.errno in TRANSIENT


def identity(st):
    return [st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns]


def copy_object(original,ref,target,*,inject=None):
    """Copy normally, or once recover a verified prefix using a narrow suffix.

    Preserve first-attempt bytes. Every physical read is bracketed by durable
    intent and returned-byte records. An unobserved return is a bounded range.
    """
    expected={k:ref[k] for k in ('bytes','sha256')}
    done=target.with_suffix('.completed.json')
    if done.exists():
        receipt=metadata(done)
        require(receipt['original']==ref and pin(target)==expected,'COMPLETED_INPUT_DRIFT')
        return receipt
    record_dir=target.with_suffix('.attempts')
    record_dir.mkdir(exist_ok=True)
    receipts=sorted(record_dir.glob('*/intent.json'))
    require(len(receipts)<=2,'OBJECT_RECOVERY_LIMIT')
    for r in receipts:
        require(metadata(r)['original']==ref,'PREVIOUS_READ_PIN_DRIFT')
        outcome=r.parent/'terminal.json'
        if outcome.exists():
            require(metadata(outcome)['class']!='PERMANENT','PREVIOUS_OBJECT_PERMANENT_ERROR')
    if target.exists():
        require(pin(target)==expected,'UNCOMMITTED_COMPLETE_COPY_DIGEST_DRIFT')
        return finish(ref,target,done,receipts)
    for r in reversed(receipts):
        p=r.parent/'local.partial'
        if p.is_file() and p.stat().st_size==ref['bytes'] and pin(p)==expected:
            # Keep the complete intermediate's original filesystem object.
            os.link(p,target)
            fsync_dir(target.parent)
            return finish(ref,target,done,receipts)

    require(len(receipts)<2,'OBJECT_RECOVERY_LIMIT')
    seq=len(receipts)+1
    first=receipts[0].parent if receipts else None
    prefix=first/'local.partial' if first else None
    start=prefix.stat().st_size if prefix is not None and prefix.is_file() else 0
    require(start<ref['bytes'] or ref['bytes']==0 and seq==1,'COMPLETE_OR_OVERSIZED_PARTIAL_DIGEST_DRIFT')
    prior_id=None
    if first is not None and (first/'source_identity.json').exists():
        prior_id=metadata(first/'source_identity.json')['identity']
    work=record_dir/f'{seq}'
    work.mkdir()
    r=work/'intent.json'
    write(r,dict(original=ref,pid=os.getpid(),status='BEFORE_SOURCE_OPEN',
                 attempt=seq,start_offset=start,maximum_source_bytes=ref['bytes']-start))
    receipts.append(r)
    pending=work/'local.partial'
    try:
        h=hashlib.sha256()
        with original.open('rb',buffering=0) as src,pending.open('xb',buffering=0) as out:
            before=identity(os.fstat(src.fileno()))
            write(work/'source_identity.json',dict(identity=before))
            require(before[2]==ref['bytes'] and (prior_id is None or before==prior_id),'SOURCE_OBJECT_IDENTITY_DRIFT')
            if start:
                with prefix.open('rb') as pre:
                    while data:=pre.read(BLOCK):
                        require(out.write(data)==len(data),'SHORT_LOCAL_PREFIX_WRITE')
                        h.update(data)
            require(out.tell()==start,'RECOVERY_PREFIX_LENGTH_DRIFT')
            src.seek(start)
            offset=start
            i=0
            while offset<ref['bytes']:
                requested=min(BLOCK,ref['bytes']-offset)
                write(work/f'block_{i:06}.intent.json',dict(offset=offset,requested=requested))
                data=src.read(requested)
                write(work/f'block_{i:06}.returned.json',dict(offset=offset,returned=len(data)))
                require(len(data)>0,'SOURCE_TRUNCATED_WITHIN_PINNED_OBJECT')
                require(out.write(data)==len(data),'SHORT_LOCAL_SOURCE_WRITE')
                h.update(data)
                offset+=len(data)
                i+=1
                if inject:
                    inject(seq,offset)
            os.fsync(out.fileno())
            require(identity(os.fstat(src.fileno()))==before and h.hexdigest()==ref['sha256'],
                    'SOURCE_MUTATION_OR_FINAL_DIGEST_DRIFT')
        os.link(pending,target)
        fsync_dir(target.parent)
    except BaseException as err:
        if isinstance(err,Exception):
            write(work/'terminal.json',dict(classification_note='Observed inside source-copy worker',
                 error=repr(err),**{'class':'TRANSIENT' if failure_is_transient(err) else 'PERMANENT'}))
        raise
    write(work/'terminal.json',{'class':'VERIFIED_COMPLETE'})
    return finish(ref,target,done,receipts)


def budget(receipt):
    root=receipt.parent
    observed=0
    uncertain=0
    for intent in root.glob('block_*.intent.json'):
        i=metadata(intent)
        ret=intent.with_name(intent.name.replace('.intent.json','.returned.json'))
        if ret.exists():
            actual=metadata(ret)
            require(actual['offset']==i['offset'] and 0<=actual['returned']<=i['requested'],'RECOVERY_LEDGER_DRIFT')
            observed+=actual['returned']
        else:
            uncertain+=i['requested']
    return dict(observed=observed,upper=observed+uncertain,unknown=uncertain)


def finish(ref,target,done,receipts):
    require(pin(target)=={k:ref[k] for k in ('bytes','sha256')},'FINAL_LOCAL_COPY_DRIFT')
    totals=[budget(r) for r in receipts]
    known=sum(r['observed'] for r in totals)
    upper=sum(r['upper'] for r in totals)
    result=dict(original=ref,original_bytes=ref['bytes'],source_attempts=totals,
                observed_physical_bytes=known,physical_bytes_upper=upper,
                extra_bytes_min=max(0,known-ref['bytes']),extra_bytes_upper=max(0,upper-ref['bytes']))
    require(known<=2*ref['bytes'] and upper<=2*ref['bytes'],'OBJECT_READ_BUDGET')
    write(done,result)
    return result
