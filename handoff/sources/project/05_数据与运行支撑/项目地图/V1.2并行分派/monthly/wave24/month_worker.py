"""Run only the fresh, explicitly released 33/2015 pair branch."""
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import signal
import stat
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
import coordinator as pair
from pair_binding import HERE, MONTH, MONTHLY, REAL_LOCK, checked, need, pin, read, seal


def main():
    job, ticket_sha = sys.argv[1:]
    job = Path(job)
    need(job.is_absolute() and job.resolve()==job and job.parent==HERE/'controller_runs','MONTH_REAL_JOB_ONLY')
    ticket_path = job/'MONTH_DISPATCH.json'
    ticket = read(ticket_path)
    need(pin(ticket_path)['sha256']==ticket_sha,'MONTH_DISPATCH_DIGEST')
    release, c = pair.load_release(ticket['release']['sha256'])
    need(ticket['release']==release and ticket['month']==c['month'],'MONTH_DISPATCH_RELEASE')
    native, identity, _ = pair.runtime(c['installed'])
    pid = os.getppid()
    need(ticket['controller_pid']==pid and tuple(ticket['controller_identity'])==identity(pid),'MONTH_ACTUAL_PARENT')
    order = read(checked(ticket['joint_slot']))
    need(order['controller_pid']==pid and order['pair']==c['pair'] and order['release']==release
         and datetime.now(timezone.utc)<datetime.fromisoformat(order['end_at']),'MONTH_CLOSED_SLOT')
    acquired = read(checked(ticket['acquisition']))
    need(acquired['pid']==pid and acquired['lock']==str(REAL_LOCK) and acquired['fd']==ticket['fd']
         and (acquired['device'],acquired['inode'])==(order['shared_lock']['device'],order['shared_lock']['inode']),
         'MONTH_ORIGINAL_ACQUISITION')
    launched = read(checked(ticket['daily_launch']))
    need(launched['pid']==ticket['daily_plan']['parent_pid'] and launched['parent']==pid
         and ticket['daily_plan']==pair.final_daily_plan(c,launched['pid']),'MONTH_DAILY_PLAN_BINDING')
    pair.month_preflight(c, body_hash=False)

    m = c['month']
    root, state, out = (Path(m[k]) for k in ('owner','state','output'))
    node, year = map(lambda r:read(checked(r)),(m['node'],m['year_readset']))
    from pipeline import inherited_production_lease
    fd = inherited_production_lease(ticket['fd'],REAL_LOCK,state)
    shared = os.fstat(fd)
    need((shared.st_dev,shared.st_ino)==(acquired['device'],acquired['inode']),'MONTH_INHERITED_LOCK_INODE')
    private = os.open(m['private_lock'],os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    with os.fdopen(private,'rb') as local:
        st = os.fstat(private)
        need(stat.S_ISREG(st.st_mode) and st.st_nlink==1 and (st.st_dev,st.st_ino)!=(shared.st_dev,shared.st_ino),
             'MONTH_DISTINCT_PRIVATE_LOCK')
        fcntl.flock(private,fcntl.LOCK_EX|fcntl.LOCK_NB)
        pair.month_preflight(c,body_hash=False)
        seal(job/'MONTH_PRIVATE_LOCK.json',{'pid':os.getpid(),'fd':private,'device':st.st_dev,'inode':st.st_ino,
             'path':m['private_lock'],'shared_fd':fd,'shared_inode':shared.st_ino})
        (root/'scratch').mkdir(exist_ok=True)
        os.environ['TMPDIR'] = str(root/'scratch')
        for sig in pair.SIGNALS:
            signal.signal(sig,native.stop)
        for phase in ('compute','check'):
            control = root/f'{phase}-001-control'
            control.mkdir()
            native.ID,native.HERE,native.ATTEMPT = MONTH,control,1
            remaining = (datetime.fromisoformat(order['end_at'])-datetime.now(timezone.utc)).total_seconds()
            need(remaining>0,'MONTH_PHASE_REQUEST_AFTER_SLOT')
            receipt = native.phase(state,node,phase,private,mode='fresh',timeout_seconds=min(3600,remaining),
                                   production_lease_fd=fd,production_lease_path=REAL_LOCK)
            if phase=='check':
                native.checked_receipt(receipt,node)

        sys.path.insert(0,str(MONTHLY/'wave2'))
        from finalize import exit_readback
        worker = pair.load('_receipt_fix_v2',checked(c['receipt_code']['worker']))
        # The retired worker imports pair_parent when loaded. Its verifier is invoked explicitly
        # against this release's paths and has no authority to dispatch the old pair.
        def save(path, body):
            need(path==root/'VERIFIED.json','MONTH_VERIFY_OUTSIDE_OWNER')
            seal(path,body)
        values = {'doc':read,'pin':pin,'checked':checked,'need':need,'save':save,'note':lambda *a,**k:None,
                  'exit_readback':exit_readback,'RUN':root,'OUT':out,'NODE':Path(m['node']['path']),
                  'READSET':Path(m['year_readset']['path']),'ATTEMPTS':state/'attempts'/MONTH,
                  'SCOPE':MONTH,'YEAR':2015,'BUCKET':33}
        worker.retained_verifier(checked(c['receipt_code']['frozen_verify']),values)['verify']()
        print(json.dumps(pin(root/'VERIFIED.json'),ensure_ascii=False))


if __name__=='__main__':
    main()
