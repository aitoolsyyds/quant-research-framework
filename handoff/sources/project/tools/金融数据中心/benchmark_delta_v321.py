"""Local warm-file, sequential replay only. No HTTP, no scheduler, no fresh signal claim."""
from pathlib import Path
from time import perf_counter
from statistics import median
from collections import defaultdict
import os,platform,sys
from contextlib import ExitStack
from unittest.mock import patch
from center import M,guard,sha,read,write,check,external_output_lock,now
from trial_v32 import record
import delta_watch_v321 as job

SCRIPT=Path(__file__).resolve()
DEST=job.OUT/('本机计时-'+sha(SCRIPT)[:12]+'.json')
TOKEN='REDACTED'
DIGEST='e896c9cb367a6e68ccd185e9bff2e36178b91c1905948730a9baa998c5ae9de9'


def timed():
    durations=defaultdict(float)
    counts=defaultdict(int)
    timeline=[]
    def meter(name):
        target=getattr(job,name)
        def measure(*args,**kw):
            t=perf_counter()
            result=target(*args,**kw)
            elapsed=perf_counter()-t
            durations[name]+=elapsed
            counts[name]+=1
            if name=='apply':
                timeline.append([args[0],elapsed,len(result['raw']),len(result['dirty']),result['rebuilt']])
            return result
        return measure
    with ExitStack() as stack:
        for name in ['baseline','restore','next_frame','archive_changes','replay','apply','risk_step','same']:
            stack.enter_context(patch.object(job,name,meter(name)))
        start=perf_counter()
        job.run(TOKEN)
        elapsed=perf_counter()-start
    check(sha(job.REPORT)==DIGEST and counts['apply']==8 and counts['risk_step']==2108,'not all paths ran')
    check(timeline[0][2:]==[2636,3,[3,4]] and timeline[5][2:]==[2647,0,[0,1,2]],'wrong scope')
    return dict(total=elapsed,phases=dict(durations),calls=dict(counts),steps=timeline,
                update=sum(timeline[i][1] for i in [0,1,4,5]),load=os.getloadavg())


def run():
    guard(DEST)
    if DEST.exists():
        check(read(DEST)['source']==sha(job.REPORT)==DIGEST,'archive')
        print(DEST,read(DEST)['summary'])
        return
    start=now()
    results=[timed() for _ in range(5)]
    summary={}
    for name in ('total','update','baseline','restore','next_frame','archive_changes','replay','risk_step','same'):
        values=[x[name] if name in x else x['phases'][name] for x in results]
        summary[name]=[median(values),min(values),max(values)]
    proof=dict(start=start,end=now(),script=sha(SCRIPT),source=DIGEST,seconds=results,summary=summary,
        python=sys.version,host=platform.machine(),cpu=os.cpu_count(),runs=5,errors=0,formal=False,returns_read=False,
        scope='本机串行连续五次，文件可命中缓存。total 包括重建输入、摘要、恢复、差异、全量复算、风险核对、结果读写。update 为已解析资料后的原值更新与类别排名，不含风险。阶段有嵌套，不相加。未测联网或交易日滚动。')
    write(DEST,proof)
    check(read(DEST)['summary']==summary,'readback')
    record('03',DEST)
    print(DEST,sha(DEST),summary)

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()
