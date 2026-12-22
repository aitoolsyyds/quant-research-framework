"""Continue the same expectation replay in <=3 month slices under the original2GiB cap."""
from pathlib import Path
import json,sys,subprocess,time,signal,os,resource,hashlib
import run as original
HERE=Path(__file__).resolve().parent
CAP=2*(1<<30)

def one(tag,year,periods):
    spec=json.loads((HERE/'plan.json').read_text());assert hashlib.sha256(original.SOURCE.read_bytes()).hexdigest()==spec['source_sha256']
    row=next(x for x in spec['years'] if x['year']==year);raw=Path(row['ready']['path']).read_bytes();assert hashlib.sha256(raw).hexdigest()==row['ready']['sha256']
    out=HERE/('slice_'+tag);out.mkdir();m=original.load(original.SOURCE,'_bounded_annual_'+tag);m.HERE=out;m.FROZEN=Path(row['ready']['path']);m.FROZEN_SHA=row['ready']['sha256'];m.PERIODS=tuple(periods);m.run()
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    (out/'NATIVE_DONE.json').write_text(json.dumps(dict(pid=os.getpid(),peak_rss_bytes=rss,effects=False)))
    assert rss<=CAP,'RSS_LIMIT'

def main():
    plan=json.loads((HERE/'plan.json').read_text());result=json.loads((HERE/'progress.json').read_text())['completed_years'];assert len(result)==1 and result[0]['year']=='2010'
    complete=[]
    for row in plan['years']:
        if row['year']=='2010':continue
        months=row['periods']
        for start in range(0,len(months),3):
            periods=months[start:start+3];tag=periods[0]+'_'+periods[-1];cmd=[sys.executable,'-B','-u',__file__,'slice',tag,row['year'],*periods]
            with (HERE/(tag+'.log')).open('x') as log:
                child=subprocess.Popen(cmd,stdout=log,stderr=subprocess.STDOUT,start_new_session=True);t=time.monotonic();peak=0;why=None
                while child.poll() is None:
                    try:
                        rss=int(subprocess.check_output(['ps','-p',str(child.pid),'-o','rss='],text=True,stderr=subprocess.DEVNULL).strip())*1024;peak=max(peak,rss)
                    except (subprocess.CalledProcessError,ValueError):rss=0
                    if rss>CAP or time.monotonic()-t>600:
                        why='RSS_LIMIT' if rss>CAP else 'TIME_LIMIT';os.killpg(child.pid,signal.SIGTERM);child.wait(timeout=10);break
                    time.sleep(.5)
                code=child.wait()
            native=dict(pid=child.pid,argv=cmd,exit=code,peak_sampled_rss=peak,reason=why)
            (HERE/(tag+'.native.json')).write_text(json.dumps(native,ensure_ascii=False,indent=2));assert code==0 and why is None,('SLICE_FAILED',tag,why)
            ready=HERE/('slice_'+tag)/'expected_candidate/READY.json';d=json.loads(ready.read_text());c=dict(tag=tag,months=list(d['monthly_rows']),raw_or_state_changes=d['raw_or_state_changes'],all_changes={k:len(v) for k,v in d['changed_rows'].items()},ready=str(ready),sha256=hashlib.sha256(ready.read_bytes()).hexdigest());complete.append(c)
            (HERE/'slice_progress.json').write_text(json.dumps(dict(reused2010=result[0],completed_slices=complete,effects=False),ensure_ascii=False,indent=2));print(json.dumps(c,ensure_ascii=False),flush=True)
    assert len(result[0]['months'])+sum(len(c['months']) for c in complete)==188
    (HERE/'READY.json').write_text(json.dumps(dict(status='FULL188_CANDIDATE_EXPECTATIONS_READY_IMPACT_NOT_FORMAL_ADOPTION',reused2010=result[0],completed_slices=complete,months=188,excluded_existing4=plan['excluded_existing4'],effects=False),ensure_ascii=False,indent=2))

if __name__=='__main__':
    if len(sys.argv)>1:one(sys.argv[2],sys.argv[3],sys.argv[4:])
    else:main()
