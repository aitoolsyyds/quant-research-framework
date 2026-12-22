"""Reuse the isolated author-rule repair over the accepted 188-month expectation index."""
from pathlib import Path
import json,hashlib,importlib.util,sys,subprocess,os,resource
HERE=Path(__file__).resolve().parent
BASE=HERE.parents[1];PIPE=BASE/'本地自动流水线_2026-12-03';NUM=BASE/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
SOURCE=PIPE/'validation/fiscal_acceptance_v2_201206_07_observation/annual_carry_oracle_v1/repair_expected.py'
FACTORY=NUM/'D_财报通用二月批次配置工厂_v117/factory.py'

def load(path,name):
    spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m

def plan():
    assert hashlib.sha256(FACTORY.read_bytes()).hexdigest()=='f1a8d946d2dcc5da9e63196ba9c2154e6d93151b8fa833dd4a1c3c992d528fea'
    f=load(FACTORY,'_full_annual_impact_factory');receipt,indexpin,index=f.load_handoff()
    source_sha=hashlib.sha256(SOURCE.read_bytes()).hexdigest();years=[]
    for y in index['years']:
        ready=y['ready'];old=f.read_pin(ready);periods=sorted(old['months'])
        assert periods and all(p.startswith(y['year']) for p in periods)
        years.append(dict(year=y['year'],ready=ready,periods=periods))
    assert sum(len(y['periods']) for y in years)==188
    return dict(status='ISOLATED_FULL188_EXPECTATION_IMPACT_AUDIT_NOT_PRODUCTION',source=str(SOURCE),source_sha256=source_sha,index=indexpin,index_acceptance=receipt,years=years,excluded_existing4=['201001','201002','201003','202012'],effects=False)

def one(year):
    spec=json.loads((HERE/'plan.json').read_text());assert hashlib.sha256(SOURCE.read_bytes()).hexdigest()==spec['source_sha256']
    row=next(y for y in spec['years'] if y['year']==year);p=Path(row['ready']['path']);raw=p.read_bytes();assert hashlib.sha256(raw).hexdigest()==row['ready']['sha256'] and len(raw)==row['ready']['bytes']
    out=HERE/('year_'+year);out.mkdir();m=load(SOURCE,'_annual_candidate_'+year);m.HERE=out;m.FROZEN=p;m.FROZEN_SHA=row['ready']['sha256'];m.PERIODS=tuple(row['periods']);m.run()
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;assert rss<=2*(1<<30)
    (out/'NATIVE_DONE.json').write_text(json.dumps(dict(pid=os.getpid(),peak_rss_bytes=rss,effects=False)))

def main():
    spec=plan();(HERE/'plan.json').write_text(json.dumps(spec,ensure_ascii=False,indent=2));results=[]
    for year in spec['years']:
        name=year['year']
        with (HERE/(name+'.log')).open('x') as h:r=subprocess.run([sys.executable,'-B','-u',__file__,'year',name],stdout=h,stderr=subprocess.STDOUT,timeout=600)
        assert r.returncode==0,('year failed',name)
        candidate=json.loads((HERE/('year_'+name)/'expected_candidate/READY.json').read_text())
        result=dict(year=name,months=list(candidate['monthly_rows']),annual_rows_reproduced=candidate['former_rows_reproduced'],raw_or_state_changes=candidate['raw_or_state_changes'],all_changes={m:len(v) for m,v in candidate['changed_rows'].items()},producer_result_opens=candidate['producer_result_opens'])
        results.append(result);print(json.dumps(result,ensure_ascii=False),flush=True)
        (HERE/'progress.json').write_text(json.dumps(dict(completed_years=results,effects=False),ensure_ascii=False,indent=2))
    (HERE/'READY.json').write_text(json.dumps(dict(status='FULL188_CANDIDATE_EXPECTATIONS_READY_IMPACT_NOT_FORMAL_ADOPTION',years=results,months=188,excluded_existing4=spec['excluded_existing4'],effects=False),ensure_ascii=False,indent=2))

if __name__=='__main__':
    if len(sys.argv)>1:one(sys.argv[2])
    else:main()
