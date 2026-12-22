"""Small artificial B48 probes. This loads reviewed C59 fixture helpers only."""
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
import importlib.util
import json
import os
import resource
import sys
import time
import traceback

H = Path(__file__).resolve().parent
N = H.parent
C59 = N/'C_B48跨日期人工独立验收_v59'
R = 'JKP153:rmax1_21d'
HL = 'JKP-EXT251:rvolhl_21d'
M = 'OSAP:2026.10:Price'
RESULTS = []


def main():
    mf = (C59/'delivery_manifest.json').read_bytes()
    assert sha256(mf).hexdigest() == 'c7b3c5135cc659ab4d25a82e8cb66b83ade1156a446b540d7808a159e409a501'
    path = C59/'verify.py'
    pin = next(r for r in json.loads(mf)['files'] if r['path'] == str(path))
    body = path.read_bytes()
    assert len(body) == pin['bytes'] and sha256(body).hexdigest() == pin['sha256']
    spec = importlib.util.spec_from_loader('fixture', loader=None)
    helper = importlib.util.module_from_spec(spec)
    helper.__file__ = str(path)
    exec(compile(body,str(path),'exec'), vars(helper))
    def audit(event, args):
        if event=='open' and isinstance(args[0], (str, bytes, os.PathLike)):
            if Path(os.fsdecode(args[0])).absolute().is_relative_to(H):
                return
        helper.audit(event,args)
    sys.addaudithook(audit)
    pin_b=helper.manifest(helper.P/'delivery_manifest.json','9ce864369450a865c7227f2cbd26b75cff3627336c9382e404b2a48e599e8d4d')
    pin_c=helper.manifest(helper.C/'delivery_manifest.json','de04aae0209fbd1e1532c188bb7121b9a487c7686867107a9bdedc79e36c0341')
    public_pins=json.loads(helper.blob(helper.P/'public_pins.json',pin_b['public_pins.json']))
    helper.ALLOWED.update(Path(x['path']) for x in public_pins.values())
    for name in ('component_reuse','scoped'):
        p=helper.P/(name+'.py')
        mod=helper.execute(name,p,helper.blob(p,pin_b[p.name]))
    cases=json.loads(helper.blob(helper.C/'artificial_cases.json',pin_c['artificial_cases.json']))
    api=mod.API()
    packet,qs=helper.make_packet(api,mod,cases)
    pid=packet['ids'][0]
    days={'2019-10-01','2020-01-02'}
    low,high=sorted(days)
    packet['ids']=[pid]
    packet['sessions']=[r for r in packet['sessions'] if low<=r['date']<=high]
    packet['rows']=[r for r in packet['rows'] if r['security_id']==pid and low<=r['date']<=high]
    packet['reference']['rf']['rows']=[r for r in packet['reference']['rf']['rows'] if '201910'<=r['month']<='201912']
    packet['reference']['ff3']['rows']=[r for r in packet['reference']['ff3']['rows'] if low<=r['date']<=high]
    q=[dict(qs[0],output_ids=[pid])]
    p=api.prepare(packet)
    baseline=api.bind(p,q,[HL,R])
    base={r['source_id']:r for r in api.calculate(p,baseline)}
    assert all(r['state']=='FINITE' for r in base.values())

    def focus(r):return {k:r.get(k) for k in ('raw_value','state','latest_input_available_at','research_use_not_before','economic_dependency_end','prepared_context_hash','input_manifest_hash','reference_manifest_hash','held_reasons')}

    def probe(name,sid,change,undo):
        scope=api.bind(p,q,[sid])
        change()
        try:
            same=p.current_binding()==p.prepared_hash
            row=api.calculate(p,scope)[0]
            RESULTS.append(dict(name=name,accepted=True,prepared_binding_unchanged=same,
                                before=focus(base[sid]),after=focus(row)))
        except ValueError as exc:
            RESULTS.append(dict(name=name,accepted=False,error=str(exc)))
        finally:
            undo()
        assert api.calculate(p,scope)[0]['raw_value']==base[sid]['raw_value']

    # Numeric cached prefix leaf directly consumed by the final HL summary.
    dr=next(r for r in p.hl_daily[pid][1] if r['date']=='2019-12-10')
    sigma=dr['sigma']
    assert sigma is not None
    probe('HL cached daily sigma replacement',HL,
          lambda:dr.update(sigma=sigma+1),lambda:dr.update(sigma=sigma))
    # Gate stores both a status-bearing verdict and mutable clock metadata.
    gate=p._rf.gate_cache
    gkey=next(iter(gate))
    prior=gate[gkey]
    probe('RF gate cache verdict replacement',R,
          lambda:gate.__setitem__(gkey,dict(prior,status='ARTIFICIAL_C60_CHANGED_GATE')),
          lambda:gate.__setitem__(gkey,prior))
    i=p._rf.index['2019-12-10']
    probe('RF date-index changes required input clock',R,
          lambda:p._rf.index.__setitem__('2019-12-10',i+1),
          lambda:p._rf.index.__setitem__('2019-12-10',i))
    # These fields describe input provenance, but rebinding accepts changed strings.
    scope=api.bind(p,q,[M])
    before=(p.input_hash,p.reference_hash)
    p.input_hash,p.reference_hash='a'*64,'b'*64
    try:
        rebuilt=api.bind(p,q,[M])
        row=api.calculate(p,rebuilt)[0]
        RESULTS.append(dict(name='rebinding changed advertised input/reference hashes',
                     accepted=True,prepared_binding_unchanged=p.current_binding()==p.prepared_hash,
                     before={'input':scope['input_manifest_hash'],'reference':scope['reference_manifest_hash']},
                     after={'input':row['input_manifest_hash'],'reference':row['reference_manifest_hash']}))
    finally:
        p.input_hash,p.reference_hash=before
    with (H/'read_ledger.json').open('x') as out:
        json.dump({'explicit_audit_bytes':helper.PUBLIC_BYTES,'opens':dict(helper.READS),
                   'C59_control_bytes_outside_hook':len(mf)+len(body),'real_values':0,'old_result_values':0,
                   'pinned_bootstrap_once':all(helper.READS[v['path']]==1 for v in public_pins.values())}, out,ensure_ascii=False,indent=2)
    return len(packet['rows'])


if __name__=='__main__':
    start=time.monotonic()
    outcome=0
    detail={}
    try:
        detail['artificial_grid_rows']=main()
    except Exception:
        detail['error']=traceback.format_exc()
        outcome=2
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    if rss>1024**3:
        outcome=2
    status='BASELINE_FINDINGS_PROBED_B49_NOT_RUN' if outcome==0 else 'PROBE_ERROR'
    rec=dict(status=status,pid=os.getpid(),native_exit=outcome,rss_peak_bytes=rss,
             elapsed_s=time.monotonic()-start,probes=RESULTS, details=detail)
    with (H/'result.json').open('x') as file:
        json.dump(rec,file,ensure_ascii=False,indent=2)
    print(json.dumps(rec,ensure_ascii=False),flush=True)
    sys.exit(outcome)
