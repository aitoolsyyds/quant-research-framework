"""Reuse the verified D115 metadata readback with D117 batch authority."""
from pathlib import Path
import hashlib
import json
import re
from types import ModuleType

HERE=Path(__file__).resolve().parent
BASE=HERE.parent
OLD=BASE/'D_财报两月完整池实际计算_v115'
OLD_SHA='a2869b8c6bf935d1879b5872adf3135cfd347c079c000a8ff1d772bb4c14cfe8'
BATCH=BASE/'D_财报通用二月批次配置工厂_v117'/'batches/b201004_201005_v1'
RUN=BATCH/'real_v1'
RELEASE=BASE.parents[1]/'中控'/'新中控接手_2026-12-01'/'D117财报201004与201005实际计算放行_v1.json'
AUTH_SHA='3596a43d1fc8b5c2033e6e0bbf0ffc5b5c3ad1b8a62878db638407f713ebf833'


def adapt():
    path=OLD/'readback.py'
    raw=path.read_bytes()
    assert hashlib.sha256(raw).hexdigest()==OLD_SHA
    source=raw.decode()
    swaps={
        'assert final[\'keys\']==ready_keys==836568':"assert final['keys']==ready_keys==plan['month_keys']",
        'planned=836568':'planned=plan[\'month_keys\']',
        r"r'^\s*70590\s+":r"r'^\s*76783\s+",
        "approx_wall_seconds_ps_lstart_to_wrapper_exit=elapsed,":"native_wall_seconds=time_resource()['wall_seconds'],",
        "peak_rss_bytes=moments.get('COMPLETE',{}).get('rss_bytes')":
            "peak_rss_bytes=time_resource()['peak_rss_bytes']",
    }
    for old,new in swaps.items():
        assert source.count(old)==1,old
        source=source.replace(old,new)
    source=source.replace('D115_', 'D118_')
    m=ModuleType('_d118_isolated_readback')
    m.__file__=str(path)
    exec(compile(source,str(path), 'exec'),vars(m))
    m.H,m.RUN,m.PERIODS=HERE,RUN,('201004','201005')

    def read_control():
        cfg=m.read(BATCH/'plan.json')
        plan_pin=m.pin(BATCH/'plan.json')
        code_pin=m.pin(BATCH/'CODE_READY.json')
        assert m.read(BATCH/'CODE_READY.json')['plan']==plan_pin
        p=cfg['calculation_plan']
        assert p['periods']==list(m.PERIODS) and p['month_keys']==831546
        s=m.pin(RELEASE)
        assert s['sha256']==AUTH_SHA and s['bytes']==2682
        auth=m.read(RELEASE)
        assert auth['plan']==plan_pin and auth['code_ready']==code_pin
        assert auth['c119_handoff']==cfg['c119_handoff'] and auth['independent_ready']==cfg['independent_ready']
        assert auth['prepared_passes']==1 and auth['prior'] is None and auth['effects'] is False
        assert auth['keys']==p['month_keys']==831546 and auth['out']==str(RUN) and auth['caps']==p['caps']
        return p,dict(plan=plan_pin),s

    m.read_control=read_control
    m.time_resource=time_resource
    return m


def time_resource():
    note=(HERE/'producer_native.log').read_text()
    elapsed=re.search(r'^\s*(\d+\.\d+) real\s+(\d+\.\d+) user\s+(\d+\.\d+) sys',note,re.M)
    rss=re.search(r'^\s*(\d+)\s+maximum resident set size',note,re.M)
    assert elapsed and rss
    return dict(wall_seconds=float(elapsed[1]),user_seconds=float(elapsed[2]),system_seconds=float(elapsed[3]),
                peak_rss_bytes=int(rss[1]))


if __name__=='__main__':
    reporter=adapt()
    term=reporter.read(HERE/'terminal_receipt.json')
    if term['exit']==0:
        end=None
        with (RUN/'ledger.jsonl').open() as f:
            for line in f:
                record=json.loads(line)
                if record['event']=='COMPLETE':
                    end=record
        assert end is not None and end['rss_bytes']==time_resource()['peak_rss_bytes']
    reporter.write_delivery()
