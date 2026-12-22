"""Exercise the original Portal HTTP and its served script with fixed and live cutoffs."""
import argparse
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
import json
import re
import select
import shutil
import subprocess
import sys
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener

HERE=Path(__file__).resolve().parent
ROOT=next(path for path in HERE.parents if path.name=="量化研究")
PORTAL=ROOT/"05_数据与运行支撑/Investment_OS_2.0"
PAGE="/apps/web/research-history"
OBS="/api/research-close-observation"
BEFORE="2026-12-08T22:46:43.344530+00:00"
AT="2026-12-08T22:46:43.344531+00:00"
HTTP=build_opener(ProxyHandler({}))


def read(base, route, **params):
    url=base+route+("?" + urlencode(params) if params else "")
    with HTTP.open(url,timeout=10) as response:
        assert response.status==200
        return response.read()


@contextmanager
def portal(out,label,state):
    args=[sys.executable,"-B","-u",str(PORTAL/"serve.py"),"--port","0","--state-dir",str(state)]
    with (out/(label+".stderr")).open("x") as err:
        proc=subprocess.Popen(args,cwd=PORTAL,stdout=subprocess.PIPE,stderr=err,text=True)
        try:
            assert select.select([proc.stdout],[],[],15)[0]
            ready=re.fullmatch(r"Investment OS: (http://127\.0\.0\.1:[0-9]+)/apps/web/\n",proc.stdout.readline())
            assert ready
            yield ready[1],proc.pid
        finally:
            if proc.poll() is None: proc.terminate()
            proc.wait(timeout=8)


def run(mode):
    out=HERE/mode
    out.mkdir()
    state=out/"state"
    (state/"data_support").mkdir(parents=True)
    original=PORTAL/"local/data_support/quote_batches.sqlite3"
    hash_before=sha256(original.read_bytes()).hexdigest()
    shutil.copyfile(original,state/"data_support"/original.name)
    rows={}
    with portal(out,"first",state) as (base,pid):
        script=out/"served.js"
        script.write_bytes(read(base,"/apps/web/research-close.js"))
        def execute(name, filters, fragment=""):
            path=out/(name+".html")
            path.write_bytes(read(base,PAGE,**filters))
            result=subprocess.run(["node",str(HERE/"verify_js.mjs"),str(script),str(path),base,fragment],
                                  capture_output=True,timeout=15,check=True)
            return json.loads(result.stdout)
        rows["live"]=execute("live",{})
        rows["fixed"]=execute("fixed",{"decision_at":BEFORE})
        assert rows["live"]["requests"]==[OBS+"?view=current"]
        assert not rows["live"]["hidden"] and "已批准" in rows["live"]["market"]
        if mode=="before":
            assert rows["fixed"]["requests"]==[OBS+"?view=current"]
            assert not rows["fixed"]["originallyHidden"] and "已批准" in rows["fixed"]["market"]
        else:
            assert rows["fixed"]["requests"]==[] and rows["fixed"]["hidden"] and rows["fixed"]["originallyHidden"]
            for name,at in (("manual-before",BEFORE),("manual-visible",AT)):
                fragment="#close-reports?"+urlencode({"period":"day","date":"2026-12-08","reported_at":at})
                rows[name]=execute(name,{"decision_at":BEFORE},fragment)
                assert rows[name]["hidden"] and len(rows[name]["requests"])==2, rows[name]
                assert "view=current" not in str(rows[name]["requests"])
            assert "等待 05" in rows["manual-before"]["status"]
            assert "行情已接收" in rows["manual-visible"]["status"]
        market={label:json.loads(read(base,OBS,date="2026-12-08",reported_at=t)) for label,t in
                (("at_minus_1us",BEFORE),("at",AT))}
        assert market["at_minus_1us"]["quotes"]["status"]=="awaiting_registered_05_receipt"
        assert market["at"]["quotes"]["status"]=="received" and market["at"]["quotes"]["row_count"]==2
        assert market["at"]["verified_close"] is None
        live=json.loads(read(base,OBS,view="current"))
        assert live["status"]=="no_approved_run" and live["runs"]==[]
    with portal(out,"reopen",state) as (base,second_pid):
        assert second_pid!=pid
        assert json.loads(read(base,OBS,date="2026-12-08",reported_at=AT))==market["at"]
    assert sha256(original.read_bytes()).hexdigest()==hash_before
    result={"status":"FIXED_CUTOFF_PORTAL_VERIFIED" if mode=="after" else "FUTURE_STATUS_LEAK_REPRODUCED",
            "views":rows,"registered_quote_boundaries":market,"current_run_status":live["status"],
            "live_market_session":live.get("market_session"),"latest_closed_quotes":live.get("last_closed_quotes"),
            "both_original_portal_pids":[pid,second_pid],"original_quote_file_unchanged":True,
            "browser_automation":"none; native HTTP responses and original script executed under Node"}
    with (out/"RESULT.json").open("x") as f:
        json.dump(result,f,ensure_ascii=False,indent=2)
    print(result["status"])


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("mode",choices=["before","after"])
    run(parser.parse_args().mode)
