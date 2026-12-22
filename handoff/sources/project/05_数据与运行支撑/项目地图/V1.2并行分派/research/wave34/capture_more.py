"""Use the platform TLS store for selected public publisher receipts."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import subprocess


HERE=Path(__file__).resolve().parent
URLS={
    "ky_kbs_dtcc.pdf":"https://www.dtcc.com/-/media/Files/pdf/2014/11/3/OTC-212.pdf",
    "ccrc_dtcc.pdf":"https://www.dtcc.com/-/media/Files/pdf/2015/12/21/OTC-245.pdf",
    "nasdaq_hcm_launch.pdf":"https://ir.nasdaq.com/static-files/31f4ec69-0a89-430b-b34a-b0d9c54fe17a",
    "nasdaq_hlg_launch.pdf":"https://ir.nasdaq.com/static-files/0ca6f8d7-c9ab-42bc-a51b-efa04a9c2d02",
    "hutchmed_hcm_pricing.pdf":"https://www.hutch-med.com/wp-content/uploads/2016/03/a160317-1.pdf",
    "nasdaq_meso_launch.html":"https://ir.nasdaq.com/news-releases/news-release-details/nasdaq-welcomes-mesoblast-limited-nasdaq-stock-market",
    "sse_hlg_2015_report.pdf":"https://static.sse.com.cn/disclosure/bond/announcement/corporate/c/2634057261360584.pdf",
    "miax_airmedia_2019.pdf":"https://www.miaxglobal.com/sites/default/files/alert-files/AMCN_revsplit_44871.pdf",
    "nasdaq_vod_2009_launch.html":"https://www.nasdaqtrader.com/TraderNews.aspx?id=ETA2009-80",
    "nasdaq_recon_2019_action.html":"https://nasdaqtrader.com/TraderNews.aspx?id=ECA2019-297",
}


def get(item):
    name,url=item
    r=subprocess.run(["curl","-fLsS","--max-time","18","-w","%{stderr}\n%{http_code}\n%{url_effective}",url],
                     capture_output=True,timeout=22)
    status=r.stderr.decode().strip().splitlines()
    if r.returncode or len(status)<2 or status[-2]!="200" or not r.stdout:
        return {"url":url,"requested_name":name,"exit_code":r.returncode,"error":status}
    body=r.stdout
    if name.endswith(".pdf") and not body.startswith(b"%PDF"):
        return {"url":url,"requested_name":name,"error":"not PDF"}
    time=datetime.now(timezone.utc).isoformat()
    with (HERE/"public"/name).open("xb") as stream:
        stream.write(body)
    return {"url":url,"file":"public/"+name,"final_url":status[-1],"http_status":200,
            "received_at":time,"bytes":len(body),"sha256":sha256(body).hexdigest()}


if __name__=="__main__":
    with ThreadPoolExecutor(max_workers=3) as workers:
        rows=list(workers.map(get,URLS.items()))
    for file, contents in (("public_receipts_retry.json",[r for r in rows if "sha256" in r]),
                           ("public_http_failures_retry.json",[r for r in rows if "sha256" not in r])):
        with (HERE/file).open("x") as out:
            out.write(json.dumps(contents,indent=2,ensure_ascii=False)+"\n")
    print(f"Additional public bodies {sum('sha256' in r for r in rows)} of {len(rows)}.")
