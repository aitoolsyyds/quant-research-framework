"""Fetch only reviewed, official public source URLs and timestamp completed local receipts."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen


HERE = Path(__file__).resolve().parent
SOURCES = {
    "nasdaq_hcm_launch.pdf":"https://ir.nasdaq.com/static-files/31f4ec69-0a89-430b-b34a-b0d9c54fe17a",
    "hutchmed_hcm_pricing.pdf":"https://www.hutch-med.com/wp-content/uploads/2016/03/a160317-1.pdf",
    "nasdaq_hlg_launch.pdf":"https://ir.nasdaq.com/static-files/0ca6f8d7-c9ab-42bc-a51b-efa04a9c2d02",
    "nasdaq_meso_launch.html":"https://ir.nasdaq.com/news-releases/news-release-details/nasdaq-welcomes-mesoblast-limited-nasdaq-stock-market",
    "cellectis_pricing.html":"https://www.cellectis.com/en/press/cellectis-prices-initial-public-offering-of-american-depositary-shares/",
    "cdcc_concordia_change.pdf":"https://cdcc.ca/u_avis_en/085-16_en.pdf",
    "nasdaq_vod_2014_action.html":"https://nasdaqtrader.com/TraderNews.aspx?id=ETA2014-14",
    "ferroglobe_faq.html":"https://ferroglobe.gcs-web.com/investors/investor-faqs",
    "bny_oasm_notice.pdf":"https://www.adrbny.com/content/dam/adr/documents/books-closed/files/bc504761.pdf",
}


def fetch(pair):
    name,url=pair
    try:
        with urlopen(url,timeout=18) as response:
            body=response.read()
            received=datetime.now(timezone.utc).isoformat()
            assert response.status == 200
            if name.endswith(".pdf"):
                assert body.startswith(b"%PDF"),(url,response.status)
            target=HERE/"public"/name
            with target.open("xb") as f:
                f.write(body)
            return {"file":"public/"+name,"url":url,"final_url":response.geturl(),"http_status":response.status,
                    "bytes":len(body),"sha256":sha256(body).hexdigest(),"received_at":received}
    except (HTTPError, URLError, TimeoutError) as error:
        return {"url":url,"requested_name":name,"failure":str(error)}


if __name__=="__main__":
    with ThreadPoolExecutor(max_workers=3) as pool:
        results=list(pool.map(fetch,SOURCES.items()))
    for name,rows in (("public_receipts.json",[r for r in results if "sha256" in r]),
                      ("public_http_failures.json",[r for r in results if "failure" in r])):
        with (HERE/name).open("x") as f:
            f.write(json.dumps(rows,ensure_ascii=False,indent=2)+"\n")
    print(f"Read {sum('sha256' in r for r in results)} of {len(results)} public bodies and timestamped their local intake.")
