"""Freeze small official public corporate-action sources and their acquisition results."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen
import json

HERE=Path(__file__).resolve().parent
URLS={
    "anth_suspend.html":"https://www.sec.gov/Archives/edgar/data/1316175/000121465918004587/ex99_1.htm",
    "anth_form8k.html":"https://www.sec.gov/Archives/edgar/data/1316175/000121465918004793/g791808k.htm",
    "finra_orf_20180702.txt":"https://cdn.finra.org/equity/regsho/daily/FORFshvol20180702.txt",
    "ecyt_nasdaq.html":"https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2018-237",
    "ecyt_agreement.html":"https://www.sec.gov/Archives/edgar/data/1235007/000110465918062642/a18-36910_1ex2d1.htm",
    "ecyt_closing.html":"https://www.sec.gov/Archives/edgar/data/1235007/000110465918074311/a18-41911_18k.htm",
    "dmtk_nasdaq.html":"https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2019-174",
    "dmtk_8937.pdf":"https://dermtech.com/wp-content/uploads/Form8937DermTech.pdf",
    "dmtk_8k.html":"https://www.sec.gov/Archives/edgar/data/1651944/000119312519238978/d790602d8k.htm",
    "kblm_nasdaq.html":"https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2020-207",
    "kblm_redemption_deadline.html":"https://www.sec.gov/Archives/edgar/data/1690080/000121390020032942/ea128811ex99-1_kblmergercorp.htm",
    "kblm_8k.html":"https://www.sec.gov/Archives/edgar/data/1690080/000121390020036383/ea129454-8k_180lifescience.htm",
    "rx_now_roche.pdf":"https://assets.roche.com/f/176343/762173b47d/180208_mr_ignyta_tosuccessful.pdf",
    "rx_8k.html":"https://www.sec.gov/Archives/edgar/data/1557421/000119312518035589/d451894d8k.htm",
    "ttph_14d9.html":"https://www.sec.gov/Archives/edgar/data/1373707/000119312520201204/d944336dsc14d9a.htm",
}


def capture(item):
    filename,url=item
    try:
        r=urlopen(url,timeout=14)
    except HTTPError as response:
        r=response
    except URLError as error:
        return filename,{"url":url,"status":None,"error":str(error.reason)}
    with r:
        raw=r.read(2_000_001)
        if len(raw)>2_000_000:
            raise ValueError("PUBLIC_RESPONSE_SIZE_BOUND")
        result={"url":url,"resolved_url":r.geturl(),"status":r.status,"bytes":len(raw),
                "sha256":sha256(raw).hexdigest(),"content_type":r.headers.get("Content-Type"),
                "last_modified":r.headers.get("Last-Modified"),"stored":r.status==200}
        if result["stored"]:
            (HERE/"public"/filename).write_bytes(raw)
    return filename,result


if __name__=="__main__":
    (HERE/"public").mkdir()
    with ThreadPoolExecutor(max_workers=5) as pool:
        data=dict(pool.map(capture,URLS.items()))
    record={"archived_at":datetime.now(timezone.utc).isoformat().replace("+00:00","Z"),"sources":data}
    (HERE/"public_capture.json").write_text(json.dumps(record,indent=2)+"\n")
    print({key:value["status"] for key,value in data.items()})
