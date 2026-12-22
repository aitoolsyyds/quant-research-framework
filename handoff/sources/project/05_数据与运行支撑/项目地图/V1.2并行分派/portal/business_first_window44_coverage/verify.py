"""Read the first visible Window 44 coverage through the original local Portal."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path
import json
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener


HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[4] / "Investment_OS_2.0"
PAGE = "/apps/web/research-history"
API = "/api/research-history/combined"
RESULT = "/apps/web/tiger-config"
PREFIX = 'id="window44-coverage"'
OPENER = build_opener(ProxyHandler({}))


@contextmanager
def serve(state):
    cmd = [sys.executable, "-B", "serve.py", "--port", "0", "--state-dir", str(state)]
    with subprocess.Popen(cmd, cwd=ENGINE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
        try:
            url = re.search(r"http://127\.0\.0\.1:\d+", process.stdout.readline()).group()
            yield url
        finally:
            process.terminate()
            process.wait(timeout=10)


def get(base, route, cut=None):
    query = "?" + urlencode({"decision_at": cut.isoformat()}) if cut is not None else ""
    with OPENER.open(base + route + query, timeout=15) as response:
        assert response.status == 200
        return response.read()


def run():
    proof = json.loads((HERE / "PUBLICATION.json").read_bytes())
    visible = datetime.fromisoformat(proof["recorded_at"])
    before = visible - timedelta(microseconds=1)
    old_html = (HERE / "baseline_old_html").read_bytes()
    old_api = (HERE / "baseline_old_api").read_bytes()
    bound_api = (HERE / "baseline_same_api").read_bytes()
    assert PREFIX not in old_html.decode()
    assert "后续窗口扣费对照" in old_html.decode()
    captured = []
    with TemporaryDirectory() as directory:
        state = Path(directory)
        for _ in range(2):
            with serve(state) as url:
                assert get(url, PAGE, before) == old_html
                assert get(url, API, before) == old_api
                assert get(url, API, visible) == bound_api
                at = get(url, PAGE, visible)
                card = at.decode().split(PREFIX, 1)[1].split("</details>", 1)[0]
                assert all(f"<td>{cell}</td>" in card for cell in ("195", "192", "188", "2021-08", "2021-09", "2021-10"))
                values = re.findall(r'<tr><td>(.*?)</td><td>(\d+)</td><td>(\d+)</td><td>(\d+)</td></tr>', card)
                assert values == [("2021-08", "61", "61", "60"), ("2021-09", "67", "65", "64"),
                                  ("2021-10", "67", "66", "64"), ("合计", "195", "192", "188")]
                assert "正式同池收益仍缺" in card
                assert PREFIX in get(url, PAGE).decode()
                assert "Tiger 券商配置" in get(url, RESULT).decode()
                captured.append((at, values))
        assert captured[0] == captured[1]
    print(json.dumps({"status": "passed", "verified_at": datetime.now(timezone.utc).isoformat(),
                      "publication_time": visible.isoformat(),
                      "prior_history_page_unchanged": True, "before_and_after_api_unchanged": True,
                      "default_visible": True, "reopens": 2, "rows": captured[0][1],
                      "first_visible_html_sha256": sha256(captured[0][0]).hexdigest(),
                      "strict_same_pool_return": None}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    run()
