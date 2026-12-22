"""One official dataset-viewer request for a known delisted probe, not a universe."""
import json
from urllib.parse import urlencode
from pathlib import Path

from fetch_evidence import fetch_sources

root = Path(__file__).resolve().parent
metadata = json.loads((root / "evidence/FINSABER_viewer_splits.json").read_text())
assert len(metadata["splits"]) == 1
split = metadata["splits"][0]
assert split["split"] == "train"
params = {"dataset": "finsaber-team/FINSABER-reproduce", "config": split["config"], "split": split["split"],
          "where": '("symbol"=\'BBBY\' OR "symbol"=\'BBBYQ\') AND "date">=\'2023-01-01\'',
          "orderby": '"date" DESC', "offset": 0, "length": 100}
url = "https://datasets-server.huggingface.co/filter?" + urlencode(params)
fetch_sources([("FINSABER_delisted_last100", url, "json",
                "Authors explicitly Apache-2.0 V1 data; last100 BBBY/BBBYQ rows to test terminal coverage; viewer revision may differ from pinned CSV and must be recorded")])
