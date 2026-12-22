"""Re-read only the five inaccessible publisher text files via the same URL."""
from capture_public import HERE, volume
from datetime import datetime, timezone
import json

original = json.loads((HERE / "public_capture.json").read_text())
retry = [row for row in original["volumes"] if row["family"] == "NYSE" and not row["validated_data_file"]]
reopened = [volume((row["family"], row["facility"], row["date"], row["url"])) for row in retry]
(HERE / "nyse_retry.json").write_text(json.dumps({
    "collected_at": datetime.now(timezone.utc).isoformat(), "volumes": reopened,
}, ensure_ascii=False, indent=2) + "\n")
print(json.dumps({"retried": len(reopened), "usable": sum(row["validated_data_file"] for row in reopened),
                  "explicit_http_statuses": [row["status"] for row in reopened]}))
