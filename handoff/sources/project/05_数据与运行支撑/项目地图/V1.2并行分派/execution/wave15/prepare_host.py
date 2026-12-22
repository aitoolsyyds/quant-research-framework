"""Stage previously accepted code unchanged, with a bounded historical host test plan."""
from hashlib import sha256
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
FILES = {
    "worker.py": "d923312f78ff146a04851eb42cb44229c283952804c8944cefd2abbadaff5c8d",
    "calendar_adapter.py": "2b19cac8eef3a6234d113876d149247782906cb559046eb39bfb3bbfad69e418",
    "local_delivery.py": "6617b164ed35d5ec2e5dc122780b87086b65517a1fa390bc11fd10478a323aad",
    "worker_outbox.py": "844da80c688f716224e634bbf0b58943f81313da663b949d919ebfc61f133fc4",
}


def prepare():
    for name, digest in FILES.items():
        original = HERE.parent / "wave14" / name
        data = original.read_bytes()
        if sha256(data).hexdigest() != digest:
            raise ValueError("ACCEPTED_DEPENDENCY_CHANGED:" + name)
        output = HERE / name
        if output.exists():
            if output.read_bytes() != data:
                raise ValueError("ISOLATED_DEPENDENCY_CHANGED:" + name)
        else:
            with output.open("xb") as stream:
                stream.write(data)
    original_plan = HERE.parent / "wave12/historical_plan.json"
    if sha256(original_plan.read_bytes()).hexdigest() != "ab8fb60ee8b07fb63d590c6701d91c8abd12e48c357594b95311f3a0e486c2ca":
        raise ValueError("ACCEPTED_WAVE12_PLAN_CHANGED")
    plan = json.loads(original_plan.read_bytes())
    plan["plan_id"] = "wmt-2021-thanksgiving-two-week-foreground-host"
    full, withheld = "close_bundle.json", "withheld_early_close.json"
    plan["events"] = [
        {"key": key, "scheduled_market_at": at, "archive": archive}
        for key, at, archive in (
            ("thanksgiving-non-trading", "2021-11-25T21:15:00Z", withheld),
            ("half-day-price-overdue", "2021-11-26T18:15:00Z", withheld),
            ("following-monday-missing-anchor", "2021-11-29T21:16:00Z", withheld),
            ("following-full-week-overdue", "2021-12-03T21:15:00Z", withheld),
            ("historical-archive-restored", "2021-12-03T21:16:00Z", full),
        )
    ]
    body = (json.dumps(plan, indent=2) + "\n").encode()
    output = HERE / "historical_plan.json"
    if output.exists():
        if output.read_bytes() != body:
            raise ValueError("ISOLATED_HOST_PLAN_CHANGED")
    else:
        with output.open("xb") as stream:
            stream.write(body)
    print("Verified or staged four unchanged dependencies and the separate historical host plan")


if __name__ == "__main__":
    prepare()
