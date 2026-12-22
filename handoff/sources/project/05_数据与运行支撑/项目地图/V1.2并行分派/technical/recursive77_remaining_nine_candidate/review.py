"""Call the original independent C100 fixed-endpoint verifier for this owned batch."""
import json
import sys
from managed import FRESH, runtime
from inventory import need, raw_pin

SOURCE = FRESH / "fresh_review.py"
SHA = "a2c600d56bfd8d0fcce3da15b19d48f3b15b44497e0a8ebf3fce52c3784310f5"


def verify(batch, bucket):
    runner = runtime(batch)
    _, raw = raw_pin(SOURCE, SHA)
    code = raw.decode()
    old = "import audit\nimport custody\nimport managed\n"
    need(code.count(old) == 1, "PRICE77_REMAINING_ORIGINAL_B_IMPORTS_CHANGED")
    scope = {"__name__": "_price77_remaining_scoped_original_review", "__file__": str(SOURCE),
             "audit": runner.audit, "custody": runner.custody, "managed": runner}
    exec(compile(code.replace(old, ""), str(SOURCE), "exec"), scope)
    return scope["verify"](bucket)


if __name__ == "__main__":
    need(len(sys.argv) == 3, "PRICE77_ORIGINAL_REVIEW_BATCH_AND_BUCKET_REQUIRED")
    print(json.dumps(verify(sys.argv[1], int(sys.argv[2])), ensure_ascii=False))
