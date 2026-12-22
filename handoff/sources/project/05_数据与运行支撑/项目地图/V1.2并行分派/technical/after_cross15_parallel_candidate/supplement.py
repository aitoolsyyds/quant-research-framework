"""Run the frozen 5,292 comparisons only for a true successful managed parent."""
import sys

from borrow import rebind
import managed

rebind("supplement.py", globals())


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 4
    proof = managed.existing()
    if proof is None or (proof["native_result"]["path"], proof["native_result"]["sha256"]) != tuple(sys.argv[2:]):
        raise ValueError("EXACT_SUCCESSFUL_MANAGED_PARENT_REQUIRED_FOR_SUPPLEMENT")
    main()
