"""Reconcile direct-cost components and verify older filing layouts against comparatives."""

from fsds_coverage import OUT
from november_consolidated_costs import run_batch

COMPONENTS = {
    "AKAM": ("revenue", "cost of revenue exclusive of amortization of acquired intangible assets shown below"),
    "ASTS": ("total revenues", "cost of revenues products", "cost of revenues services"),
    "GM": ("total net sales and revenue", "automotive and other cost of sales",
           "gm financial interest operating and other expenses"),
    "LGND": ("total revenues and income", "cost of captisol"),
    "TEM": ("total net revenue", "cost of revenues diagnostics", "cost of revenues data and applications"),
    "TMUS": ("total revenues", "cost of services exclusive of depreciation and amortization shown separately below",
             "cost of equipment sales exclusive of depreciation and amortization shown separately below"),
    "VSEC": ("total revenues", "products", "services"),
    "WDAY": ("total revenues", "costs of subscription services", "costs of professional services"),
    "WYNN": ("total operating revenues", "casino", "rooms", "food and beverage", "entertainment retail and other"),
}
COST_EXTENSIONS = {
    "ASTS": "asts:costofrevenues",
    "GM": "us-gaap:operatingcostsandexpenses",
    "LGND": "us-gaap:costdirectmaterial",
}
OLDER_LAYOUTS = {
    ("ASTS", "2025-09-30"): ("revenues", "cost of revenues exclusive of items shown below"),
    ("TEM", "2025-09-30"): ("total net revenue", "cost of revenues genomics", "cost of revenues data and services"),
}


if __name__ == "__main__":
    run_batch(
        OUT / "2026-11-主营收入成本补证出榜输入.csv", OUT / "2026-11合并项目分列原报", COMPONENTS,
        OUT / "2026-11-合并项目分列出榜输入.csv", OUT / "2026-11合并项目分列逐股核对.csv", "split_costs",
        tag_extensions={ticker: {"additional_cost_tags": (tag,)} for ticker, tag in COST_EXTENSIONS.items()},
        supplementary_archive=OUT / "2026-11主营收入成本后续原报", comparative_layouts=OLDER_LAYOUTS,
    )
