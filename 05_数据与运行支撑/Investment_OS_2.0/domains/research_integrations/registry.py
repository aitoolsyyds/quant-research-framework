"""Pinned research adapters and their project consumers."""

TOOLS = {
    "dsa": ("ZhuLinsen/daily_stock_analysis", "c170cf1fdf4e187b01f6a11aa92bde2d778de99f", "MIT"),
    "knowledge": ("LLMQuant/quant-mind", "10e9dbd0c7254edc5a091b852122ebe72e06092a", "MIT"),
    "platform": ("qusong0627/QuantMind", "e622ce15e9f3e64c33cf975ef89cf74807d67ac7", "AGPL-3.0"),
    "vibe": ("HKUDS/Vibe-Trading", "f4f6b6fe5ea4f4f92166ca7f1072cd4c2046fe8a", "MIT"),
    "quantstats": ("ranaroussi/quantstats", "0.0.86", "Apache-2.0"),
    "pandera": ("unionai-oss/pandera", "0.36.0", "MIT"),
    "mlflow": ("mlflow/mlflow", "3.18.0", "Apache-2.0"),
    "exchange_calendars": ("gerrymanoim/exchange_calendars", "4.13.4", "Apache-2.0"),
    "edgartools": ("dgunning/edgartools", "6.5.0", "MIT"),
    "apprise": ("caronc/apprise", "2.4.0", "BSD-2-Clause"),
    "pypfopt": ("PyPortfolio/PyPortfolioOpt", "1.6.0", "MIT"),
    "nautilus": ("nautechsystems/nautilus_trader", "1.231.0", "LGPL-3.0-or-later"),
}
PACKAGE_TOOLS = {"quantstats": "quantstats", "pandera": "pandera", "mlflow": "mlflow",
                 "exchange_calendars": "exchange-calendars", "edgartools": "edgartools", "apprise": "apprise",
                 "pypfopt": "pyportfolioopt", "nautilus": "nautilus-trader"}
PACKAGE_ENVIRONMENTS = {"pypfopt": "g3-portfolio", "nautilus": "g3-nautilus"}
TRACKABLE_OPERATIONS = {"quantstats.replay", "pandera.snapshot", "vibe.experiment", "vibe.reconcile"}
OPERATIONS = {
    "dsa.research": ("01", "个股与事件研究", False),
    "dsa.evaluate": ("04", "历史判断事后评价", False),
    "dsa.notice": ("05", "本机日更通知预览", True),
    "knowledge.ingest": ("01", "入库已登记 PDF", True),
    "knowledge.search": ("01", "检索已登记 PDF", True),
    "edgartools.filings": ("01", "SEC 公告与财报", True),
    "platform.catalog": ("02", "盘点冻结因子与上游目录", False),
    "platform.compare": ("02", "WMA30 有界数值对照", False),
    "platform.quality": ("02", "既有评分质量检查", False),
    "vibe.valuation": ("01", "估值与敏感性样例", False),
    "vibe.cashflow": ("01", "财报现金流情景", True),
    "vibe.experiment": ("04", "旧行情成本情景", False),
    "vibe.reconcile": ("04", "旧账本独立对账", False),
    "vibe.options": ("04", "期权损益情景样例", False),
    "quantstats.replay": ("04", "QuantStats 历史绩效复算", False),
    "pandera.snapshot": ("05", "Pandera 历史估值表校验", False),
    "pandera.policy": ("01", "Pandera 资金与风险配置校验", True),
    "mlflow.archive": ("08", "归档已核验的实验", True),
    "exchange_calendars.preview": ("05", "校验交易日历与预览日终触发", False),
    "apprise.preview": ("05", "预览历史日终通知", False),
    "pypfopt.shadow": ("S04", "重算组合建议和风险分析", False),
    "nautilus.shadow": ("S06", "重跑模拟成交对照", True),
}
