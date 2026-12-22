# 量化研究个人跨账户备份 · 代码部分

业务保持暂停。首次接手请只使用下列安装和检查入口。PAUSED.json 记录交接默认值，不能拦截手工启动的程序。原始业务入口可能联网、写库或调度，请勿启动。2021 年起收益封存。禁止自动恢复研究、交易、正式调度或新增费用。

## 同机隔离安装

在干净的包目录中操作，目录内不可有 .git、缓存、链接或额外文件。用可信回执核对 SHA256SUMS 的摘要，保留原始换行。已验环境为 WSL Linux x86_64、CPython 3.12.3。准备已存在且可写的外部父目录，下例使用上级目录，两处目标须尚不存在。

    sha256sum SHA256SUMS
    python3.12 -I -S -B safe_check.py --install ../personal-source
    python3.12 -I -S -B install_core.py ../personal-core --allow-pypi
    ../personal-core/venv/bin/python -I -B -c "import numpy, pyarrow, pyarrow.parquet, duckdb; print(numpy.__version__, pyarrow.__version__, duckdb.__version__)"

第一条 Python 命令离线安装源码并复核清单、暂停默认值和 Python 语法。省略 --install 只检查。第二条显式允许从官方 PyPI 文件域取锁定 wheel，逐项核长度和 SHA-256，使用临时 pip 在新环境离线安装核心三包。版本见 core.lock，平台、来源和摘要见 core-wheels.lock.json。失败保留目录供查，修复后换新目标。未安装其余上游依赖，未验新机器、原生 Windows、完整业务或服务。

## 本人恢复

完整原件、数据、结果、检查点及 00/01/02/03 进度由 00 另行做个人私有备份。本包不证明该备份完成。docs/goals 只含 01/02 脱敏正文副本，原件留在本机。docs/progress-index.json 绑定两种摘要及本机证据。隔离子功能 6/14，历史名单、当前推荐、持有判断各 0/2，风险时点 0/4，正式 0/148。8 项发布仅诊断，当前推荐不可用。

    python3.12 -I -S -B restore_preflight.py

默认退出 2。本人核实目标账号访问权和拟用文件的用途后才可追加 --access-confirmed --use-confirmed 复核旧清单。脚本不验证云端授权，不下载或解压。按 docs/drive_restore/README.md 使用本人授权和原 ID 获取所需归档，放入独立无链接目录，再用其中 check_downloads.py 核大小和 SHA-256，输出到包外新文件。查看逐项 verified，缺件或不符时停在对应文件。旧清单只反映当时个人目录，19 项中 18 个文件具摘要，旧 14 项有 11 项元数据匹配、3 项未检出。00 曾核 9824 字节样本内 5 项。大数据未在此恢复。最新增量另查 00 的私有备份。个人跨账户备份与团队再分发权分开，供应商条款未独验。

## 范围和缺口

- sources/project 下先看 AGENTS.md、总体规划与验收标准.md 及 05_数据与运行支撑/项目地图 的 MVP需求与验收.md、MVP执行清单.md、MVP模型路由.json。sources/Framework 与 sources/Data 是独立源码快照。目录布局与原机不同，链接未重建。恢复须另核绝对路径、实际输出卷、身份、权限、时点、版本和新鲜度。
- docs/coverage.json 汇总 372189 条，选入 23994 份，其中 2422 份改写。docs/source-index.tsv 对照大小和双摘要。脱敏占位符、旧路径、固定摘要和缺件会影响运行，请按本机私有原件核对。不要把凭据写进仓库。
- docs/code-omissions.tsv 记录 3496 条可公开路径的代码及相关排除项。docs/review-locations.tsv 仅列位置分类。自动扫描不能保证无漏报。完整逐路径审计表只存本机，190314 个链接仅记录链接文本摘要，2160 条敏感、数据或版本库条目未读内容。
- docs/external-data.json 记录外部缺项。docs/dependency-index.tsv 记录上游依赖描述。许可与来源见 docs/LICENSE_REVIEW.md 和 docs/third-party-notices.tsv。暂缺程序、第三方环境和原始数据，不能据此认定整库复刻或策略有效。
