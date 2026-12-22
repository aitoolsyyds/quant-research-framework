# Drive 恢复清单：仅交接工程

账户已通过现有连接器核为 contact.invalid；原目录 1OpzZpcPwGP5z1O7TnReQcmUyyLBKtlZQ，独立接管子目录 17rBDV88OGGIttiZ2Ebwa4br6a4LjQS7G。根与子目录 ACL 均读回为仅原所有者，无 anyone/domain。逐文件 ACL 与远端 SHA-256 见机器清单。未改共享、未邀请邮箱、未上传受限数据。

现有目录为个人历史归档。接手者必须使用自己的身份授权和数据许可；私有 GitHub 权限不等于 Sharadar 或其他来源的团队再分发许可。凭据、OAuth、rclone token、远程桌面密码与登录会话不进入交接包。原订阅有效与本人研究确认不证明转让或团队许可。

本轮只下载 9824 字节的 00_接手说明与校验工具.zip：远端和本机 SHA-256 相同，ZIP CRC 及内部五项大小/摘要均通过，未执行归档内脚本。大文件未下载、未解压、未作全量恢复。新机器安装/恢复未验；当前仅同机隔离检查。

旧清单列有 06_SEC财务报表_2.zip、06_SEC财务报表_4.zip、07_OSAP公开因子及说明.zip，但本轮直接目录枚举未见；搜索接口与目录接口结果亦存在差异。它们属于“云端未检出或枚举未覆盖”，不能宣称已丢失或已恢复。完整缺项见 comparison.json。旧归档不含本次最新 MVP 全部代码与断点，不能作为当前完整复刻证明。

下载须用接手者自己的 Drive 原生登录或 rclone 授权；只按清单 ID 获取已获许可的文件，保留文件名。不要导入他人的配置或 token。下载后运行：

    python3 check_downloads.py --directory /your/downloads --output /your/verification.json

该命令只核大小与 SHA-256，不解压、不联网、不启动研究。缺失项保留为 missing；全量恢复需逐归档核相对路径、符号链接及解压边界后另行验证。业务 Goal、当前推荐、研究、回测、交易、调度全停，2021 年起收益封存。
