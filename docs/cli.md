# 命令 / 接口 / 配置全表

本文件是《临床用血审核闭环系统》的**运维与对接手册**：README 给日常用法，这里给
逐条命令、逐个端点、逐个配置键、逐条错误码。现场排障时按错误码对号入座。

> 全部命令都在项目根目录下执行；`python -m blood_audit.cli <子命令>` 与
> `python3 -m blood_audit.cli <子命令>` 等价。

## 目录

- [关键配置项（全表）](#关键配置项全表)
- [CLI 子命令（全表）](#cli-子命令全表)
- [HTTP 接口端点（全表）](#http-接口端点全表)
- [错误与降级（全表）](#错误与降级全表)
- [九环节配置与院内增减](#九环节配置与院内增减)

---

## 关键配置项（全表）

凭据一律走**环境变量**，代码里没有硬编码。缺哪个会在启动自检里点名说清该从哪个系统取。
键位模板见 `src/blood_audit/.env.example`（内容与根目录 `.env.example` 相同）。

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `BLOOD_INBOX_DIR` | `data/inbox` | 床旁投递目录；处理完成的文件归档到 `processed/` 并写回执 |
| `BLOOD_DB_DSN` | 无 | 只读视图连接串；账号必须只读，语句不写库 |
| `BLOOD_DB_USER` / `BLOOD_DB_PASSWORD` | 无 | 只读账号 |
| `FHIR_BASE_URL` | 无 | FHIR R5 服务器；拉取带 `_lastUpdated` 游标，断点续传 |
| `FHIR_CLIENT_TOKEN` | 无 | FHIR 客户端令牌 |
| `EMR_BASE_URL` / `EMR_API_TOKEN` | 无 | 回写目标；幂等键 = 袋号 + 写回类型 |
| `WECOM_WEBHOOK` | 无 | 告警出站；同一袋次同一环节按时间窗合并，不刷屏 |
| `BLOOD_NOTIFY_BACKUP_WEBHOOK` | 无（可选） | 备份通道的群机器人地址：主通道连续失败置哨兵后，告警**转投这里**。留空则失败时明确记「没发出去」，不静默丢弃 |
| `BLOOD_NOTIFY_RATE_LIMIT_SECONDS` | `300` | 告警限频窗口（秒）：同一袋号 + 环节序号在窗口内只发一条。**发送失败不打开窗口**——失败必须让人看见并重试 |
| `BLOOD_NOTIFY_FAILURE_THRESHOLD` | `3` | 院内消息通道**连续失败多少次**置哨兵（并把告警转投备份通道） |
| `BLOOD_CONSOLE_BASE_URL` | `http://127.0.0.1:8080/console/` | 告警消息里的受理台链接基址：点进去直接落到那一袋 |
| `BLOOD_NOTIFY_LOG` | `logs/notify.log` | 告警出站的结构化日志（JSON 行）：限频合并、非 2xx、机器人被移除都留痕。**不写日志等于失败不可见** |
| `BLOOD_LOG_PATH` | `logs/blood-audit.jsonl` | 受理台自己的结构化日志（JSON 行，一行一个事件）：字段 `ts/level/module/event/bag_no/request_id` 固定，字段走白名单、值过脱敏器（**患者姓名与住院号不落日志**） |
| `BLOOD_REF_SALT` | 无 | 脱敏哈希盐；改盐会让历史 `patient_ref` 全部变化，上线后不得改 |
| `BLOOD_INGEST_MODE` | `fhir` | 取数首选形态：`fhir`（正式接口）/ `sql`（只读视图）/ `file`（床旁投递） |
| `BLOOD_INGEST_FALLBACK` | `file` | 取数兜底形态；首选不可达时自动切过去，链上标「降级中」，恢复后自动回切 |
| `BLOOD_AUDIT_DB_URL` | `sqlite:///data/blood_audit.db` | 受理台自己的落库连接串（袋链状态 + 事件链）；**不是** `BLOOD_DB_DSN`——那个是输血科台账库的只读账号 |
| `BLOOD_ALIAS_MAP` | 无 | 院内字段别名覆盖表（YAML 路径）：厂商换了列名/叫法时改这份配置，不改码；生效时折列结果记进事件链 |
| `BLOOD_DUTY_TABLE` | 无（用随包分发的那份） | 院内值班表（YAML 路径）：科室 / 班次 / 时段 / 当班人 / 备份人。**责任方跟班次走** |
| `BLOOD_ADMISSION_CAPACITY` | `200` | 输血科**常规**在途袋次上限。达到上限的申请**先拒收**，不静默排队——上限是院内运营口径，不是国家规范条款 |
| `BLOOD_EMERGENCY_CAPACITY` | `60` | **急救**在途额度：急救插队但有独立天花板，不占常规名额 |
| `BLOOD_ADMISSION_POLICY_VERSION` | `admission-2026.12.03-1` | 准入口径版本。拒收台账里要写清「当时按哪一版口径拒的」 |
| `BLOOD_LEASE_DEFAULT_SECONDS` | `900` | 认领租约的缺省长度（秒）。**租约时长随环节时限取**，这个是环节时限查不到时的兜底 |
| `BLOOD_LEASE_MIN_SECONDS` | `60` | 租约长度下限：短到这个值以下，责任人来不及反应就被判失联 |
| `BLOOD_LEASE_MAX_SECONDS` | `3600` | 租约长度上限：长到这个值以上，一个人失联半天都没人知道 |
| `BLOOD_LEASE_HEARTBEAT_SECONDS` | `60` | 责任方续租（心跳）的建议周期 |
| `BLOOD_LEASE_SWEEP_SECONDS` | `30` | 常驻服务每隔多久巡检一次在途袋次，把**租约已到期**的认领收回来 |
| `BLOOD_MISSED_SWEEP_SECONDS` | `60` | 常驻服务每隔多久巡检一次在途袋次，把**超了时**的环节判成漏环 |
| `BLOOD_SENTINEL_THRESHOLD` | `3` | 通道存活探针**连续失败多少次**置哨兵。偶发一次失败是网络抖动，不该惊动全院 |
| `BLOOD_STAGE_CONFIG` | 无（用随包分发的那份） | 环节配置（YAML 路径）：九环节清单、责任方类型、时限、必审性、院内增减。**改了要升版本号并把旧版归档** |
| `BLOOD_FALLBACK_CONFIG` | 无（用随包分发的那份） | 兜底路由配置（YAML 路径）：找不到当班人时按什么顺序找人、几跳之后升级 |
| `BLOOD_ESCALATION_CONFIG` | 无（用随包分发的那份） | 三级升级链配置（YAML 路径）：告警发出去没人管时按哪几级往上找、各级几十分钟没响应就升一级 |
| `BLOOD_ESCALATION_SWEEP_SECONDS` | `30` | 常驻服务每隔多久巡检一次升级单，把**超时未响应**的升到下一级 |
| `BLOOD_SSE_BUFFER_SIZE` | `256` | 实时通道单个客户端的缓冲深度（帧）。塞满即进背压——宁可让界面提示「你读得慢」，也不要悄悄少给几条 |
| `BLOOD_SSE_RESEND_LIMIT` | `200` | 单次补发的条数上界。超过就截断并发一条「补发截断」提示，让浏览器翻页补齐 |
| `BLOOD_WRITEBACK_RETRY_BASE_SECONDS` | `30` | 写回待办的**退避基准间隔**（秒）：第一次重试等这么久，之后按 2 的幂次增长 |
| `BLOOD_WRITEBACK_RETRY_CAP_SECONDS` | `1800` | 退避间隔**上限**（秒）：封顶后不再无限增长——对端长时间故障时，无上限的退避等于永不重试 |
| `BLOOD_WRITEBACK_MAX_RETRIES` | `5` | 自动重试**最多**几次。用尽即**转人工处理队列**，不再自动重试 |
| `BLOOD_WRITEBACK_RETRY_JITTER_RATIO` | `0.2` | 退避抖动比例（0–1）：一批写回同时失败时不至于挤在同一秒重发；设 `0` 可复现 |
| `BLOOD_WRITEBACK_RETRY_SWEEP_SECONDS` | `60` | 常驻服务每隔多久巡检一次写回待办队列，把**到点该重发**的那几条发出去 |

---

## CLI 子命令（全表）

| 命令 | 用途 | 关键参数 |
|------|------|----------|
| `python -m blood_audit.cli replay` | 回放一张投递表，产出判定与袋链 | `--input`（必填）、`--out-dir`（默认 `out`） |
| `python -m blood_audit.cli fieldcheck` | 字段级体检：查一张投递表**哪一袋、哪一环、哪一栏**不对（缺列 / 值空 / 类型不符 / 单位缺失） | `--input`（必填）、`--out-dir`（默认 `out`） |
| `python -m blood_audit.cli export` | 导出《临床用血审核记录》审核底稿（主表每袋一行 + 环节明细每袋九行 + 判定与依据） | `--input`（床旁投递表，当场导）或 `--db-url`（从受理台落库导，默认受理台状态库）、`--out`（默认 `out/临床用血审核记录.xlsx`）、`--include-drill`（把演练袋次一并导出，默认排除）、`--source-label`（底稿上写的来源名）、`--fhir-base-url`（明细表的来源坐标点进去跳 FHIR 资源） |
| `python -m blood_audit.cli export-print` | 导出**可打印 HTML 版**《临床用血审核记录》：A4 纵向分页、表头重复、黑白可辨，附带**漏环统计** | `--input` 或 `--db-url`、`--out`（默认 `out/临床用血审核记录.html`）、`--include-drill`、`--source-label` |
| `python -m blood_audit.cli selfcheck` | 启动自检：先核**凭据位**，再核**运行期**（状态库连通性 / 取数形态可达性 / 目录可写性） | 退出码 0 = 齐备，2 = 缺项或状态库不可用；凭据齐了但状态库写不进去**照样拒绝启动**；取数探不通只告警不阻断 |
| `python -m blood_audit.cli error-codes` | **全系统错误码总表**：每个码带含义与处置建议 | `--out`（同时落一份 CSV）；有码在多张表里重复登记时会点名 |
| `python -m blood_audit.cli summary` | **运行摘要**：受理 / 闭环 / 漏环 / 告警 / 失败 / 耗时六个数（固定口径），**纯文本可直接贴进工作群** | `--db-url`（默认受理台状态库）、`--batch`（批次名，写进摘要便于对账时说清口径） |
| `python -m blood_audit.cli gold-matrix` | 判定内核对拍人工标注集，落混淆矩阵与误判明细 | `--gold`（默认 `tests/gold/cases.tsv`）、`--out-dir`（默认 `reports`） |
| `python -m blood_audit.cli failure-modes` | **失败路径清单**：按错误码查「什么情况、什么意思、下一步谁做什么」；顺带核对清单与错误码表有没有漂移 | `--out`（默认 `reports/failure-modes.md`）、`--check`（只核对不落盘）；退出码 0 = 逐条对齐，2 = **有漂移** |
| `python -m blood_audit.cli fhir-pull` | 从院内 FHIR 服务器拉一轮**增量**（游标续传；重复的不重拉） | `--resource-type`（可重复）、`--replay`（不拉新的，只重放失败清单）、`--out-dir`（默认 `out`）、`--db-url` |
| `python -m blood_audit.cli sql-drift` | 查只读视图的列结构与列名映射配置对不对得上 | `--dsn`（默认取 `BLOOD_DB_DSN`）、`--mapping`、`--out-dir`（默认 `out`）；退出码 0 = 无阻断差异，2 = 有阻断差异 |
| `python -m blood_audit.cli inbox-poll` | 扫一遍床旁投递目录：收表 → 登记批次 → 归档回执 → 把袋子接进主链 | `--inbox`（默认取 `BLOOD_INBOX_DIR`）、`--out-dir`、`--db-url`、`--no-advance`（只收表不接链）；产物 `out/inbox-report.json` 与 `out/inbox-verdicts.csv` |
| `python -m blood_audit.cli duty-roster` | 查某一时刻**谁在当班**，并列出跨班交接清单 | `--at`（`YYYY-MM-DD HH:MM`，默认当前时间）、`--duty-table`、`--dept`、`--role`、`--input`、`--out-dir`（默认 `out`）；产物 `out/duty-roster.json` |
| `python -m blood_audit.cli stage-config` | 查环节配置：当前生效哪一版、院里**增了哪些环**（标院内配置、依据待补）、**减了哪些环**（带理由与审批人）、哪些口径改了 | `--config`、`--versions-dir`、`--out-dir`（默认 `out`）；产物 `out/stage-config.json`；配置非法时退出码 2 |
| `python -m blood_audit.cli admission-rejections` | 查**准入拒收台账**：那些没进来的申请，各自是因为什么 | `--bag-no`、`--emergency-only`、`--limit`（默认 50）、`--out`（默认 `out/admission-rejections.json`） |
| `python -m blood_audit.cli arbitration` | 查**待裁定**的跨段口径冲突：哪袋血、哪一环、两边各说了什么、等谁裁 | `--bag-no`；受理台没起也能查（读的是落库的链状态） |
| `python -m blood_audit.cli adjudicate` | 人工裁定一条跨段口径冲突：选一侧、写裁定人与理由，回写链上 | `--bag-no`、`--field`、`--side`（`blood_bank` / `bedside`）、`--by`、`--dept`、`--reason`（**必填**）；裁定无效时退出码 2 |
| `python -m blood_audit.cli reconcile` | **回写一致性日对账**：把链状态与 EMR 侧记录逐袋比对，逐条给处置建议 | `--bag-no`、`--reports-dir`（默认 `reports`）、`--db-url`、`--emr-base-url` / `--emr-token`；产物 `reports/reconcile-<日期>.csv`；**退出码 0 = 无差异、1 = 有差异、2 = 对账通道不可用** |
| `python -m blood_audit.cli writeback-replay` | **人工重放一笔写回**：重新排队并（默认）当场重发同一份报文 | `--bag-no`（必填）、`--writeback-type`、`--by`（必填）、`--reason`（**必填**）、`--requeue-only`；幂等键照旧，对端**不会长出第二份记录**；**不改链状态**；退出码 0 = 重放成功、2 = 仍失败或没有这笔欠账 |
| `python -m blood_audit.cli drill` | **演练模式**：注入一批模拟袋次，把九环节全链演一遍（走生产同一条派发链路） | `--bags`（默认 3）、`--seed`（默认 20260101，**同种子两次产出逐条一致**）、`--capacity` / `--emergency-capacity`、`--emergency-every`、`--dept`、`--out-dir`（默认 `data/drill`）、`--db-url` + `--write-to-store` |
| `python -m blood_audit.serve` | 起常驻受理台 | `--host`（默认 `127.0.0.1`）、`--port`（默认 `8080`）、`--log-level` |

---

## HTTP 接口端点（全表）

| 路径 | 用途 | 关键参数 |
|------|------|----------|
| `POST /api/requests` | 受理一条用血申请，回执带袋号、受理时间、第一棒责任人与派发结果 | JSON：`bag_no`（必填）、`request_no`、`requesting_dept`、`emergency`、`admission_no`（只在受理瞬间算哈希，不落库） |
| `GET /healthz` | 存活与就绪探针 | — |
| `GET /api/chains` | 在途袋次列表：可筛选、可排序、可分页（**口径在服务端，界面与导出物用的是同一份**） | `status`、`dept`、`q`、`remaining_min` / `remaining_max`、`sentinel`、`sort`（`remaining` / `requested_at`）、`page` / `page_size`、`include_terminal`、`include_drill`（**默认不含演练袋次**）、`limit`；返回体带 `total` / `page` / `pages` / `filters`；每行带 `sentinel` |
| `GET /api/chains/{bag_no}` | 单袋详情与九环节时间线 | — |
| `GET /api/chains/{bag_no}/claim` | 这一环现在在谁手上、认领租约还剩多久 | — |
| `POST /api/chains/{bag_no}/claim/renew` | 责任方**续租**（心跳） | JSON：`staff_id`（必填）；租约已过期时返回 409 与 `E_LEASE_EXPIRED` |
| `POST /api/chains/{bag_no}/claim/release` | 把这一环的认领交出去 | JSON：`staff_id`（必填）、`reason`；不是持有人返回 409 |
| `GET /events` | 按全局序号补发事件（不重不漏） | `?after=<seq>`、`?limit=<n>` |
| `GET /events/stream` | SSE 实时事件流（同一分组逐条送达，不合并；每帧带 `id: <seq>`） | `?after=<seq>` 断线续传；补发有上界，超界时先发一条 `stream.resync`；客户端读得慢先发一条 `stream.backlog` |
| `GET /api/missed` | 当前**漏环**清单：超了时的环节逐条列出，**急救袋次单列** | — |
| `GET /api/adjudications` | 待裁定的跨段口径冲突清单 | `?bag_no=` |
| `POST /api/chains/{bag_no}/adjudicate` | 人工裁定：把选中的那一份写回链上，记裁定人、时间与理由 | JSON：`request_id`（必填）、`chosen_side`、`adjudicator`（必填）、`adjudicator_dept`、`reason`（**必填**）；已裁定过返回 409 |
| `GET /api/stages` | 当前生效的环节配置：九环节清单 + 版本号 + 归档版本 + 与制度基线的增减比对 | — |
| `GET /api/sentinels` | **哨兵台账**：每条通道的探针状态 + 正被卡住的袋次清单 | — |
| `GET /api/admissions/rejections` | **准入拒收台账** | `limit`（默认 50）、`emergency_only`、`bag_no`；返回体带 `policy_version` / `capacity` / `emergency_capacity` |
| `GET /api/escalations` | **升级台账**：每条升级开到第几级、发给谁、多久没响应、关没关 | `status`（`open` / `closed`）、`bag_no` |
| `GET /api/notifications` | **告警出站台账**：发了几条、合并了几条、转投备份几条、失败了几条 | `bag_no`；返回体带 `error_codes` |
| `POST /api/escalations/{escalation_id}/respond` | 接收方**响应**：记响应人、响应时刻与结论，**关闭这条升级** | JSON：`responder`（必填）、`response`（**必填**）、`dept`；找不到返回 404、已关闭返回 409 |
| `POST /api/sentinels/probe` | 回报一次通道探针结果：报「不通」→ 置哨兵并切备用；报「通」→ 解除哨兵并重新入队 | JSON：`channel_id`（必填）、`ok`（必填）、`reason`、`kind`；返回带 `affected` / `switched` / `requeued` |
| `GET /api/writeback/pending` | **写回待办台账**：欠着几笔写回、欠了多久、为什么欠、接下来谁管 | `status`（`pending` / `manual` / `failed`）；返回体带 `depth` / `owed_depth` / `oldest_wait_seconds` / `policy` / `error_codes` |
| `GET /api/error-codes` | **全系统错误码总表**（码 + 含义 + 处置建议 + 登记在哪张表） | 返回体带 `codes` / `duplicate_codes` / `problems` |
| `GET /api/summary` | **运行摘要**：最近一份与当前累计，两个口径的六个数一致 | — |
| `GET /metrics` | Prometheus 文本指标：队列深度 / 环节超时率 / 通道失败率 / 回写积压四类，按「当前环节 + 责任科室」分组；另有两族实时通道指标 | —（标签里没有袋号：袋号进标签会把监控采集端打爆） |

---

## 错误与降级（全表）

| 场景 | 表现 | 处理方式 |
|------|------|----------|
| 投递表字节流解不出来（非 UTF-8 / 非 GB18030） | `[E_DECODE]`，带字节位置与原始字节回显 | 直接失败退出（退出码 2），**不跳过继续读**；让现场确认导出编码 |
| 表头认不出（没有一行能对上已知列名） | `[E_DECODE]`，给出行号范围与首行内容 | 失败退出；提示表头需含「袋号 / 输血开始时间 / 知情同意签署时间」等列 |
| 时间不是 ISO 形态（如 `2026/1/3 14:00`） | `E_VALUE_FORMAT`：期望 vs 实得 | 值原样留存，解析值置空，该字段不参与判定，**不静默纠正** |
| 必填项空值（容量 / 配血结果等） | `E_VALUE_EMPTY`，按袋归集 | 链上标「待补」，并在该环节上挂时限 |
| 一行多出字段（值比表头列数多） | `E_ROW_EXTRA_FIELDS`，多余值原样记录 | 保留前 N 列，多余字段进问题清单，不静默丢弃 |
| 有人试图改写或删除已归档的用血记录 | `[E_AUDIT_APPEND_ONLY]`，带记录序号 | **改不动**：调用接口即被拒，数据库层也用触发器挡住 `UPDATE` / `DELETE`；如确需更正，另起新袋次并写明原因 |
| 表缺某栏（如床旁表没有「适应证判断签字」） | `E_COLUMN_ABSENT` | **不算导入失败**：提示该环节需由临床侧系统补 |
| 正式接口不可达（FHIR / 只读视图） | 通道标红 + 失败次数 + 最后成功时间 | 自动降级到床旁文件投递，屏上标「降级中」，恢复后自动回切 |
| 床旁回传通道不可达 | 哨兵标红 | 升级链：护士长 → 输血科 → 医务科，每跳留记录 |
| 血库与床旁两套记录跨在发血时间两侧 | 链停在当前环节，标「待裁定」，`E_ARBITRATION_PENDING` | **不自动取一边**：裁定请求发到该环节责任科室，屏上标黄；裁定（带理由）后写回链上并继续推进 |
| 裁定时来源侧填错 | `E_ARBITRATION_SIDE_INVALID` | 只能选血库侧或床旁侧 |
| 同一条冲突被裁了两次 | `E_ARBITRATION_ALREADY_RESOLVED` | 已裁过的不再改：在裁定记录里查当时的裁定人与理由 |
| 裁定没写理由 | 拒收（接口 422 / 命令行退出码 2） | 只有结论没有理由的裁定事后没法复核，**必须补理由** |
| 在途袋次已达输血科承接上限 | 拒收（接口 429）`E_ADMISSION_CAPACITY_EXCEEDED`，原因里写清**当时的在途数与上限** | **先拒不排**：与输血科确认加急承接，或等在途袋次闭环后再报。拒收同时落台账 |
| 受理台状态库连不上 / 目录不可写 / 路径上是文件不是目录 | 启动自检报「受理台状态库」不通过（`E_CONFIG`） | **拒绝启动**：受理台自己都落不了盘，链状态与事件链全都没有 |
| 取数三条通道此刻都探不通 | 启动自检报「取数形态可达性」不通过（`E_INGEST_DEGRADED`） | **不阻断启动**：有降级路径（切床旁文件投递），受理台要活着才能告诉人「降级中」 |
| 拿着一个错误码来查「什么意思、该找谁」 | `python -m blood_audit.cli error-codes` 或 `GET /api/error-codes` | 总表给出**含义 + 处置建议**；一个码只在一张表里登记（重复即报），文案可改、**码不能改** |
| 急救在途袋次也已达急救额度 | 拒收（接口 429）`E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED` | 立即联系输血科值班岗与医务科协调承接——急救不是无限插队，它有自己的天花板 |
| 有人要查「这条为什么没进来」 | `GET /api/admissions/rejections` 或 `cli admission-rejections` | 台账逐条给出依据、当时在途数与被拒袋号；**只增不改** |
| 裁定的是一条并不存在的冲突 | `E_ARBITRATION_NO_REQUEST` | 确认袋号与环节；已裁定过的冲突不会重复开裁定请求 |
| 回写 EMR 超时 | `E_OUTBOUND_TIMEOUT`，带「出站超时」原因与处置动作 | 入 `pending_writeback` 队列，指数退避重试 |
| 回写 EMR 返回 5xx | `E_OUTBOUND_SERVER_ERROR` | 稍后重试；连续失败转人工并留请求体哈希供对账 |
| 回写 EMR 字段校验没过（4xx） | `E_OUTBOUND_REJECTED`，把对端说了什么带回来 | 按错误里的字段名改报文；同一报文重试没有意义，直接判失败（**不再自动重试**） |
| 写回失败已进待办队列，等着自动重试 | `E_WRITEBACK_QUEUED`，台账里带重试次数、下次重试时间与最后一次错误 | 无需人工干预；退避间隔按 2 的幂次增长，达上限自动转人工 |
| 自动重试次数用尽 | `E_WRITEBACK_MAX_RETRIES`，该条转**人工处理队列**（`manual` 档） | 按最后一次失败原因处置，处理后人工重放 |
| 退避重试成功 | `E_WRITEBACK_RETRY_SUCCEEDED`，这笔欠账销掉 | 无需处置；链可以进已闭环（**已回写才算闭环**） |
| 回写遇到同一幂等键的已有记录（409） | `E_OUTBOUND_DUPLICATE` | 按**已写回**处理：记录已经在对端，不重复写，也不阻断闭环 |
| 机器人被移除 / webhook 非 2xx | `E_OUTBOUND_CHANNEL_REMOVED` | 请信息科把机器人重新拉进群并更新 `WECOM_WEBHOOK` |
| 同一袋同一环在限频窗口内重复告警 | `E_NOTIFY_MERGED`（**不发**，计数 +1） | 无需处置；**发送失败不打开窗口**——失败不会被合并掉 |
| 演练记录混进审核底稿的风险 | 默认**不会发生**：袋号带 `DRILL-` 前缀 + 记录带演练标记 + `source_kind=drill` 三条任一命中即判为演练 | 审核记录、在途统计与受理台总览**默认排除**演练；演练路径若拿到一条**不带演练标记**的链，直接拒写 |
| 告警出站地址没配 | `E_NOTIFY_WEBHOOK_NOT_CONFIGURED` | 按启动自检的提示补齐 `WECOM_WEBHOOK` 后重启；这条告警**没发出去**，但台账与事件链里查得到 |
| 院内消息通道连续失败达阈值（机器人被踢 / 服务 5xx） | `E_NOTIFY_CHANNEL_SENTINEL`，该通道**置哨兵** | 请信息科确认机器人是否被移出群聊；告警已**转投备份通道**（`BLOOD_NOTIFY_BACKUP_WEBHOOK`） |
| 主通道置了哨兵但**没配备份通道** | `E_NOTIFY_BACKUP_NOT_CONFIGURED` | 补 `BLOOD_NOTIFY_BACKUP_WEBHOOK` 指到备用群 |
| 出站被限频（429） | `E_OUTBOUND_RATE_LIMITED` | 退避后重发；同一告警按时间窗合并，不要连发 |
| 出站地址或凭据没配 | `E_OUTBOUND_NOT_CONFIGURED` | 按启动自检的提示补齐环境变量后重启；**不静默跳过** |
| 正式接口拒绝（401 / 403） | `E_FHIR_UNAUTHORIZED` / `E_FHIR_FORBIDDEN`，带目标类型与状态码 | 找信息科接口岗核对令牌与读权限；连续失败按降级规则切床旁投递 |
| 正式接口资源被撤 / 袋已被占用（404 / 409） | `E_FHIR_NOT_FOUND` / `E_FHIR_CONFLICT` | 404 标「资源缺失」；409 判为重复发血并留痕，转输血科人工核对 |
| 正式接口超时 / 连不上 | `E_FHIR_TIMEOUT` / `E_FHIR_UNREACHABLE` | 重试；连续失败按降级规则切床旁投递，屏上标「降级中」 |
| 只读视图连不上 / 账号无权限 | `E_SQL_UNREACHABLE` / `E_SQL_PERMISSION_DENIED` | 核对 `BLOOD_DB_DSN` 与只读授权 |
| 只读视图改了列名 / 数据不是 UTF-8 | `E_SQL_COLUMN_UNKNOWN` / `E_SQL_ENCODING` | 改 `sql_mapping.yaml` 对齐列名；字符集请信息科统一为 UTF-8，受理层不静默转码 |
| 只读视图缺必填列 / 必填列改了类型 | `E_SQL_COLUMN_UNKNOWN` / `E_SQL_COLUMN_TYPE_CHANGED`，点名**缺哪一列、该向谁要** | 缺列按提示改 `sql_mapping.yaml`；**不用默认值蒙混**，该视图不予受理 |
| 投递表缺「袋号」等必需列 / 有多行都像表头 | `E_FILE_COLUMN_MISSING` / `E_FILE_HEADER_AMBIGUOUS` | 补齐缺列后重新投递；表头只留一行字段行 |
| 投递文件还在写（共享盘拷贝中） | `E_INBOX_FILE_UNSTABLE` | **不收**：等文件写完自动受理；连续三轮仍在长大就挂起 |
| 同一批次再投一次（内容没变） | 回执回显「**已接收过**」 | 不重复登记、不产生第二条链；重复次数记在批次台账上 |
| 同一批次号带来内容不同的表 | `E_INBOX_BATCH_CONFLICT` | **不覆盖也不合并**：两份都留着，人工核对后决定以哪一份为准 |
| 投递文件的扩展名不认得（如 `.pdf`） | `E_FILE_UNSUPPORTED_FORMAT` | 导出为 xlsx / csv 后重新投递；文件移进 `rejected/` 并附错误说明 |
| 投递表收到了，但袋子接不进主链 | `E_INBOX_INGEST_FAILED` | 表**不落账**、还留在投递目录里：处理完把文件放回重投即可 |
| 某个科室这个岗位此刻**没有当班人** | `E_ROUTE_NO_ON_DUTY`，屏上标红并注明「下一班是谁、几点来」 | 该环**停在原地**，标红等下一班；连续无人认领走兜底路由。**不自动派给旁岗** |
| 科室压根没排班记录 | `E_DUTY_NO_ON_DUTY`，`cli duty-roster` 单列出来 | 补排班表（`src/blood_audit/routing/duty.yaml`），别让棒悬着 |
| 班次到了边界，在途袋次没人接手 | 交接清单（袋号 / 环节 / 待办 / 接收人工号）落进事件链 | 边界前 15 分钟生成清单、边界后责任方切到下一班 |
| 值班表配置写错（版本缺失、时段写法不对、岗位不认识、通道身份重复） | `E_DUTY_CONFIG_INVALID`，带字段路径与来源坐标 | 核对 `routing/duty.yaml` 的 `version` / `start` / `end` / `role` / `channel_id` 五处；**不静默按默认值继续跑** |
| 这一环到期了还没回传 | `missed.ring` 事件 + 总览那一行标红「已超时」 | 常驻巡检自动判出漏环并报到责任科室；**同一环节只判一次** |
| 这一环**按时做完了**，但做完的时刻晚于时限 | 判「超时完成」，责任方按**当时记在节点上的人**归属 | 上一周做完的环节不让今天当班的人背锅 |
| 超时了但**找不到当班人** | 归属只到科室，注明「当班人未定」 | **不猜人**：补排班表；找不到人也要有人负责——责任到科室仍然成立 |
| 责任人领了活就断线，租约到期没续 | `claim.lease_expired` 事件 + 环节节点写「待认领：责任人失联」 | 常驻巡检自动回收并交兜底路由。**原责任人再写这一环被拒**（`E_LEASE_EXPIRED`） |
| 不是持有人来续租或释放 | `E_LEASE_NOT_HOLDER`，带当前持有人 | 以认领记录为准；确有交接需求走跨班交接或兜底路由 |
| 租约还没到期就想交接 | `E_LEASE_NOT_FOUND`（这条链没有生效的认领） | 先确认这一环有没有人领；没人领时直接走兜底路由重新认领 |
| 这一环没人可派，兜底阶梯上的对象也联系不上 | `E_FALLBACK_TARGET_UNAVAILABLE`，逐跳记明「试了谁、为什么跳到他」 | 按阶梯自动往下跳；**不派给旁岗** |
| 连续两跳无人认领 | `E_FALLBACK_ESCALATED`，事件链记袋号、环节与已试跳数 | 升级到三级升级链第一级（护士长） |
| 兜底阶梯走完仍无人认领 | `E_FALLBACK_NO_TARGET` | 这一环**仍是「待认领」**（不阻塞链），但总览显示「已试 N 跳 · 已等 M」 |
| 兜底配置写错 | `E_FALLBACK_CONFIG_INVALID`，带字段路径与来源坐标 | 核对 `routing/fallback.yaml` 的 `version` / `ladder` / `escalate_after_hops` 三处 |
| 这一环超了时，告警发出去**没人管** | 开一条升级单（第 1 级 护士长） | 到点没人应答**自动升下一级**（输血科 → 医务科），每一跳都留痕 |
| 这一级响应时限到了还没人应答 | 升级单记一条「超时」并升到下一级 | 到最高一级仍没人管 → **转人工处理**，不静默丢弃 |
| 接收方响应了但没写处理结论 | `E_ESCALATION_RESPONSE_REQUIRED`（接口 422 / 退出码 2） | 补写结论再提交 |
| 对已经关闭的升级再响应一次 | `E_ESCALATION_ALREADY_CLOSED`（409） | 闭环的升级不重复响应 |
| 响应了一条并不存在的升级 | `E_ESCALATION_NOT_FOUND`（404） | 核对升级编号；升级单在受理台「升级台账」里可查 |
| 升级链配置写错 | `E_ESCALATION_CONFIG_INVALID`，带字段路径与来源坐标 | 核对 `sentinel/escalation.yaml` 的 `version` / `levels` / `response_minutes` |
| 对账时**回读 EMR 连不上** | `E_RECONCILE_EMR_UNREACHABLE`（`cli reconcile` 退出码 2，本轮**不出差异清单**） | **回读失败不等于对端没有记录**：先排除通道故障再重跑对账 |
| 对账时**对端拒收**（4xx） | `E_RECONCILE_EMR_REJECTED` | 核对 `EMR_BASE_URL`、`EMR_API_TOKEN` 的权限与查询参数写法后重跑 |
| 对账时**回读正文读不懂**（2xx 但内容不对） | `E_RECONCILE_RESPONSE_INVALID` | 核对该记录接口的返回格式；本轮**不把「读不懂」当成「对端一条都没有」** |
| 对账时**没配 EMR 地址或令牌** | `E_RECONCILE_NOT_CONFIGURED` | 按启动自检提示补齐后重跑；没配不是「没有差异」，是**根本没对成** |
| 链已闭环，但 EMR 侧按袋号回读不到记录 | 差异类型 `chain_closed_no_record`，建议动作 **重放写回** | 按留痕里的请求体哈希与幂等键重发**同一份报文**，对端据此判重 |
| 人工重放时找不到这笔写回欠账 | `E_WRITEBACK_NO_PENDING`（退出码 2） | 先查写回台账与链状态表；**别把「不存在」当成「失败了」** |
| EMR 侧有记录，但链还停在输后管理 | 差异类型 `record_but_chain_not_closed`，建议动作 **人工核对** | **系统不替人推进链** |
| 两边都有记录但申请单号 / 科室 / 记录类别 / 配置版本对不上 | 差异类型 `field_mismatch`（**逐个字段各占一行**），建议动作 **标记为不可回写** | 不覆盖对端已有的那份 |
| 导出审核底稿时某条链**没有来源坐标** | 明细表该行的「来源坐标」写「链上记录」、来源行号留空 | **不编一个坐标出来**——编出来的行号会把审核人指到错误的行 |
| 导出时**原始记录带不出** | 明细表的来源坐标不落外部超链接（只留文字坐标） | 用 `--input` 导原始表；**点不动的坐标宁可不给** |
| 底稿里混进了**演练袋次** | 不会出现 | 演练袋次导出**默认排除**；确需演示现场时显式 `--include-drill` |
| 想知道**某条错误码到底什么情况会发生、下一步找谁** | 表里那条码对应哪一条失败路径 | 跑 `python -m blood_audit.cli failure-modes` 出**全量失败路径清单**（`reports/failure-modes.md`）；清单与错误码表**双向对齐**，语义改了没同步会报漂移 |

---

## 九环节配置与院内增减

九环节清单**每院不同、也会变**（院里加了「血液辐照回输确认」，或把「输血中观察」
并进临床输血记录）。这套口径走配置，不写死在代码里。

| 环节 | 责任方类型 | 时限 | 必审 | 允许跳环 | 缺了会怎样 | 来源 |
|------|-----------|------|------|----------|------------|------|
| 用血申请 | 临床医师 | 30 分钟 | 是 | 否 | 用血申请未进链 | 制度环节 |
| 输血治疗知情同意 | 临床医师 | 60 分钟 | 是 | 否 | 缺输血治疗知情同意签署 | 制度环节（人工确认点） |
| 适应证判断 | 临床医师 | 60 分钟 | 是 | 否 | 缺适应证判断医师签字 | 制度环节（人工确认点） |
| 配血 | 配血岗 | 30 分钟 | 是 | 是 | 缺配血记录（跳环须留理由与审批人） | 制度环节 |
| 取血发血 | 配血岗 | 30 分钟 | 是 | 是 | 缺发血记录（跳环须留理由与审批人） | 制度环节 |
| 临床输血 | 床旁护理 | 120 分钟 | 是 | 否 | 缺临床输血记录 | 制度环节 |
| 输血中观察 | 床旁护理 | 240 分钟 | 是 | 否 | 缺输中观察记录 | 制度环节 |
| 输血后管理 | 临床医师 | 480 分钟 | 是 | 否 | 缺输后管理记录 | 制度环节 |
| 临床用血审核 | 医务科 | 1440 分钟 | 是 | 否 | 未经临床用血审核归档 | 制度环节 |

**增环节**：在配置里加一条，标 `origin: hospital-local`（院内配置）与
`basis_status: pending`（依据待补）。没标「院内配置」的，**装载时就被拒**——
不明不白的环节混进审核链，导出审核记录时说不清这一环是制度要求还是院里加的。

**减环节**：在配置的 `removed_stages` 里写**理由 + 审批人**。没有理由的删除
**不予受理**，制度上的必审环节尤其不许悄悄删——「这一环不存在」和「这一环没人做」
在审核底稿上补不回来。

**改配置不影响在途链**：一条袋链从受理到闭环要跨好几个班次。链在**受理时**把
当时生效的版本号快照到自己身上，之后判定一律按那一版走。版本号随每条判定与每次
迁移写进事件链，事后能问出「当时按哪一版口径判的」。

```bash
# 改配置前先把旧版归档（在途链还要靠它判定）
cp src/blood_audit/chain/stages.yaml src/blood_audit/chain/stages_versions/stages-旧版本号.yaml

# 改完升版本号，再查一眼当前口径与院里增减
python3 -m blood_audit.cli stage-config
```
