# 临床用血审核闭环系统

> 输血科把用血申请、血袋与床旁输血记录接进一个常驻受理台：每一袋血在屏上走完申请、审批、配血、发血、输血、观察、输后九个环节，哪一环超了时、断了链、漏了填报，当场报到责任科室；闭环后按袋号导出一份能直接进临床用血审核的全程记录。

本系统解决的是一件很具体的事：**输血全程有没有漏环，现在靠月度汇总翻台账才发现**。
本产品把它压到**当场**：袋次进链 3 秒内在屏上亮起，超时当场报到责任科室，每条判定
都能点回原始记录的那一行、那一栏。

- **形态**：常驻服务 + 实时界面（本机 Web 工作台，SSE 事件到达即刷新）。CLI 只作运维与排障通道；床旁交表走投递目录。
- **判定方式**：确定性规则与环节状态机，**不引入模型**，不出临床合理性结论。
- **制度依据**：国卫医发〔2018〕8号 第十七条（临床用血审核九环节并全程记录，保障信息可追溯）。

## 适用场景 / 目标岗位

| 岗位 | 什么时候用 | 得到什么 |
|------|------------|----------|
| 输血科发血 / 审核岗 | 早交班打开受理台 | 当天全部在途袋次、每袋卡在哪一环、卡了多久 |
| 临床医师 | 发起用血申请、执行输血 | 申请进链即带下一棒责任人与时限，不用自己记下一个该谁 |
| 临床护士 | 床旁输血中观察、输血后管理 | 一屏三字段回传；没填的环节标「待补」并升级到护士长 |
| 医务科质控岗 | 每日巡查未闭环、每月导出审核底稿 | 漏环当场报到责任科室；按袋号一键导出《临床用血审核记录》 |
| 信息科接口岗 | 接口不通、链断了 | 通道标红 + 失败次数与最后成功时间 + 自动降级到文件投递 |

## 能力要点

- **一袋血走九个环节，卡在哪一环当场可见**：每环带责任方（工号 + 科室）与时限，超时即判漏环并归到责任科室，不等月底。
- **漏环判得准，不乱报警**：按时做完的不算漏环；真超了时按环节序号**逐条**报到责任科室（不合并成一条）；**同一环节只判一次**，值班的人不会被告警刷屏。
- **每条判定都能点回原始记录**：依据给到「投递表第几行 · 哪一栏」或「FHIR 资源 id · 字段路径」，审核岗当场翻原始表核对，不用来回问人。
- **床旁表再脏也能受理，脏数据不静默改**：GB18030 生僻字、合并表头、缺列、空值与脏行逐项处理；不合形态的时间原样留存并报错，绝不悄悄把 `2026/1/3` 当成 `2026-01-03` 写进底稿。**闭环才算闭环**：链走到输后管理并**成功回写 EMR** 才置为已闭环，仅在屏上亮过不算。
- **责任方跟班次走，失联不甩锅**：领走一环就签一份租约（时长随环节时限取），到期未续自动回收并交兜底路由（备份人 → 同梯队 → 输血科值班岗），每跳都留痕；没人值班时该环**停在原地标红**，不偷偷派给旁岗。
- **通道挂了就当场标红，修好了不用人记得点一下**：探针连续失败达阈值即置哨兵（标红 + 切备用责任人），探针一通哨兵自动解除、袋次重新入队，红过多久、什么时候好的查得到。
- **满负荷时先拒不排，拒了也说得清为什么**：在途到上限当场拒收，原因写清**当时的在途数与上限**，每次拒收落一条只增不改的台账；**急救插队但有独立额度**，豁免前置审批必须留痕。
- **告警真进院内工作群，没人管就往上找**：告警写清哪一袋、哪一环、归哪个科室、超了多久，末尾带点进去就落到这一袋的链接；开一条升级单（护士长 → 输血科 → 医务科），到点没人应答自动升下一级；同一袋同一环在窗口内只发一条，不刷屏。
- **血库与床旁两套记录对不上，系统不替人选边**：两份说法都留在链上；发血前以血库为准、发血后以床旁为准；**跨在发血时间两侧 → 这一环不推进，标「待裁定」**，裁定（必须写理由）后写回链上继续走。
- **月底导出的底稿能直接交医务科**：一条命令出《临床用血审核记录》（xlsx，主表每袋一行 + 环节明细每袋九行 + 判定与依据逐条列），另出一份**可打印 HTML**（A4 分页、表头重复、黑白可辨，第一节是按环节与科室聚合的漏环统计）；底稿上的环节起止是**记录里的业务时刻**，审核人拿同一份记录能自己复核。
- **「我方说闭环了」和「病历里真躺着这条记录」分开核**：日对账逐袋比对，三类差异分开列并逐条给处置建议；**回读失败 ≠ 对端没有记录**，不会把好端端的记录误报成丢失。写回失败也不丢——进待办队列按 2 的幂次退避重试（4xx 字段校验失败直接判失败），用尽转人工处理队列，欠账落库，**写回没成功之前那条链一直卡在输后管理**。
- **真实量级下不塌**：1000 条在途袋次 + 200 路并发床旁回传实测通过——多进程部署口径下环节推进延迟 P50 / P95 / P99 = 133 / 200 / 226 ms（门槛 300 ms），错误率 0；压测进行中首屏 475 ms 出数、200 行分页生效。

## 快速开始

### 依赖

- Python ≥ 3.10（开发与验证用 3.10 跑通）；受理回放（`replay`）**只用标准库**，常驻受理台与出站回写需要 `requirements.txt` 里的服务侧依赖（FastAPI / uvicorn / SQLAlchemy / httpx / openpyxl 等）。无外网依赖：字体与图标本地打包，不引 CDN；两个**只在开发期用**的可选依赖：`playwright`（采真实界面截图）、`pgserver`（让压测按生产库口径跑）。

### 安装

```bash
cd blood-transfusion-audit
python3 -m venv .venv && source .venv/bin/activate
python3 -m pip install -r requirements.txt
python3 -m pip install -e .
```

> **院内部署（信息科 / 运维）**：照 **`docs/install.md`** 走——从建账号、初始化 PostgreSQL、填凭据到 systemd 开机自启、容器化那条路，逐条给了命令与判据。部署物料在 `deploy/blood-audit.service`、`Dockerfile` 与 `.dockerignore`。

### 配置

凭据一律走**环境变量**，代码里没有硬编码；缺哪个会在启动自检里点名说清该从哪个系统取。

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `FHIR_BASE_URL` / `FHIR_CLIENT_TOKEN` | 无（必填） | 院内 FHIR 服务器与客户端令牌（取数形态 ①） |
| `BLOOD_DB_DSN` / `BLOOD_DB_USER` / `BLOOD_DB_PASSWORD` | 无（必填） | 输血科只读视图库连接串与只读账号（取数形态 ②） |
| `EMR_BASE_URL` / `EMR_API_TOKEN` / `WECOM_WEBHOOK` | 无（必填） | 输后管理与不良反应回写目标 / 院内消息告警通道（出站 ①②）；`BLOOD_REF_SALT` 为脱敏哈希盐，**不得**进版本库 |
| `BLOOD_INGEST_MODE` / `BLOOD_INGEST_FALLBACK` | `fhir` / `file` | 取数首选与兜底形态；首选不可达时自动切过去并标「降级中」 |

```bash
cp src/blood_audit/.env.example .env   # 复制键位模板后按院内实际填写（.env 已被 .gitignore 排除）
python3 -m blood_audit.cli selfcheck   # 填完先跑一次启动自检：缺哪几项、该从哪个系统取
```

> **全部 38 个配置键**（含告警限频、租约、退避、升级链、实时通道背压等）见 [`docs/cli.md`](docs/cli.md#关键配置项全表)。

### 构建与验证

```bash
python3 -m pytest tests/ -q                                          # 1) 跑全量回归
python3 -m blood_audit.cli replay --input tests/fixtures/bedside_delivery_dirty.csv  # 2) 真实形态竖切
ls out/ && grep BT-2026-0003 out/verdicts.csv                       # 3) 核对产物
```

### 主命令速查

```bash
python -m blood_audit.serve                             # 起常驻受理台，浏览器打开即见在途袋次
python -m blood_audit.cli replay --input <投递表路径>    # 回放一张床旁投递表，产出判定与袋链
python -m blood_audit.cli export --db-url sqlite:///data/blood_audit.db --out "out/临床用血审核记录.xlsx"
python -m blood_audit.cli selfcheck                     # 启动自检：凭据、数据库、取数形态、目录可写性
python -m blood_audit.cli reconcile                     # 日对账：我方链状态 vs EMR 侧记录
```

## 命令 / API / 配置说明

### 关键配置项

日常最常改的几项（完整 38 项见 [`docs/cli.md`](docs/cli.md#关键配置项全表)）：

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `BLOOD_ADMISSION_CAPACITY` | `200` | 输血科**常规**在途袋次上限；到上限**先拒收**不静默排队（院内运营口径）。`BLOOD_EMERGENCY_CAPACITY` 是**急救**额度：插队但有独立天花板 |
| `BLOOD_SENTINEL_THRESHOLD` | `3` | 通道探针**连续失败多少次**置哨兵（偶发一次抖动不算故障） |
| `BLOOD_NOTIFY_RATE_LIMIT_SECONDS` | `300` | 告警限频窗口：同一袋号 + 环节在窗口内只发一条；**发送失败不打开窗口** |
| `BLOOD_WRITEBACK_MAX_RETRIES` | `5` | 写回自动重试上限；用尽即**转人工处理队列** |
| `BLOOD_STAGE_CONFIG` / `BLOOD_DUTY_TABLE` / `BLOOD_ESCALATION_CONFIG` | 随包分发 | 环节配置 / 值班表 / 升级链三份版本化口径；**改了要升版本号并归档旧版**（`BLOOD_ALIAS_MAP`、`BLOOD_SSE_BUFFER_SIZE`、`BLOOD_SSE_RESEND_LIMIT`、`BLOOD_WRITEBACK_RETRY_CAP_SECONDS` 等同样可调） |

### CLI 子命令 / 接口端点

| 命令或路径 | 用途 | 关键参数 |
|------------|------|----------|
| `cli replay` / `cli fieldcheck` | 回放投递表产出判定与袋链 / 字段级体检 | `--input`（必填）、`--out-dir` |
| `cli export` / `cli export-print` | 导出《临床用血审核记录》xlsx / 可打印 HTML | `--input` 或 `--db-url`、`--out`、`--include-drill` |
| `cli selfcheck` / `cli summary` / `cli error-codes` / `cli failure-modes` | 启动自检 / 运行摘要（六个数，纯文本可贴群）/ 全系统错误码总表 / 失败路径清单 | `--db-url`、`--out`、`--check` |
| `cli gold-matrix` | 判定内核对拍人工标注集，落混淆矩阵与误判明细 | `--gold`、`--out-dir` |
| `cli fhir-pull` / `cli sql-drift` / `cli inbox-poll` | FHIR 增量拉取 / 视图列结构漂移体检 / 扫投递目录收表 | `--resource-type`、`--dsn`、`--inbox` |
| `cli duty-roster` / `cli stage-config` / `cli admission-rejections` | 查当班人与跨班交接清单 / 查环节配置版本与院内增减 / 查准入拒收台账 | `--at`、`--config`、`--limit` |
| `cli arbitration` / `cli adjudicate` | 查待裁定冲突 / 人工裁定（**理由必填**） | `--bag-no`、`--field`、`--side`、`--by`、`--reason` |
| `cli reconcile` / `cli writeback-replay` / `cli drill` | 回写一致性日对账 / 人工重放一笔写回 / 演练模式跑一遍九环节 | `--reports-dir`、`--bag-no`、`--bags`、`--seed` |
| `POST /api/requests` | 受理一条用血申请，回执带袋号与第一棒责任人 | JSON：`bag_no`（必填）、`request_no`、`requesting_dept`、`emergency` |
| `GET /api/chains` / `GET /api/chains/{bag_no}` | 在途袋次列表（筛选 / 排序 / 分页）/ 单袋九环节时间线 | `status`、`dept`、`remaining_min`、`sort`、`page`、`sentinel` |
| `GET /events` / `GET /events/stream` | 按序号补发事件 / SSE 实时事件流（不重不漏） | `?after=<seq>`、`?limit=<n>` |
| `GET /api/missed` / `sentinels` / `escalations` / `writeback/pending` / `notifications` | 漏环清单 / 哨兵台账 / 升级台账 / 写回待办台账 / 告警出站台账 | `bag_no`、`status`（`pending` / `manual` / `failed`） |
| `GET /healthz` / `metrics` / `api/error-codes` / `api/summary` | 探针 / Prometheus 指标 / 错误码总表 / 运行摘要 | 指标标签里没有袋号（避免打爆采集端） |

### 错误与降级

| 场景 | 表现 | 处理方式 |
|------|------|----------|
| 投递表字节流解不出来（非 UTF-8 / 非 GB18030）/ 时间不是 ISO 形态（如 `2026/1/3 14:00`） | `[E_DECODE]`（带字节位置与原始字节回显）/ `E_VALUE_FORMAT`（期望 vs 实得） | 解码失败直接失败退出（退出码 2），**不跳过继续读**；时间值原样留存、不参与判定，**不静默纠正** |
| 正式接口不可达（FHIR / 只读视图） | 通道标红 + 失败次数 + 最后成功时间 | 自动降级到床旁文件投递，屏上标「降级中」，恢复后自动回切 |
| 血库与床旁两套记录跨在发血时间两侧 | 链停在当前环节，标「待裁定」`E_ARBITRATION_PENDING` | **不自动取一边**：裁定请求发到该环节责任科室，裁定（带理由）后写回链上 |
| 在途袋次已达输血科承接上限 | 拒收（429）`E_ADMISSION_CAPACITY_EXCEEDED`，写清当时在途数与上限 | **先拒不排**；拒收同时落只增不改的台账，事后可查 |
| 回写 EMR 超时 / 5xx / 4xx | `E_OUTBOUND_TIMEOUT` / `E_OUTBOUND_SERVER_ERROR` / `E_OUTBOUND_REJECTED` | 超时与 5xx 进待办队列退避重试（重发**同一份报文**）；4xx 同一报文重试没意义，**直接判失败** |
| 责任人领了活就断线，租约到期没续 | `claim.lease_expired` 事件 + 节点写「待认领：责任人失联」 | 自动回收并交兜底路由；**原责任人再写这一环被拒**（`E_LEASE_EXPIRED`） |
| 某个科室这个岗位此刻**没有当班人** / 对账时**回读 EMR 连不上** | `E_ROUTE_NO_ON_DUTY`（标红并注明「下一班是谁、几点来」）/ `E_RECONCILE_EMR_UNREACHABLE`（退出码 2，本轮**不出差异清单**） | 该环**停在原地**等下一班，**不自动派给旁岗**；对账则是**回读失败 ≠ 对端没有记录**，先排除通道故障再重跑 |

> 全部失败路径（受理三形态 + 出站四通道）见 [`docs/cli.md`](docs/cli.md#错误与降级全表)；现场按错误码查「什么情况、什么意思、下一步谁做什么」用 `python -m blood_audit.cli failure-modes`。

### 对接现有系统

- **入站 3 种真实形态**：① 院内 FHIR R5 正式接口（读 + 写）、② 输血科只读 SQL 视图（读）、③ 床旁 xlsx / CSV 投递目录（读）。三者产出**同一个**袋链结构，有一致性测试。**出站 3 处真实写回**：EMR HTTP POST（输后管理 / 不良反应）、院内消息 webhook（告警）、EMR 审核记录归档。
- **凭据全部来自环境变量**，无硬编码；脱敏替身只出现在测试数据层。文件投递是院内既有做法，也是正式接口不可达时的降级路径，不是"临时方案"。

## 典型场景

### 场景 1：输血科审核岗早交班，扫一眼全院在途

面板：打开受理台，总览表按剩余时限升序，最紧急的袋次在最上面；点开任意一袋，右列给九环节时间线，每环写明责任方与时限，点判定旁的「查看原始记录」直接跳回投递表那一行。筛「状态 + 科室 + 剩余时限」时**地址栏里已经带着这组条件**，把链接发给同事，他打开看到的是同一批。
```bash
curl "http://127.0.0.1:8080/api/chains?status=已超时&dept=普外科&remaining_max=30&sort=remaining"
```

### 场景 2：床旁回传表落进投递目录

面板：护士站把回传表丢进 `data/inbox/`，受理层认编码、认合并表头、认缺列、认脏行，归一成袋链；处理完成的文件归档到 `data/inbox/processed/` 并写回执（条数、袋号、失败数、失败原因）。同一批次重投只登记一次。
```bash
ls data/inbox/ && ls data/inbox/processed/   # 投进来的表 / 已归档 + sidecar 回执
```

### 场景 3：医务科月底导出审核底稿

面板：在受理台里按科室与时限筛完要核的袋次，一条命令导出《临床用血审核记录》（xlsx，主表每袋一行 + 环节明细每袋九行 + 判定与依据逐条列），另出一份可打印 HTML；来源坐标是真超链接，点得回原始投递表。环节起止写的是**记录里的业务时刻**，超时也是按这份底稿上的时刻加时限算的，审核人能自己复核。
```bash
python -m blood_audit.cli export --db-url sqlite:///data/blood_audit.db --out "out/临床用血审核记录.xlsx"
```

### 场景 4：白班下班前把在途袋次交给夜班

面板：17:20 打开受理台，屏上直接标出「交班准备中」，并列出**哪一袋、卡在哪一环、要干什么、交给谁**；17:30 班次边界一到，责任方自动切到夜班的同岗位工号，交接记录与值班表版本一并写进事件链。科室压根没排班（如医务科夜里），该环**停在原地标红**并注明「下一班是谁、几点来」，**不自动派给旁岗**。
```bash
python -m blood_audit.cli duty-roster --at "2026-12-03 17:20" --input tests/fixtures/bedside_delivery_dirty.csv
```

### 场景 5：责任人中途下线，这一环不会挂在死人身上

面板：临床医师领走这一环的同时就签下一份**认领租约**，长度按这一环的时限算；他处理到一半人离开了，续租心跳自然续不上。租约到期没续，常驻巡检把认领**收回来**，事件链记「责任人失联」（前一责任人工号、租约时长、原因都写清楚）。**原来的责任人再想提交这一环会被直接拒**（`E_LEASE_EXPIRED`）——棒已经不在他手上了。
```bash
curl -sS -X POST http://127.0.0.1:8080/api/chains/BT-2026-0912/claim/renew -H "Content-Type: application/json" -d '{"staff_id":"LC-3001"}'
```

### 场景 6：这一环一个都联系不上，审核岗知道该催谁

面板：普外科临床医师的通道接口挂了，这一环**停在原地标红**——系统**不会**偷偷派给旁岗。兜底路由按固定顺序逐跳找（本科室备份人 → 同一梯队其他班次 → 输血科值班岗），每一跳都写一条事件链记录。连着两跳没人认领就**升级到护士长**，总览那一行仍写「待认领」，旁边标着「兜底 3 跳 · 已等 12 分 30 秒 · 已升级」。
```bash
curl -sS "http://127.0.0.1:8080/events?after=0" | python3 -m json.tool | grep -A 6 fallback
```

### 场景 7：这一环超了时，当场报到责任科室

面板：用血申请这一环的时限是 30 分钟，链上节点落定时就把时限定死（`due_at`），**跨班也不重置**。十点三十五分常驻巡检扫到还没回传，**当场判成漏环**：环节、责任科室、当班人、超了多久、时限依据写清，屏上标红，告警进院内消息群。**按时做完的环节不报警**——这条链上真正只欠一环，就只报一环；做完时已超的，责任方按**当时记在节点上的人**归属。
```bash
curl -sS http://127.0.0.1:8080/api/missed | python3 -m json.tool
```

### 场景 8：血库与床旁两套记录对不上，交给责任科室裁

面板：某袋血的「输血开始时间」在两个来源里对不上（血库台账记 08:50、床旁记 10:40，而这袋发血时间是 09:10），**两份说法都留在链上，谁也没覆盖谁**。仲裁层按**发血时间**分界：两边跨在分界两侧，这一环**不推进**，标「待裁定」，裁定请求带着责任科室落进台账。责任科室的医师核完原始记录选了床旁侧（**必须写理由**），裁定结论写回链上，冲突解除、链继续往前走。
```bash
python3 -m blood_audit.cli adjudicate --bag-no BT-2026-8821 --field procedure_started_at --side bedside --by LC-3001 --dept 普外科 --reason "床旁记录有护理签名，血库那一栏是补录的"
```

## 输出样例

产物全表见 [`docs/examples.md`](docs/examples.md)。下面是两个代表性片段（真机实跑的脱敏样例）。

### 判定明细（`out/verdicts.csv`）与终端回显（`cli replay`）

```csv
bag_no,verdict,stage,basis_anchor,source_row
BT-2026-0001,漏环,输血中观察,投递表第 4 行 · 输注速度、患者反应、血压（这一环没有留下可核对的记录）,4
```

```text
$ python -m blood_audit.cli replay --input tests/fixtures/bedside_delivery_dirty.csv
受理完成：袋次 10 条 · 判定 9 条 · 问题 24 条
编码：gb18030｜表头：3 行
判定明细：out/verdicts.csv
袋链明细：out/chain.json

【临床用血审核闭环系统 · 运行摘要】
批次：床旁投递表回放（replay）
受理 10 袋 · 闭环 0 袋 · 漏环 9 环 · 告警 0 条 · 失败 1 条 · 耗时 0.02 秒
受理期问题 24 处（不阻断受理，逐条见产物明细）
```

## 概念 / 实测对照

### 视觉目标

见 [`docs/concepts/visual-target.md`](docs/concepts/visual-target.md)：**像医院纸质交班本的结构**（左列"谁接了、几点、还剩多久"，右列是原文与签字）加上**本产品自己的那一下——每个格子能点回原始报文与签字人**；数据密度参照 Stripe Dashboard 的表格密度，不抄其深色与霓虹。三个状态（起始态 / 首个可用瞬间 / 成形态）与配色、字号阶梯、8px 间距栅格、动效三档都在卡里写死。本环境不具备图像生成能力，**只保留结构化视觉目标卡，不伪造概念图**。

**目标与实测的差距（诚实标注）**：视觉目标卡是**动手前**写的，实测截图是**跑出来**的，两者**必然有差距**——主色由目标卡的临床蓝改为深青绿（更贴输血科纸质交班本的墨色）、字号阶梯多两级、右侧由单一抽屉改为三张常驻卡、左侧筛选多三栏、判定与原文锚点**未并排**（目标卡那条更省一次点击，这是实测暴露出来的真实差距）。布局骨架（总览表占最大视觉权重、九环节时间线、判定旁有原文锚点入口、三态齐备）**与目标卡一致**。**不声称两者完全一致**，也不生成"事后效果图"抹平差距。

### 实测证据

受理台主屏的**真实运行截图**都在 `docs/screenshots/` 下，全部是 Playwright Chromium 在本地 HTTP 上**真跑出来**的——真服务、真接口、真数据，不是设计稿，也不是概念图。采集脚本：`scripts/capture_screenshots.py`（起本地静态服务 + Chromium 真渲染）、`scripts/capture_ui_states.py`（受理台三态与租约回收）、`scripts/capture_print_report.py`（真链 → 真导出 → 真渲染 + A4 PDF）。

![受理台主屏 1440 档：未闭环袋次总览表为唯一主角，右列九环节时间线、原文依据与告警三卡](docs/screenshots/console-live-1440.png)

![受理台主屏 1024 档：窄档按列优先级隐藏，表格与侧栏不塌](docs/screenshots/console-live-1024.png)

![加载态：骨架行 + 「正在取在途袋次：等正式接口与床旁投递表两路取数返回…」](docs/screenshots/console-state-loading.png)

![错态：投递表缺列报 E_FILE_COLUMN_MISSING，给出「补齐缺列」「联系信息科」两个处置办法](docs/screenshots/console-state-error.png)

![可打印底稿屏幕版：第一节漏环统计，第二节每袋一张九环节时间线](docs/screenshots/print-report-screen-1440.png)

## 架构与数据流

```
   ① FHIR R5 正式接口（六类资源）  ② 输血科只读视图（三个视图）  ③ 床旁投递目录（xlsx / csv，GB18030 / 缺列 / 脏行）
             └──────────────┬──────────────┴──────────────┐
       ┌───────────────────────────────────────────────────────┐
       │ M1 受理规范化：统一袋链（脱敏 + 字段级错误）           │
       │ M4 环节状态机：九环节 + 11 状态 + 幂等 + 仲裁 + 时限  │
       │ M3 责任通道：值班表 → 派发 → 认领租约 → 兜底路由       │
       └───────────────────────┬───────────────────────────────┘
                               ▼
       ▼                                                       ▼
┌────────────────────┐                      ┌─────────────────────────┐
│ 受理台（Web + SSE） │                      │ M6 哨兵与升级 / M7 回写  │
│ 在途总览 + 九环节   │                      │ 院内消息 · EMR POST      │
│ 原文依据 + 告警     │                      │ 待办队列退避重试        │
└─────────┬──────────┘                      └────────────┬────────────┘
          ▼                                                ▼
┌────────────────────┐                      ┌─────────────────────────┐
│ M9 审核记录导出     │                      │ M10 金标准对拍          │
│ xlsx + HTML + 统计  │                      │ 混淆矩阵 / 拒判率       │
└────────────────────┘                      └─────────────────────────┘
```

### 关键不变量

- **闭环才算闭环**：两处院内确认点（知情同意签署、适应证判断签字）缺任一即停在待确认，**不自动放行**后续环节；「已回写 EMR」才算闭环。
- **每条判定点得回原始记录**：依据带**来源坐标**（投递表第 N 行 · 字段名 / FHIR 资源 id），导出文件里的锚点是**真超链接**。**写坐标不等于可追溯**——点得回去才算。
- **幂等键**：回传 = 袋号 + 环节序号；发血 = 袋号 + 发血事件号。重复投递只登记一次，同键异内容挂起等人工裁定（**不猜**）。
- **只增不改**：事件链只提供 append，不提供 update / delete；迁移失败时事件不落库，不留半条状态。数据库层也用触发器挡住 `UPDATE` / `DELETE`。
- **失败不静默改数据**：值脏原样留存并报到行与栏；解码失败直接失败退出，不跳过继续读。
- **责任方跟班次走、时限只定一次**：跨窗时棒切到下一班、交接清单落事件链；时限在节点落下那一刻定死，跨班只换责任不重置——否则一个夜班能把所有超时都躲过去。在途链按**受理时快照**的配置版本判定。
- **口径只有一份、漏环按完成时刻判**：状态归类、筛选、排序、分页都在服务端算，界面只透传参数——屏上写着「已超时」时，导出的审核记录里也能找到同一条，**两边对得上账**；完成时刻晚于 `due_at` 才算漏环，**按时做完的不报警**，多环节同时超时按序号逐条判、**不合并**。

## 安全与合规边界

- **不出临床结论、不代签**：只做缺项、时限、顺序与一致性提示并转人工，不输出诊断或治疗建议，不做临床合理性判定（输血适应证是否恰当需临床判断，本产品不碰）；知情同意签署、适应证判断签字两处人工确认点必须由医务人员本人完成，系统不自动签署、不代签。
- **患者信息脱敏、院内闭环**：患者姓名与住院号仅随行透传用于人工核对，不落明细表、不建索引、不进统计口径，导出产物只含袋号与脱敏标识并逐格过脱敏器；只连输血科业务系统 / HIS / FHIR / EMR / 院内消息，不联公网、不引 CDN，凭据只从环境变量读。

## 验收与自检

| 验收项 | 命令 | 期望结果 |
|--------|------|----------|
| 受理层竖切跑通 | `python3 -m blood_audit.cli replay --input tests/fixtures/bedside_delivery_dirty.csv` | 退出码 0，袋次 10 条、判定 9 条、问题 24 条 |
| 判定带原文锚点 / 坏表硬失败 | `grep BT-2026-0003 out/verdicts.csv`；`cli replay --input tests/fixtures/undecodable_delivery.csv` | 前者含 `BT-2026-0003,环节顺序颠倒,输血治疗知情同意` 与 `source_row=9`；后者退出码 2 且错误含字段路径与字节回显 |
| 判定内核对拍人工标注集 | `python3 -m blood_audit.cli gold-matrix --gold tests/gold/cases.tsv --out-dir reports` | precision ≥ 0.90、recall ≥ 0.85、漏环召回率 ≥ 0.95、误报 0 条；报告落 `reports/gold-matrix.md` |
| 常驻受理台可用 | `python -m blood_audit.serve` 后 `curl /healthz` | 返回 200；`POST /api/requests` 回执带袋号，`GET /events?after=0` 按序号读回事件 |
| 审核记录导出与可打印底稿 | `python -m blood_audit.cli export --input tests/fixtures/bedside_delivery_dirty.csv --out "out/临床用血审核记录.xlsx"`；`python3 -m pytest tests/test_m9_print_report.py -q` | 主表行数 = 输入袋次数、明细表每袋九行、每条依据带来源坐标且袋号与来源坐标是**真超链接**，导出物字节扫描无患者姓名与住院号；打印版每袋恒定九行时间线、统计与**事件链独立重算**逐项一致、统计段无袋号无患者标识 |
| 跨段口径仲裁与裁定 | `python3 -m pytest tests/test_m4_arbitration_adjudication.py -q` | 发血前取血库、发血后取床旁、跨界冲突挂起（链不推进）、裁定后解除；重复裁定与无理由裁定均被拒 |
| 写回欠账不丢 | `python3 -m pytest tests/test_m7_pending_queue.py -q` | 5xx 进队列按退避重试并销账、4xx 直接判失败不重试、重试用尽转人工、队列深度与最老等待时长进指标、重启后欠账读回 |
| 失联哨兵与告警出站 | `python3 -m pytest tests/test_m6_sentinel_probe.py tests/test_m6_notify.py -q` | 哨兵置起即标红、探针恢复后解除并重新入队；告警窗口内只发一条、发送失败不打开窗口、连续失败置哨兵并转投备份 |
| 规模压测与端到端回归 | `python3 scripts/bench_scale.py --bags 1000 --concurrency 200 --pg-embedded --procs 4`；`bash scripts/run_e2e.sh` | 压测报告给出 P50 / P95 / P99 与错误率、压测期间首屏 475 ms 出数；回归结论「通过 10 条 · 失败 0 条」，报告落 `reports/` |
| 部署物料与令牌纪律 | `python3 -m pytest tests/test_deploy_artifacts.py -q`；`python3 scripts/check_tokens.py` | systemd 单元非 root + 环境文件 + 优雅停机 + 沙箱加固、镜像无密钥、`.env.example` 与源码键位一一对应；组件层裸色值 0 处、px 字号 0 处 |
| 发布前一条命令验收 | `bash scripts/verify_release.sh` | 退出码 0：装依赖 → 全量回归 → 起常驻受理台验五个端点 → 竖切跑出判定与袋链 → 仓库树无 `__pycache__` / `*.pyc` / `*.log` 残留；运行期产物全落系统临时目录，**不污染仓库** |

## 项目结构

```
blood-transfusion-audit/
├── README.md                     # 本文件：产品说明（安装 → 配置 → 使用 → 验证）
├── docs/
│   ├── cli.md                    # 命令 / 端点 / 配置键 / 错误码 全表（运维与对接手册）
│   ├── examples.md               # 产物样例册：终端回显 / CSV / JSON / 底稿 / 报告
│   ├── DESIGN.md                 # 设计系统：令牌表 / 栅格 / 七态 / 降级约定
│   ├── data-sources.md           # 数据来源与许可：三层数据分工 / 公开来源 / 已知漂移
│   ├── install.md                # 院内安装：建账号 / 建库 / 填凭据 / 开机自启 / 排障
│   ├── concepts/visual-target.md # 视觉目标卡：三个状态 + 视觉语言 + 可达约束
│   └── screenshots/              # 真实运行截图（Chromium 真渲染，非设计稿）
├── src/blood_audit/
│   ├── cli.py / serve.py         # 运维通道与常驻受理台（HTTP + SSE）
│   ├── models.py / config.py     # 统一袋链 / 11 状态 / 脱敏白名单；凭据位与启动自检
│   ├── console_query.py          # 总览查询口径：状态归类 + 筛选 + 排序 + 分页
│   ├── outbound.py / wiring.py   # 出站通用层（真发 HTTP + 失败分类）与接线层（哨兵 / 写回 / 闭环）
│   ├── ingest/                   # M2 取数三 adapter + 字段级校验 + 脱敏 + 目录监听
│   ├── chain/                    # M4 状态机：环节配置 / 迁移 / 幂等 / 仲裁 / 时限与漏环
│   ├── routing/                  # M3 责任方：注册表 / 值班与交接 / 派发 / 租约 / 兜底阶梯
│   ├── sentinel/                 # M6 探针与哨兵 / 三级升级链 / 告警出站
│   ├── writeback/                # M7 EMR 写回客户端 / 待办退避队列 / 一致性对账
│   ├── audit/                    # M9 审计链 / 错误码总表 / 失败路径清单 / 底稿 / 漏环统计 / 金标准对拍
│   ├── drill/                    # M8 替身责任通道 / 前置准入闸门与急救队列 / 演练入口
│   ├── stream/                   # M5 事件语义与落库 / SSE 总线（分组不合并、顺序交付）
│   ├── web/                      # 受理台前端：index.html + app.js + styles.css + Lucide 雪碧图
│   └── synth/                    # 规模队列生成器：确定性生成 + 三形态投影 + 公开数据探测
├── scripts/                      # 真渲染截图 / 冒烟 / 压测 / 端到端回归 / 规模队列生成 / 发布前验收
├── tests/
│   ├── gold/cases.tsv            # 人工标注金标准（72 例，负样本 ≥50%）
│   ├── stress/                   # 压力集（生成器造，不参与判定）
│   ├── fixtures/                 # 边界样例：脏行 / 缺列 / 编码异常 / 三形态同构
│   └── test_*.py                 # 按模块分文件的回归用例
├── reports/                      # 已入库的证据：gold-matrix.md（对拍矩阵）/ misjudged.csv（误判明细）/ scale-bench.md（压测）/ e2e-run.md（端到端回归）/ failure-modes.md（失败路径清单）/ reconcile-*.csv（日对账）
├── out/                          # 运行期产物（`.gitignore` 排除，跑一次就重生成）：verdicts.csv / chain.json / 审核底稿 xlsx 与 html
├── tokens.css                    # 设计令牌唯一真源（色彩 / 字号 / 间距 / 动效 / 布局）
└── deploy/blood-audit.service（systemd 单元：非 root / 环境文件 / 优雅停机 / 沙箱加固）· Dockerfile · .dockerignore · pyproject.toml · requirements.txt · .env.example · .gitignore · qrcode.jpg
```

## License

MIT

---

## 关注我们

欢迎扫码关注公众号，获取项目更新与交流加群：

![关注我们](qrcode.jpg)