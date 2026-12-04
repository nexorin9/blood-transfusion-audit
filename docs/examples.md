# 输出样例

本文件是《临床用血审核闭环系统》的**产物样例册**：README 给几个代表性片段，这里给
全部产物的完整样例（终端回显、CSV / JSON、底稿结构、报告）。全部为**真机实跑的脱敏
样例**，患者姓名与住院号已在产出前被脱敏器替换。

## 目录

- [终端回显](#终端回显)
- [判定明细（out/verdicts.csv）](#判定明细-outverdictscsv)
- [袋链明细（out/chain.json）](#袋链明细-outchainjson)
- [准入拒收台账（out/admission-rejections.json）](#准入拒收台账-outadmission-rejectionsjson)
- [院内消息群里的漏环告警](#院内消息群里的漏环告警)
- [哨兵台账（GET /api/sentinels）](#哨兵台账-getapisentinels)
- [写回待办台账（GET /api/writeback/pending）](#写回待办台账-getapiwritebackpending)
- [判定内核对拍（reports/gold-matrix.md）](#判定内核对拍-reportsgold-matrixmd)
- [交班清单（cli duty-roster）](#交班清单-cli-duty-roster)
- [《临床用血审核记录》底稿（xlsx）](#临床用血审核记录底稿xlsx)
- [可打印 HTML 底稿](#可打印-html-底稿)
- [回写一致性对账清单（reports/reconcile-<日期>.csv）](#回写一致性对账清单reportsreconcile-日期csv)
- [失败路径清单（reports/failure-modes.md）](#失败路径清单-reportsfailure-modesmd)
- [规模压测报告（reports/scale-bench.md）](#规模压测报告-reportsscale-benchmd)
- [规模合成队列与数据来源](#规模合成队列与数据来源)

---

## 终端回显

### 受理一张脏床旁表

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

### 硬失败（表打不开）——带字节位置与原始字节回显

不是一句"导入失败"：

```text
$ python -m blood_audit.cli replay --input tests/fixtures/undecodable_delivery.csv
受理失败：[E_DECODE] 投递表字节流解不出来：既不是 UTF-8 也不是 GB18030；字段路径=file.bytes[0:24]；
目标类型=bedside_delivery_table；期望=UTF-8 或 GB18030 文本；实际值='\x81  ÿþ\x81*blood-delivery-he'；
来源=undecodable_delivery.csv
$ echo $?
2
```

### 字段级体检

```text
$ python3 -m blood_audit.cli fieldcheck --input tests/fixtures/bedside_delivery_dirty.csv
受理完成：袋次 10 条 · 判定 9 条 · 问题 24 条
编码：gb18030｜表头：3 行
判定明细：out/verdicts.csv
袋链明细：out/chain.json
```

明细落 `out/fieldcheck.csv`，逐条给「哪一袋 · 哪一环 · 哪一栏 · 缺什么 · 期望什么」。

---

## 判定明细（out/verdicts.csv）

列：`bag_no / verdict / stage / basis_anchor / source_row`

```csv
bag_no,verdict,stage,basis_anchor,source_row
BT-2026-0001,漏环,输血中观察,投递表第 4 行 · 输注速度、患者反应、血压（这一环没有留下可核对的记录）,4
BT-2026-0003,环节顺序颠倒,输血治疗知情同意,投递表第 9 行 · 知情同意签署时间=2026-01-03 11:30，晚于第 9 行 · 输血开始时间=2026-01-03 11:00,9
BT-2026-0008,跳环未留痕,配血,投递表第 18 行 · crossmatch_result（跳过这一环却没有留痕）（链上没有跳过理由与审批人）,18
```

判定明细共 9 条（袋次 10 条里逐环判定，**同一环节只判一次**）：漏环 7 条、环节顺序颠倒 1 条、
跳环未留痕 1 条；另有 1 条拒判（`out/refusals.csv`），拒判理由与依据同样带原文锚点。

---

## 袋链明细（out/chain.json）

```json
{
  "summary": { "source": "tests/fixtures/bedside_delivery_dirty.csv", "encoding": "gb18030",
               "table_title": "输血记录交付单（床旁回传）", "header_lines": 3,
               "missing_columns": ["适应证判断签字", "适应证判断时间"],
               "bags": 10, "verdicts": 9, "refusals": 1, "issues": 24,
               "verdicts_path": "out/verdicts.csv", "refusals_path": "out/refusals.csv",
               "chain_path": "out/chain.json" },
  "chains": [
    { "bag_no": "BT-2026-0005", "bag_no_raw": ["BT-2026-0005", "bt 2026 0005"],
      "source_rows": [12, 13, 14], "source_kind": "file", "degraded": false,
      "fields": { "abo": "A", "rhd": "RhD+", "volume_ml": 400, "crossmatch_result": "相容",
                  "issued_at": "2026-01-03 12:00:00", "procedure_started_at": "2026-01-03 12:40:00",
                  "procedure_ended_at": "2026-01-03 13:20:00",
                  "consent_signed_at": "2026-01-03 11:50:00", "dept": "血液科" },
      "issues": [ { "code": "E_COLUMN_ABSENT", "field_path": "header.适应证判断签字",
                    "message": "这张投递表没有「适应证判断签字」栏，该环节需由临床侧系统补" } ] }
  ]
}
```

---

## 准入拒收台账（out/admission-rejections.json）

```text
准入拒收台账：2 条（口径版本 admission-2026.12.03-1｜当前配置：常规上限 200 条·急救额度 60 条；各条当时的在途数与上限见下）
  2026-12-04 00:52:01｜BT-2026-9004｜骨科｜E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED
    原因：急救在途袋次已达 1 条（急救额度 1 条），本次急救申请先拒收；请立即联系输血科值班岗与医务科协调承接
    依据：院内运营口径：急救在途袋次急救额度 1 条（口径版本 admission-2026.12.03-1，额度由 BLOOD_EMERGENCY_CAPACITY 配置）｜当时在途 2 条（上限 1 条）
  2026-12-04 00:51:57｜BT-2026-9003｜普外科｜E_ADMISSION_CAPACITY_EXCEEDED
    原因：输血科在途袋次已达 2 条（上限 2 条），本次申请先拒收；请与输血科确认加急承接，或等在途袋次闭环后再报——系统不静默排队
    依据：院内运营口径：输血科在途袋次承接上限 2 条（口径版本 admission-2026.12.03-1，上限由 BLOOD_ADMISSION_CAPACITY 配置）｜当时在途 2 条（上限 2 条）
台账明细：out/admission-rejections.json
```

> 上限是**院内运营口径**（输血科按承接能力自己定），不是国家规范条款——台账里如实这么写，
> 不假借规范撑腰。急救豁免的依据才是规范条款（国卫医发〔2018〕8号 十七（二）3）。

---

## 院内消息群里的漏环告警

```text
【临床用血审核】BT-2026-9401 · 用血申请
已到时限（时限 1 分钟）
责任方：普外科·LC-3101
事由：用血申请已到时限未回传（时限 1 分钟，依据 stages-smoke-1min）
受理台：http://127.0.0.1:8080/console/?bag_no=BT-2026-9401
```

> 告警正文里**没有**患者姓名与住院号，末尾带一个点进去就能落到这一袋的受理台链接。
> 同一袋同一环在限频窗口内只发一条；发不出去时失败原因与处置动作写进
> `logs/notify.log` 与 `GET /api/notifications`。

---

## 哨兵台账（GET /api/sentinels）

通道联不联得上、哪些袋次正被卡着：

```json
{
  "threshold": 3,
  "total": 1,
  "sentinel": 1,
  "probes": [
    {
      "channel_id": "CH-LC-02",
      "kind": "责任通道",
      "threshold": 3,
      "failure_count": 3,
      "last_success_at": "",
      "last_failure_at": "2026-12-03 21:47:31",
      "last_error": "临床工作站断网",
      "sentinel": true,
      "triggered_at": "2026-12-03 21:47:31"
    }
  ],
  "affected": { "CH-LC-02": ["BT-2026-8101"] },
  "affected_count": 1,
  "sentinel_channels": ["CH-LC-02"]
}
```

---

## 写回待办台账（GET /api/writeback/pending）

```json
{
  "policy": {"base_seconds": 30, "cap_seconds": 1800, "max_retries": 5, "jitter_ratio": 0.2},
  "depth": 1,
  "manual_depth": 0,
  "failed_depth": 0,
  "owed_depth": 1,
  "oldest_wait_seconds": 96,
  "items": [
    {
      "bag_no": "BT-2026-9501",
      "writeback_type": "输后管理",
      "status": "pending",
      "retry_count": 1,
      "retryable": true,
      "owed": true,
      "stage": "输血后管理",
      "dept": "普外科",
      "request_body_hash": "sha256:1f0c…",
      "first_failed_at": "2026-12-03 23:01:12",
      "last_failed_at": "2026-12-03 23:01:43",
      "next_retry_at": "2026-12-03 23:02:43",
      "last_error": "E_OUTBOUND_SERVER_ERROR",
      "last_reason": "对端服务故障（500）；返回内容：internal server error",
      "last_disposition": "稍后重试；连续失败转人工并保留请求体哈希供对账"
    }
  ]
}
```

> 底栏同一份账也看得见：「写回积压 1 笔 · 最久 1 分钟」。

---

## 判定内核对拍（reports/gold-matrix.md）

```text
$ python -m blood_audit.cli gold-matrix --gold tests/gold/cases.tsv --out-dir reports
对拍完成：72 例 · precision 1.000 / recall 0.978 / 漏环召回 0.971 / 拒判率 0.139
误报 0 条 · 漏判 1 条
矩阵报告：reports/gold-matrix.md
误判明细：reports/misjudged.csv
```

误判逐条落 `reports/misjudged.csv`，含 `case_id / 期望判定 / 实得判定 / 差异规则编号 /
原文锚点`，供人工复核。

---

## 交班清单（cli duty-roster）

```text
$ python -m blood_audit.cli duty-roster --at "2026-12-03 17:20" --input tests/fixtures/bedside_delivery_dirty.csv
值班表 duty-2026.12.03-1（交接窗 15 分钟）｜查询时刻 2026-12-03 17:20:00
  医务科｜医务科｜无人在岗｜当班 —，下一班 常白班 YW-2001 2026-12-04 08:30:00｜交接 — → YW-2001
  普外科｜临床医师｜交班准备中｜当班 LC-3001（白班）｜交接 LC-3001 → LC-3101
  普外科｜床旁护理｜交班准备中｜当班 HL-4001（白班）｜交接 HL-4001 → HL-4101
  血液科｜临床医师｜交班准备中｜当班 XY-5001（白班）｜交接 XY-5001 → XY-5101
  血液科｜床旁护理｜交班准备中｜当班 XY-6001（白班）｜交接 XY-6001 → XY-6101
  输血科｜配血岗｜交班准备中｜当班 SX-1001（白班）｜交接 SX-1001 → SX-1101
跨班交接清单 5 条：
  BT-2026-0002｜输血治疗知情同意｜补齐人工确认点（知情同意签署 / 适应证判断签字）｜LC-3001 → LC-3101
  0010｜输血治疗知情同意｜补齐人工确认点（知情同意签署 / 适应证判断签字）｜LC-3001 → LC-3101
  BT-2026-0001｜输血治疗知情同意｜补齐人工确认点（知情同意签署 / 适应证判断签字）｜XY-5001 → XY-5101
  BT-2026-0005｜输血治疗知情同意｜补齐人工确认点（知情同意签署 / 适应证判断签字）｜XY-5001 → XY-5101
  0008｜输血治疗知情同意｜补齐人工确认点（知情同意签署 / 适应证判断签字）｜XY-5001 → XY-5101
另有 5 条链的科室没有排班记录（停在原地标红，等兜底路由接手）：
  BT-2026-0003｜骨科·临床医师｜输血治疗知情同意｜E_DUTY_NO_ON_DUTY
  0004｜ICU·临床医师｜输血治疗知情同意｜E_DUTY_NO_ON_DUTY
  0006｜急诊科·临床医师｜输血治疗知情同意｜E_DUTY_NO_ON_DUTY
  0007｜肿瘤科·临床医师｜输血治疗知情同意｜E_DUTY_NO_ON_DUTY
  0009｜儿科·临床医师｜输血治疗知情同意｜E_DUTY_NO_ON_DUTY
运行摘要：out/duty-roster.json
```

---

## 《临床用血审核记录》底稿（xlsx）

```text
$ python -m blood_audit.cli export --db-url sqlite:///data/blood_audit.db \
      --out "out/临床用血审核记录.xlsx"
审核记录导出完成：袋次 1 条 · 主表 1 行 · 环节明细 9 行 · 判定与依据 1 行
环节配置版本：stages-2026.12.03-1
审核底稿：out/临床用血审核记录.xlsx
```

三张表的内容长这样（截的是真机实跑的底稿，袋号与标识已脱敏）：

| 表 | 一行是什么 | 这一行上有什么 |
|----|------------|----------------|
| `临床用血审核记录` | **一袋一行** | 袋号、申请单号、申请科室、优先级、脱敏标识、九个环节各起止、闭环状态、系统判定、**给审核人写的结论栏**、判定依据锚点、环节配置版本、来源坐标、导出时间 |
| `环节明细` | **一袋九行** | 环节序号、环节名、责任岗位与科室工号、开始与结束时间、时长、时限、是否超时、环节齐备性、判定、**依据原文锚点**、**来源类型 / 来源坐标 / 来源行号 / 来源字段**、环节配置版本、环节留痕 |
| `判定与依据` | **一条判定一行** | 袋号、判定、**规则编号**、环节、依据原文锚点、来源坐标、说明、拒判理由类别、处置建议 |
| `准入拒收`（有拒收时才有这张） | **一条拒收一行** | 拒收编号、拒收时间、袋号、申请科室、错误码、拒绝原因、**拒收依据**、当时在途数与上限、口径版本 |

环节明细行的实际内容（真机实跑）：

```text
第 1 环 用血申请：2026-03-01 08:00:00 → 2026-03-01 08:00:00｜时限 30 分钟｜超时 否｜责任 普外科·LC-3001
第 6 环 临床输血：2026-03-01 10:20:00 → 2026-03-01 11:50:00｜时限 120 分钟｜超时 否｜责任 普外科·HL-4001
第 9 环 临床用血审核：2026-03-01 14:00:00 → 2026-03-01 14:00:00｜时限 1440 分钟｜超时 否｜责任 医务科·YW-2001
来源坐标：投递表第 42 行
```

> **点得回去**：主表的袋号是超链接（点进去跳到这一袋的九环节明细），明细表的来源坐标
> 也是超链接（点进去打开原始那张投递表，或对应的 FHIR 资源）。底稿上写的
> 「投递表第 42 行 · 输血开始时间」指哪一格，点得回去。
> **演练袋次默认不进底稿**——演练不是真实用血单，要演示现场时显式加 `--include-drill`。

---

## 可打印 HTML 底稿

```text
$ python -m blood_audit.cli export-print --input tests/fixtures/bedside_delivery_dirty.csv \
      --out "out/临床用血审核记录.html"
可打印底稿导出完成：袋次 3 条 · 参与统计 2 条 · 在途挂起（不计）1 条 · 不参与统计 0 条
漏环 3 次（其中急救 0 次）· 留痕 3 条 · 环节配置版本 stages-2026.12.03-1
可打印底稿：out/临床用血审核记录.html
```

底稿分两节：

| 节 | 里面有什么 | 给谁看 |
|----|------------|--------|
| 一、漏环统计 | 漏环次数 / 参与统计链次 / 急救单列 / 在途挂起（不计）；**环节漏环分布**与**超时时长分布**两张纯 CSS 条；按环节、按责任科室两张占比表 | 科主任先看**形状**：这个月漏在哪、算哪个科室头上 |
| 二、审核记录（每袋九环节） | 每袋一节，一节一张时间线表，**恒定九行**（没走到的环节也占一行）；每行带责任方、起止、时限、是否超时、判定与依据 | 审核人逐袋看**个案**：哪一环慢了多少、依据在哪儿 |

**统计口径**（印在底稿第一行，评审时对着看）：只取**已闭环链与已超时链**；在途未超时的
挂起链既不计入漏环，也不计入分母——它还没到判的时候。已作废与演练记录不参与统计。

**统计段只按科室与环节聚合**：不出现袋号，也不出现患者标识。漏环分布是给科主任看的
形状，不是点名册。

> **数与账对得上**：每次统计都往链上事件链写一条 `chain.leak.audited`（只增不改），
> 底稿上印出来的数**可以拿事件链重算一遍**。
> **打印样式与屏幕样式分离**：基础结构 / 屏幕专属 / 打印专属三块 `<style>` 互不掺杂；
> 打印时色块转灰阶、条形靠**长度**区分并直接印次数与占比，复印成黑白也不丢信息；
> A4 纵向分页（`@page size: A4 portrait`），表头逐页重复（`thead { display: table-header-group }`）。

---

## 回写一致性对账清单（reports/reconcile-<日期>.csv）

```csv
bag_no,request_no,requesting_dept,writeback_type,diff_type,diff_label,field_name,field_label,detail,expected,actual,action,action_label,action_note,target_resource_id,checked_at
BT-2026-SMOKE1,BL-2026-SMOKE1,普外科,输后管理,chain_closed_no_record,链已闭环但 EMR 无记录,,,链状态是「已闭环」，但 EMR 侧按袋号回读不到记录——这条临床用血记录在病历里是缺的,链状态=已闭环，EMR 侧应有 1 条记录,EMR 侧回读到 0 条记录,replay_writeback,重放写回,重放写回：按留痕里的请求体哈希与幂等键重发同一份报文，对端据此判重，不会长出第二份,EMR-REC-0001,2026-12-03 23:17:22
```

> 一条差异一行：字段不一致时**每个对不上的字段各占一行**——审核岗要按字段逐条核，
> 不是看一句「这条对不上」。清单里只有袋号与业务字段，**不含患者姓名与住院号**。

---

## 失败路径清单（reports/failure-modes.md）

受理台各条通道出错时，现场先按错误码对号入座，再照处置动作做。这份清单把
**受理三种取数形态 + 出站四条通道**的失败路径收在一处，按通道分组：

```markdown
| 错误码 | 触发条件 | 含义 | 处置动作 |
|---|---|---|---|
| `E_FHIR_UNAUTHORIZED` | FHIR 服务器回 401：令牌缺失、过期或尚未生效 | FHIR 服务器拒绝令牌（401） | 向信息科接口岗核对 FHIR_CLIENT_TOKEN 是否过期或未生效 |
| `E_SQL_COLUMN_UNKNOWN` | 视图列名与列名映射配置对不上（视图改了名或缺了必填列） | 视图列名对不上（视图改名或缺列） | 按提示的列名更新 sql_mapping.yaml，或联系信息科确认视图结构 |
| `E_OUTBOUND_CHANNEL_REMOVED` | 院内消息机器人已被移出群聊（webhook 通道专有） | 院内消息机器人已被移出群聊 | 请信息科把机器人重新拉进群并更新 WECOM_WEBHOOK |
```

> 清单与错误码注册表**双向对齐**：清单里的码必须在册，册上的码必须进清单——
> 语义改了而清单没跟上，`python -m blood_audit.cli failure-modes --check` 退出码 2
> 并逐条列出漂在哪。

---

## 规模压测报告（reports/scale-bench.md）

一条命令量四件事：受理吞吐、并发床旁回传的环节推进延迟、压测期间首屏渲染、并发阶梯
（容量到哪一档越界）。下面是报告里最要紧的几行（脱敏样例，数字取自本机实测）：

```text
$ python3 scripts/bench_scale.py --bags 1000 --concurrency 200 --pg-embedded --procs 4
[A] 受理 1000 袋次（HTTP，并发 16）…
    受理 1000 条 · QPS 229.54 · P95 86.34 ms · 错误 0
[B0] 单进程基线：并发 200 张床旁回传单…
    基线回传 200 次 · P95 331.97 ms · 错误 0
[B] 并发 200 张床旁回传单（并发 200）…
    多进程部署口径：4 个进程各扛 50 路…
    回传 200 次 · 推进 1383 环 · P95 199.97 ms · 错误 0
[C] 压测持续期间真渲染受理台首屏…
    首屏出数 475.44 ms · 表格 100 行 · 可交互 True
[D] 并发阶梯 [25, 50, 100, 200]（容量曲线）…
    并发   25 · P50  72.50 · P95  82.82 · P99  85.22 ms · 错误率 0.0000%
    并发  100 · P50  97.60 · P95 166.54 · P99 186.50 ms · 错误率 0.0000%
    并发  200 · P50 121.14 · P95 321.25 · P99 383.37 ms · 错误率 0.0000%
全部门槛通过：受理台在真实量级下不塌。
```

报告里把**引擎口径**与**部署口径**都写在明面上：同一段代码在 SQLite（开发与测试库）
上 200 路并发回传的 P95 是 909.2 ms——那不是受理台处理不动，是 SQLite 只有一个写者；
生产用 PostgreSQL，按上面的多进程口径部署。单进程与多进程那两个数差的不是业务逻辑，
是**一把 GIL**：受理台是 CPython 服务，单进程里 200 路并发回传的 CPU 开销排成一条队。

---

## 规模合成队列与数据来源

压测与鲁棒性用的规模队列由生成器造（**不是**金标准），同一批袋次写成三种取数形态的
同构文件，读回来逐袋逐字段比对：

```text
$ python scripts/gen_synthetic_cohort.py --bags 1000 --seed 20260101
合成队列已生成：data/synthetic
  袋次条数：1000
  基准时刻：2026-12-03 00:00
  数据来源：builtin-synthetic（降级：False）
  公开来源 fhir-r5-bdp-example：downloaded，记录数 1
  三形态同构自检：通过（袋次 1000，FHIR 1000，视图 1000，投递 1000）
  压力集子集：tests/stress/synthetic（200 条）
```

同 seed 重跑**逐字节一致**（sha256 可当证据）；公开数据拉不到就降级到内置生成器并
在 manifest 记 `degraded=true` 与原因，**不因为断网把整轮跑挂**。

| 数据层 | 谁造的 | 参与判定 |
|--------|--------|----------|
| `tests/gold/` | 人工标注（双人独立 + 主任裁定，72 例） | ✅ 唯一来源 |
| `tests/stress/` | 生成器造（规模队列，只做压力与鲁棒性） | ❌ |
| `tests/fixtures/` | 手写边界样例（脏行、缺列、编码异常） | ❌ |

来源、许可与已知漂移见 [`docs/data-sources.md`](data-sources.md)。
