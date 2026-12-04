# 失败路径清单 · 受理台出错了该怎么办

> 这一张表把受理台各条通道的失败路径收在一处：左边是**错误码**，中间是**什么情况下会遇上**、**这条码什么意思**，右边是**下一步谁做什么**。现场遇到报错，先按错误码对到表里，再照处置动作做。

清单共 **76 条**，覆盖 11 条通道与取数形态；与错误码注册表的对齐状态：**一致**。

错误码**只登记在原模块**（受理层、出站层、写回层各一张表），本清单只引用——码与处置动作以注册表为准，本表是现场查用视图。

## 1. 按通道速查

| 通道 / 取数形态 | 条数 | 错误码 |
|---|---|---|
| 受理层通用与形态切换 | 4 | `E_INGEST`、`E_DECODE`、`E_INGEST_DEGRADED`、`E_INGEST_MODE_UNKNOWN` |
| ① 正式接口 FHIR | 12 | `E_FHIR_UNAUTHORIZED`、`E_FHIR_FORBIDDEN`、`E_FHIR_NOT_FOUND`、`E_FHIR_CONFLICT`、`E_FHIR_TIMEOUT`、`E_FHIR_UNREACHABLE`、`E_FHIR_SERVER_ERROR`、`E_FHIR_REJECTED`、`E_FHIR_MALFORMED`、`E_FHIR_PROPERTY_MISSING`、`E_ISBT_UNRECOGNIZED`、`E_FHIR_UNBAGGED` |
| ② 只读视图 SQL | 8 | `E_SQL_UNREACHABLE`、`E_SQL_PERMISSION_DENIED`、`E_SQL_COLUMN_UNKNOWN`、`E_SQL_COLUMN_TYPE_CHANGED`、`E_SQL_SCHEMA_DRIFT`、`E_SQL_VIEW_MISSING`、`E_SQL_ENCODING`、`E_SQL_NOT_READONLY` |
| ③ 床旁文件投递 | 7 | `E_FILE_COLUMN_MISSING`、`E_FILE_HEADER_AMBIGUOUS`、`E_FILE_UNSUPPORTED_FORMAT`、`E_FILE_INBOX_UNAVAILABLE`、`E_INBOX_BATCH_CONFLICT`、`E_INBOX_FILE_UNSTABLE`、`E_INBOX_INGEST_FAILED` |
| 字段级必填校验 | 5 | `E_FIELD_COLUMN_ABSENT`、`E_FIELD_TYPE_MISMATCH`、`E_FIELD_VALUE_EMPTY`、`E_FIELD_UNIT_MISSING`、`E_FIELD_REQUIRED_MISSING` |
| 受理台服务层 | 9 | `E_CHAIN_EXISTS`、`E_SERVICE`、`E_INTERNAL`、`E_CHAIN_NOT_FOUND`、`E_REQUEST_INVALID`、`E_EVENT_RANGE_INVALID`、`E_QUERY_INVALID`、`E_ADMISSION_CAPACITY_EXCEEDED`、`E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED` |
| 出站通用层（EMR / 院内消息） | 9 | `E_OUTBOUND_TIMEOUT`、`E_OUTBOUND_UNREACHABLE`、`E_OUTBOUND_SERVER_ERROR`、`E_OUTBOUND_REJECTED`、`E_OUTBOUND_DUPLICATE`、`E_OUTBOUND_RATE_LIMITED`、`E_OUTBOUND_CHANNEL_REMOVED`、`E_OUTBOUND_UNKNOWN`、`E_OUTBOUND_NOT_CONFIGURED` |
| EMR 写回报文层 | 9 | `E_WRITEBACK_FIELD_MISSING`、`E_WRITEBACK_FIELD_TYPE`、`E_WRITEBACK_SCOPE_VIOLATION`、`E_WRITEBACK_TYPE_UNKNOWN`、`E_WRITEBACK_PENDING`、`E_WRITEBACK_NOT_CONFIGURED`、`E_WRITEBACK_CREDENTIAL_INVALID`、`E_WRITEBACK_RESPONSE_INVALID`、`E_WRITEBACK_NO_PENDING` |
| 写回待办队列 | 4 | `E_WRITEBACK_QUEUED`、`E_WRITEBACK_NOT_RETRYABLE`、`E_WRITEBACK_MAX_RETRIES`、`E_WRITEBACK_RETRY_SUCCEEDED` |
| 写回对账通道 | 4 | `E_RECONCILE_NOT_CONFIGURED`、`E_RECONCILE_EMR_UNREACHABLE`、`E_RECONCILE_EMR_REJECTED`、`E_RECONCILE_RESPONSE_INVALID` |
| 院内消息告警通道 | 5 | `E_NOTIFY_MERGED`、`E_NOTIFY_WEBHOOK_NOT_CONFIGURED`、`E_NOTIFY_BACKUP_NOT_CONFIGURED`、`E_NOTIFY_CHANNEL_SENTINEL`、`E_NOTIFY_SEND_FAILED` |

## 2. 逐条明细

### 受理层通用与形态切换

| 错误码 | 触发条件 | 含义 | 处置动作 |
|---|---|---|---|
| `E_INGEST` | 受理层抛出的错误还没归入具体类别（兜底码，不该常态化出现） | 受理失败（未归类） | 把错误原文与来源坐标交给信息科接口岗定位 |
| `E_DECODE` | 文件字节流按 UTF-8 与 GB18030 都解不出来，或工作簿结构认不出 | 字节流或表结构解不出来 | 确认文件是 UTF-8 或 GB18030 文本、表头行是否被改动 |
| `E_INGEST_DEGRADED` | 正式接口不可达，已按降级规则切到床旁文件投递 | 正式接口不可达，已降级到床旁文件投递 | 看降级原因；恢复后会自动回切，无需人工干预 |
| `E_INGEST_MODE_UNKNOWN` | 配置的取数形态不认识（BLOOD_INGEST_MODE / BLOOD_INGEST_FALLBACK 取值错） | 配置的取数形态不认识 | 核对 BLOOD_INGEST_MODE / BLOOD_INGEST_FALLBACK 的取值 |

### ① 正式接口 FHIR

| 错误码 | 触发条件 | 含义 | 处置动作 |
|---|---|---|---|
| `E_FHIR_UNAUTHORIZED` | FHIR 服务器回 401：令牌缺失、过期或尚未生效 | FHIR 服务器拒绝令牌（401） | 向信息科接口岗核对 FHIR_CLIENT_TOKEN 是否过期或未生效 |
| `E_FHIR_FORBIDDEN` | FHIR 服务器回 403：令牌有效，但没有该资源类型的读权限 | 令牌有效但无该资源类型的读权限（403） | 向信息科接口岗申请该资源的读权限；临时可降级到只读视图或床旁投递 |
| `E_FHIR_NOT_FOUND` | FHIR 服务器回 404：资源不存在，或已被撤回 | 资源不存在或已被撤回（404） | 确认资源是否被作废；撤回的资源在链上标「资源缺失」 |
| `E_FHIR_CONFLICT` | FHIR 服务器回 409：该袋次已被占用（同一袋二次发血） | 袋已被占用（409），疑似重复发血 | 按重复发血留痕并转输血科人工核对，不当作普通错误吞掉 |
| `E_FHIR_TIMEOUT` | 拉 FHIR 超过配置的超时时限（连接或读取都没回来） | FHIR 服务器超时 | 重试；连续超时按降级规则切到床旁文件投递 |
| `E_FHIR_UNREACHABLE` | FHIR 服务器连不上：地址不通、服务没起或网络策略拦了 | FHIR 服务器连不上 | 检查院内网络与地址；连续失败按降级规则切到床旁文件投递 |
| `E_FHIR_SERVER_ERROR` | FHIR 服务器回 5xx（服务端故障） | FHIR 服务器返回 5xx | 稍后重试；连续失败按降级规则切到床旁文件投递 |
| `E_FHIR_REJECTED` | FHIR 返回的资源被对端拒绝（返回体不是本轮能受理的资源） | FHIR 资源被对端拒绝（返回体不是本轮能受理的资源） | 核对资源类型与必填字段；被拒的资源不落库，失败清单可重放 |
| `E_FHIR_MALFORMED` | FHIR 回的正文不是合法 JSON，或不是 Bundle（常见于网关错误页） | FHIR 报文不是合法 JSON 或不是 Bundle | 确认服务器返回的是 FHIR 资源而不是网关错误页 |
| `E_FHIR_PROPERTY_MISSING` | 血袋资源里没有 ABO / RhD 属性（缺属性的袋次不得进相容性比对） | 血袋资源缺少 ABO / RhD 属性 | 补齐血袋属性；缺属性的袋次不得进入相容性比对 |
| `E_ISBT_UNRECOGNIZED` | 血袋产品编码不是可识别的 ISBT 128 形态（本轮只提示，不判定） | 产品编码不是可识别的 ISBT 128 形态 | 核对血库产品编码口径；本轮只提示不判定 |
| `E_FHIR_UNBAGGED` | FHIR 资源里找不到 bag-no 扩展，归不到具体袋次（挂起等人裁定） | FHIR 资源归不到具体袋次 | 补 bag-no 扩展或修正引用；资源挂起等人裁定，不静默丢弃 |

### ② 只读视图 SQL

| 错误码 | 触发条件 | 含义 | 处置动作 |
|---|---|---|---|
| `E_SQL_UNREACHABLE` | 只读视图库连不上：地址、网络或库本身不存在 | 只读视图连不上（地址、网络或库不存在） | 核对 BLOOD_DB_DSN 与网络策略；连续失败按降级规则切到床旁文件投递 |
| `E_SQL_PERMISSION_DENIED` | 只读账号被拒：认证失败或未授权该视图 | 只读账号无权限（认证失败或未授权） | 向信息科数据库管理员申请该视图的只读授权 |
| `E_SQL_COLUMN_UNKNOWN` | 视图列名与列名映射配置对不上（视图改了名或缺了必填列） | 视图列名对不上（视图改名或缺列） | 按提示的列名更新 sql_mapping.yaml，或联系信息科确认视图结构 |
| `E_SQL_COLUMN_TYPE_CHANGED` | 视图列的类型与列名映射配置声明的不一致 | 视图列的类型与列名映射配置不符 | 按提示的列名与类型更新 sql_mapping.yaml；改配置前该列的值不参与判定 |
| `E_SQL_SCHEMA_DRIFT` | 探列结果与列名映射配置整体漂移：新增列、缺失列、类型变化并存 | 视图结构与列名映射配置漂移（结构化漂移清单已附） | 按漂移清单逐条处理：缺必填列先向该视图的责任人确认 |
| `E_SQL_VIEW_MISSING` | 列名映射配置里那个视图在库里根本不存在 | 视图不存在 | 向信息科数据库管理员确认视图名与授权 |
| `E_SQL_ENCODING` | 视图返回的数据不是 UTF-8（字符集没统一） | 视图返回的数据不是 UTF-8 | 让信息科把视图列的字符集统一为 UTF-8；不要在受理层静默转码 |
| `E_SQL_NOT_READONLY` | 取数通道尝试执行 SELECT 以外的语句（写语句在执行前就被挡下） | 试图执行非只读语句 | 受理层只允许 SELECT；请改用只读视图 |

### ③ 床旁文件投递

| 错误码 | 触发条件 | 含义 | 处置动作 |
|---|---|---|---|
| `E_FILE_COLUMN_MISSING` | 投递表缺少必需列（至少要有「袋号」栏） | 投递表缺少必需列 | 补齐缺列后重新投递；缺哪一列在错误里点名 |
| `E_FILE_HEADER_AMBIGUOUS` | 表里有两行以上都像字段行，认不准该取哪一行 | 表里有多行都像字段行，无法确定取哪一行 | 保留一行表头，或把分组的字段行合并成一行 |
| `E_FILE_UNSUPPORTED_FORMAT` | 投递文件不是 xlsx / csv（扩展名不认识） | 不是受支持的投递格式 | 导出为 xlsx 或 csv 后重新投递 |
| `E_FILE_INBOX_UNAVAILABLE` | 床旁投递目录不存在或不可写 | 床旁投递目录不存在或不可写 | 请信息科开通投递目录的写权限，或改用只读视图取数 |
| `E_INBOX_BATCH_CONFLICT` | 同一批次号带来的表内容与上次收的不一样（两份表都留挂起等人核对） | 同一批次号带来的表内容与上次收的不一样 | 两份表都留在挂起目录，请人工核对后决定以哪一份为准 |
| `E_INBOX_FILE_UNSTABLE` | 投递文件还在写入中：连续几轮扫描大小都在变 | 投递文件还在写入中（多轮扫描大小都在变） | 确认床旁拷贝是否卡住；文件稳定后自动受理，或人工移回投递目录 |
| `E_INBOX_INGEST_FAILED` | 投递表收到了，但袋子接不进主链 | 投递表收到了，但袋子接不进主链 | 看错误说明里的原因；处理完把文件放回投递目录重投即可 |

### 字段级必填校验

| 错误码 | 触发条件 | 含义 | 处置动作 |
|---|---|---|---|
| `E_FIELD_COLUMN_ABSENT` | 这一来源根本没有这一栏：这一环不由本来源作证（床旁表本就不带） | 该来源没有这一列（这一环不由本来源作证） | 确认这一栏该由哪个系统提供；床旁表本就不带某些栏时不算填错 |
| `E_FIELD_TYPE_MISMATCH` | 字段值形态与字段规格不符：时间写法、数值或布尔不对 | 字段值与期望形态不符（时间写法 / 数值 / 布尔） | 按提示的期望形态改这一格；受理层不静默纠正 |
| `E_FIELD_VALUE_EMPTY` | 必填字段这一格是空的 | 必填字段这一格是空的 | 补填这一格；补不了就走跳环留痕（理由 + 审批人） |
| `E_FIELD_UNIT_MISSING` | 带单位的字段没标明单位（ml 与 L 混着填的来源） | 带单位的字段没标明单位 | 在栏名或取值里写清单位（如 ml），别让 ml 与 L 混着填 |
| `E_FIELD_REQUIRED_MISSING` | 某一环节的必填项没齐（按环节归集成一条，不逐字段刷屏） | 某一环节的必填项没齐（按环节归集，不逐字段刷屏） | 按提示的环节与字段清单补齐；属该环责任科室的事 |

### 受理台服务层

| 错误码 | 触发条件 | 含义 | 处置动作 |
|---|---|---|---|
| `E_CHAIN_EXISTS` | 同一袋号已经在链上：本次是重复受理 | 该袋次已在链上 | 核对袋号是否重复；若为同一申请的续报，请按幂等键走重复回传口径 |
| `E_SERVICE` | 受理台服务层抛出的错误还没归入具体类别（兜底码） | 受理台服务层错误（未归类） | 把请求 id 与错误原文交给信息科接口岗定位 |
| `E_INTERNAL` | 受理台内部未预期的异常（回给浏览器的是脱敏后的一句话，不带堆栈） | 受理台内部未预期的异常 | 按请求 id 在结构化日志里定位那一条；本产品不回堆栈、不回原始报文 |
| `E_CHAIN_NOT_FOUND` | 按袋号查不到这条链（尚未进链，或已从在途列表移出） | 找不到该袋次 | 确认袋号；该袋次可能尚未进链或已从在途列表移出 |
| `E_REQUEST_INVALID` | 请求体不合法：缺袋号，或字段类型不对 | 请求体不合法 | 按报错里的字段路径补齐；缺袋号无法进链 |
| `E_EVENT_RANGE_INVALID` | 补发事件的起点不合法：after 不是不小于 0 的整数 | 补发起点不合法 | after 只能是不小于 0 的整数 |
| `E_QUERY_INVALID` | 总览表查询参数不合法：状态值、排序方式、页码或每页条数 | 总览表查询参数不合法（状态值、排序方式、页码或每页条数） | 按报错里的字段路径改参数；状态与排序取值见总览表筛选下拉 |
| `E_ADMISSION_CAPACITY_EXCEEDED` | 在途袋次已达输血科承接上限，本次申请先拒收（不静默排队） | 在途袋次已达输血科承接上限，本次申请先拒收 | 与输血科确认加急承接，或等在途袋次闭环后再报；系统不静默排队 |
| `E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED` | 急救在途袋次已达急救额度上限 | 急救在途袋次已达急救额度上限 | 立即联系输血科值班岗与医务科协调承接 |

### 出站通用层（EMR / 院内消息）

| 错误码 | 触发条件 | 含义 | 处置动作 |
|---|---|---|---|
| `E_OUTBOUND_TIMEOUT` | 出站请求超过时限：连接超时或读取超时 | 出站超时（连接或读取超时） | 先重试一次；连续超时转人工并查对端服务状态 |
| `E_OUTBOUND_UNREACHABLE` | 出站连不上：地址不通、服务未起或网络不通 | 出站连不上（地址不通、服务未起或网络不通） | 核对地址与院内网络策略；确认服务在跑再重试 |
| `E_OUTBOUND_SERVER_ERROR` | 对端返回 5xx（服务端故障） | 对端返回 5xx（服务端故障） | 稍后重试；连续失败转人工并保留请求体哈希供对账 |
| `E_OUTBOUND_REJECTED` | 对端返回 4xx：报文本身不合法，重试没有意义 | 对端返回 4xx（字段校验失败，请求本身不合法） | 按错误里的字段名改报文；同一报文重试没有意义 |
| `E_OUTBOUND_DUPLICATE` | 幂等键重复：对端已存在同键记录（按已写回处理，不阻断闭环） | 幂等键重复，对端已存在同键记录 | 按已写回处理；核对目标记录 id 后再决定是否补写 |
| `E_OUTBOUND_RATE_LIMITED` | 对端回 429：请求过快被限频 | 被限频（429），请求过快 | 退避后重发；同一告警按时间窗合并，不要连发；连续限频转人工查通道 |
| `E_OUTBOUND_CHANNEL_REMOVED` | 院内消息机器人已被移出群聊（webhook 通道专有） | 院内消息机器人已被移出群聊 | 请信息科把机器人重新拉进群并更新 WECOM_WEBHOOK |
| `E_OUTBOUND_UNKNOWN` | 出站失败但没能归到具体分类（失败报告本身缺失） | 出站失败但没能归到具体分类（失败报告本身缺失） | 查同一批次的结构化日志里的失败原文；补齐失败报告后重发，不要把这类失败当成成功 |
| `E_OUTBOUND_NOT_CONFIGURED` | 出站地址或凭据未配置 | 出站地址或凭据未配置 | 按启动自检的提示补齐环境变量后重启 |

### EMR 写回报文层

| 错误码 | 触发条件 | 含义 | 处置动作 |
|---|---|---|---|
| `E_WRITEBACK_FIELD_MISSING` | 写回报文缺必填字段（按字段规范逐项核对） | 写回报文缺必填字段（按字段规范逐项核对） | 按报文里点名的字段补齐源头记录后重发；同一报文重试没有意义 |
| `E_WRITEBACK_FIELD_TYPE` | 写回报文某个字段的形态与字段规范不符 | 写回报文某个字段的形态与字段规范不符 | 按报文里回显的期望形态修正源头数据；不要靠重试掩盖 |
| `E_WRITEBACK_SCOPE_VIOLATION` | 写回内容越界：出现诊断或治疗建议，或混入患者标识 | 写回内容越界：出现了诊断/治疗建议或患者标识 | 去掉越界字段再发；本产品只写业务记录与结论 |
| `E_WRITEBACK_TYPE_UNKNOWN` | 写回类型不认识：既不是输后管理也不是不良反应 | 写回类型不认识（既不是输后管理也不是不良反应） | 按字段规范登记新的写回类型后再发 |
| `E_WRITEBACK_PENDING` | 这一笔写回还欠着（在待办队列里，等退避到点重发） | 这一笔写回还欠着（在待办队列里，等退避到点重发） | 查受理台「写回积压」栏；欠着的写回没销账前，链不算闭环 |
| `E_WRITEBACK_NOT_CONFIGURED` | EMR 写回地址或令牌未配置 | EMR 写回地址或令牌未配置 | 按启动自检提示补齐 EMR_BASE_URL / EMR_API_TOKEN 后重启 |
| `E_WRITEBACK_CREDENTIAL_INVALID` | EMR 写回令牌含非 ASCII 字符，放不进 HTTP 请求头 | EMR 写回令牌含非 ASCII 字符，放不进 HTTP 请求头 | 换成 ASCII 令牌（院内接口令牌本来就该是 ASCII）；换之前写回不算成功 |
| `E_WRITEBACK_RESPONSE_INVALID` | 回读对端记录时对端回了 2xx，但正文不是可认的记录列表 | 回读对端记录时，对端回了 2xx，但正文不是可认的记录列表 | 核对该记录接口的返回格式；本轮不把「读不懂」当成「对端没有记录」 |
| `E_WRITEBACK_NO_PENDING` | 人工重放时找不到这笔写回欠账（已写回成功，或还没到写回的时候） | 人工重放时找不到这笔写回欠账（已写回成功，或这条链还没到写回的时候） | 先查写回台账与待办清单确认这笔欠账在不在；别把「不存在」当成「失败了」 |

### 写回待办队列

| 错误码 | 触发条件 | 含义 | 处置动作 |
|---|---|---|---|
| `E_WRITEBACK_QUEUED` | 写回失败已进待办队列，按指数退避自动重试 | 写回失败已进待办队列，按指数退避自动重试 | 无需人工干预；退避间隔按 2 的幂次增长，达上限自动转人工 |
| `E_WRITEBACK_NOT_RETRYABLE` | 报文被对端判字段校验失败（4xx），自动重试没有意义 | 写回报文被对端判字段校验失败（4xx），同一报文重试没有意义 | 按错误里点名的字段改源头记录，再人工重放；系统不自动重试 |
| `E_WRITEBACK_MAX_RETRIES` | 自动重试次数已用尽，该条转人工处理队列 | 自动重试次数已用尽，该条转人工处理队列 | 按最后一次失败原因处置（多为对端服务故障或地址变更），处理后人工重放 |
| `E_WRITEBACK_RETRY_SUCCEEDED` | 退避重试成功，写回已落到对端 | 退避重试成功，写回已落到对端 | 无需处置；该条欠账已销，链可以进已闭环 |

### 写回对账通道

| 错误码 | 触发条件 | 含义 | 处置动作 |
|---|---|---|---|
| `E_RECONCILE_NOT_CONFIGURED` | 对账通道未配置：EMR 写回地址或令牌缺失 | 对账通道未配置（EMR 写回地址或令牌缺失） | 按启动自检提示补齐 EMR_BASE_URL / EMR_API_TOKEN 后重跑对账 |
| `E_RECONCILE_EMR_UNREACHABLE` | 回读 EMR 侧记录失败：连不上、超时或对端报错 | 回读 EMR 侧记录失败（连不上、超时或对端报错） | 回读失败不等于对端没有记录；先排除通道故障再重跑对账 |
| `E_RECONCILE_EMR_REJECTED` | 对端拒收了对账请求（4xx：令牌无权、路径不对或参数不合法） | 对端拒收了对账请求（4xx：令牌无权、路径不对、参数不合法） | 核对 EMR_BASE_URL / 令牌权限与查询参数写法后重跑 |
| `E_RECONCILE_RESPONSE_INVALID` | 对端回了 2xx，但正文不是可认的记录列表 | 对端回了 2xx，但正文不是可认的记录列表 | 核对该记录接口的返回格式；本轮不把读不懂当成「对端没有」 |

### 院内消息告警通道

| 错误码 | 触发条件 | 含义 | 处置动作 |
|---|---|---|---|
| `E_NOTIFY_MERGED` | 同一袋次同一环节的告警在限频窗口内已发过，本次合并不重发 | 同一袋次同一环节的告警在限频窗口内已发过，本次合并不重发 | 无需处置；窗口大小用 BLOOD_NOTIFY_RATE_LIMIT_SECONDS 调 |
| `E_NOTIFY_WEBHOOK_NOT_CONFIGURED` | 院内消息告警地址未配置 | 院内消息告警地址未配置 | 按启动自检提示补齐 WECOM_WEBHOOK 后重启；告警不会凭空发出，也不静默丢弃 |
| `E_NOTIFY_BACKUP_NOT_CONFIGURED` | 主告警通道连续失败达阈值已置哨兵，但没配备份通道 | 主告警通道连续失败达阈值已置哨兵，但没配备份通道 | 补 BLOOD_NOTIFY_BACKUP_WEBHOOK 指到备用群；在此之前该告警只留在受理台与事件链里 |
| `E_NOTIFY_CHANNEL_SENTINEL` | 院内消息通道连续失败达阈值，已置哨兵（告警已转投备份通道） | 院内消息通道连续失败达阈值，已置哨兵（告警已转投备份通道） | 请信息科确认机器人是否被移出群聊、地址是否过期；通道恢复后哨兵自动解除 |
| `E_NOTIFY_SEND_FAILED` | 院内消息告警发送失败 | 院内消息告警发送失败 | 按出站失败分类表处置；连续失败达阈值即置哨兵并转投备份通道 |

## 3. 对齐状态

清单与错误码注册表**逐条对齐**：清单里的码都在册，册上的码都进了清单。
