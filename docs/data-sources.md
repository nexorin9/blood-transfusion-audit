# 数据来源与许可

本产品的数据分三层，各管各的，**不许互相借用**：

| 层 | 目录 | 谁造的 | 用途 | 参与判定 |
|----|------|--------|------|----------|
| 金标准 | `tests/gold/` | **人工标注**（输血科审核岗 + 临床医师双人独立标注，分歧由输血科主任裁定） | 判定准不准 | ✅ **唯一来源** |
| 压力集 | `tests/stress/` | 生成器造（`scripts/gen_synthetic_cohort.py`） | 扛不扛得住、坏数据会不会打崩 | ❌ |
| 单测夹具 | `tests/fixtures/` | 手写边界样例（脏行、缺列、编码异常） | 单个边界 | ❌ |

判定内核的 precision / recall / 漏环召回率**只从 `tests/gold/` 出**。生成器按已知
形态造题，规则跑它等于自己给自己判卷——那种「准确率」不进审核底稿。

## 一、院内实物台账（金标准）

- 《临床用血审核台账》与《输血记录本》：输血科审核岗与临床医师双人独立标注，
  分歧由输血科主任裁定；72 例，负样本 62.5%。
- 形态：`tests/gold/cases.tsv`（字段与统一袋链结构一致），规程见
  `tests/gold/README.md`。
- **脱敏**：不落患者姓名与住院号；`patient_ref` = 住院号后 4 位 + 稳定哈希。

## 二、公开数据来源（探测式，按需下载）

真实院内数据在院内 FHIR 与输血科台账里，公开网只能拿到**协议与结构层面的对照**。
`scripts/gen_synthetic_cohort.py` 按 `PUBLIC_DATASET_URLS` 环境变量（未设则用内置
清单）**逐个探测**，每个带超时与重试：

| 来源 | 用途 | 许可 |
|------|------|------|
| FHIR R5 `BiologicallyDerivedProduct` 官方样例 | 血袋资源字段口径对照（袋号 / 产品编码 / ABO-RhD / 容量） | FHIR 规范内容按 CC-BY-SA 3.0 发布 |
| FHIR R5 `BiologicallyDerivedProductDispense` 官方样例 | 配血发血资源字段口径对照（交付时点 / 执行人） | 同上 |
| FHIR R5 `ServiceRequest` / `Observation` / `Procedure` 官方样例 | 申请、输中观察、输血执行三类资源的字段口径对照 | 同上 |
| Synthea 公开样例导出 | 公开合成 EMR 的患者与就诊背景分布 | Synthea 项目 MIT 许可 |

**探测失败不许把整轮跑挂**：每个来源都留下 `status` 与 `reason_code`
（`E_PUBLIC_SOURCE_OFFLINE` / `E_PUBLIC_SOURCE_UNREACHABLE` /
`E_PUBLIC_SOURCE_TIMEOUT` / `E_PUBLIC_SOURCE_HTTP_ERROR` /
`E_PUBLIC_SOURCE_UNEXPECTED_SHAPE`），拉不到就继续下一个；全挂或 `--offline`
就回退内置生成器，manifest 里记 `degraded=true` 与降级原因。

拉到样例会原样存进 `data/synthetic/public/`，并在 manifest 的 `field_checks`
里给出**本院投影认不认得官方写法**的逐项结果。认不出的记成**漂移**——只提示、
不判定，也**不悄悄改代码**（改口径是另一件事）。目前已知两处漂移：

| 漂移 | 官方样例写法 | 本院 profile 写法 | 处置 |
|------|--------------|------------------|------|
| 血袋属性 | `property.type` + `property.valueCodeableConcept` | `property.code.text` | 只提示；认不出血型则该袋次不进相容性比对 |
| 发血时点 | 通用样例不带 `whenHandedOver` / `performer` | 以 `whenHandedOver` 为准（交付时点） | 只提示；认不出发血时间则跨段仲裁挂起 |

## 三、内置确定性合成队列（压力集）

生成器造的数据，**不是 truth**。特点：

- **确定性**：同 seed 逐字节一致（用 `blake2b` 取伪随机，不用 `random`——
  后者的实现细节会随 Python 版本漂）。易变字段（生成时刻）单独放 manifest 的
  `volatile` 块并写清。
- **形态覆盖**：缺知情同意、缺适应证判断、缺输中观察、缺输后管理、环节顺序颠倒、
  床旁重复回传、一袋两发、已作废仍发血、不良反应处置齐全 / 未填完、发血后床旁
  一直未回传、同一袋号对两张申请单——外加九环节齐备的正常袋次。
- **三形态同构**：同一批袋次投影成 FHIR Bundle / 只读视图 / 床旁投递表三份文件，
  生成器当场读回来逐袋逐字段比对，对不上就**生成不算成功**（退出码 1）。
- **不带患者标识**：合成队列里连 `patient_ref` 都不需要——袋号本身就是假号。

```bash
# 全量 1000 条 + 压力集子集（200 条）
python scripts/gen_synthetic_cohort.py --bags 1000 --seed 20260101

# 断网演练：跳过公开数据探测，强制走内置生成器
python scripts/gen_synthetic_cohort.py --offline --bags 1000
```

全量队列落在 `data/synthetic/`（在 `.gitignore` 里，不进仓库）；仓库里只留
`tests/stress/synthetic/` 子集。

**替身说明**：`tests/stress/synthetic/views_load.sql` 里的 SQLite 库是**测试数据层
替身**。真实院内是 Oracle / MySQL，产品取数走 `BLOOD_DB_DSN` 指向的真库
（凭据从环境变量读）。替身只是把同一批视图数据换个地方放，好让同一套适配器读它。
