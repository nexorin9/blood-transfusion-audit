# tests/stress —— 压力集（生成器造的数据）

这个目录里的数据由 `scripts/gen_synthetic_cohort.py` 生成，**只做压力与鲁棒性**，
**不参与通过判定**。

## 为什么压力集不能当金标准

金标准（`tests/gold/cases.tsv`）是**人工标注**的 truth：输血科审核岗与临床医师
双人独立标注，分歧由输血科主任裁定。判定内核的 precision / recall / 漏环召回率
**只从金标准出**。

压力集是**按已知形态造出来**的题：生成器知道哪一袋缺环节、哪一袋顺序颠倒、
哪一袋一袋两发，于是规则跑它等于**自己给自己判卷**——造题的按同一套规则出答案，
判卷的自然全过。这种「准确率」没有意义，写进审核底稿是自欺欺人。

所以：

- 准确率、召回率、误报数 → 只看 `tests/gold/`，报告（`reports/gold-matrix.md`）
  里的每个数字都要能追回 `tests/gold/cases.tsv`。
- 压力集 → 只回答「扛不扛得住」「坏数据会不会把受理层打崩」。

## 三套数据各管什么

| 目录 | 谁造的 | 干什么用 | 参与判定 |
|------|--------|----------|----------|
| `tests/gold/` | 人工标注（双人独立 + 主任裁定） | 判定准不准 | ✅ 唯一来源 |
| `tests/stress/` | 生成器造（本目录） | 扛不扛得住、坏数据会不会打崩 | ❌ |
| `tests/fixtures/` | 手写边界样例 | 单个边界（脏行、缺列、编码异常） | ❌ |

三者**物理分开**，不许互相借用。

## 本目录里有什么

`synthetic/` 是规模队列的子集（200 条袋次，三种取数形态同构）：

| 文件 | 是什么 | 怎么读 |
|------|--------|--------|
| `cohort_bundle.json` | FHIR Bundle（取数形态 ①） | `blood_audit.ingest.fhir_adapter.build_chains_from_resources` |
| `views_blood_request.csv` / `views_blood_issue.csv` / `views_transfusion_record.csv` | 只读视图行（取数形态 ②） | 装进 SQLite 后走 `SqlAdapter` |
| `views_load.sql` | 建表 + 建视图 + 批量 INSERT（测试数据层替身） | `sqlite3 db < views_load.sql` |
| `cohort_delivery.xlsx` / `cohort_delivery.csv` | 床旁投递表（取数形态 ③，CSV 是 GB18030） | `blood_audit.ingest.file_adapter.build_chains` |
| `manifest.json` | 条数、形态分布、各文件 sha256 | 直接看 |

**替身说明**：`views_load.sql` 里的 SQLite 库是**测试数据层替身**。真实院内是
Oracle / MySQL，产品的取数走 `BLOOD_DB_DSN` 指向的真库（凭据从环境变量读）。
替身只是把同一批视图数据换个地方放，好让同一套适配器读它。

## 怎么重新生成

```bash
# 全量 1000 条（同 seed 逐字节一致），压力集子集一并落盘
python scripts/gen_synthetic_cohort.py --bags 1000 --seed 20260101

# 断网演练：跳过公开数据探测，强制走内置生成器
python scripts/gen_synthetic_cohort.py --offline --bags 1000
```

全量队列落在 `data/synthetic/`（在 `.gitignore` 里，不进仓库）；本目录只留
**子集**，够压测用又不至于把仓库撑大。

生成器造的数据里**没有患者姓名与住院号**：袋链只带 `patient_ref`（住院号后 4 位
加稳定哈希），合成队列连这一层都不需要——它的袋号本身就是假号。
