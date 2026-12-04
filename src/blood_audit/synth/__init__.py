"""规模数据来源：公开数据集探测 + 确定性合成队列生成器。

真实院内数据本轮拿不到（实物台账只能供金标准，撑不起压测与鲁棒性），
所以规模数据走两条通道：

* **公开数据通道**：探测 FHIR R5 血制品模块官方样例与 Synthea 公开样例导出，
  逐个记录**能不能拉到、为什么拉不到**；拉到拿来当**字段口径的对照**，
  拉不到就记原因并继续，**绝不因为断网把整轮跑挂**。
* **内置确定性生成器**：离线可跑，同 seed 逐字节一致，产出同一批袋次在
  **三种取数形态**下的同构文件（FHIR Bundle / 只读视图 / 床旁投递表）。

两套数据严格分开：

* ``tests/gold/``    —— 人工标注，**唯一**的通过判定来源。
* ``tests/stress/`` —— 生成器造的规模队列，只做压力与鲁棒性，**不参与判定**。
* ``tests/fixtures/``—— 单测边界样例（脏行、缺列、编码异常）。

生成器造的数据**永远不是金标准**：它按已知形态造题，规则跑它等于自己给自己
判卷。压力集只回答「系统扛不扛得住」「坏数据会不会把受理层打崩」。
"""

from __future__ import annotations

from .cohort import (
    COHORT_REFERENCE_TIME,
    DEFAULT_BAGS,
    DEFAULT_PUBLIC_SOURCES,
    DEFAULT_SEED,
    GENERATOR_VERSION,
    SCHEMA_VERSION,
    BagSpec,
    CohortResult,
    generate_bags,
    probe_public_sources,
    run_cohort,
    select_stress_subset,
    to_delivery_rows,
    to_fhir_bundle,
    to_view_rows,
    verify_isomorphic,
)

__all__ = [
    "COHORT_REFERENCE_TIME",
    "DEFAULT_BAGS",
    "DEFAULT_PUBLIC_SOURCES",
    "DEFAULT_SEED",
    "GENERATOR_VERSION",
    "SCHEMA_VERSION",
    "BagSpec",
    "CohortResult",
    "generate_bags",
    "probe_public_sources",
    "run_cohort",
    "select_stress_subset",
    "to_delivery_rows",
    "to_fhir_bundle",
    "to_view_rows",
    "verify_isomorphic",
]
