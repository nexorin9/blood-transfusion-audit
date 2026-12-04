"""审核与证据层：把判定结果变成**能交出去的凭据**。

* :mod:`.gold_matrix` —— 判定内核对拍人工标注集的混淆矩阵、漏环召回率与
  拒判率，产出 ``reports/gold-matrix.md`` 与 ``reports/misjudged.csv``。
* :mod:`.chain_store` —— **只增不改**的审计事件链：每次状态迁移记主体工号、
  时间、来源报文哈希与原文锚点；链状态与事件链同事务落库，迁移失败不留半条
  状态；数据库层面用触发器挡住 ``UPDATE`` / ``DELETE``。
* :mod:`.export` —— 《临床用血审核记录》xlsx 导出：主表每袋一行、环节明细
  每袋九行、判定与依据逐条列出；每条依据带**来源坐标**，导出文件里的锚点
  真能点回原始记录。

这一层只做**统计与留痕**，不新增判定口径——口径在
:mod:`blood_audit.chain.rules` 里，两边不各写一套。
"""

from __future__ import annotations

from .chain_store import (
    APPEND_ONLY_ERROR_CODE,
    AuditChainError,
    AuditChainStore,
    AuditRecord,
    record_from_event,
    records_from_events,
)
from .export import (
    DETAIL_SHEET_TITLE,
    MAIN_SHEET_TITLE,
    VERDICT_SHEET_TITLE,
    ExportSummary,
    SourceCoord,
    StageRow,
    export_audit_records,
)
from .gold_matrix import (
    CaseOutcome,
    GoldRecord,
    Matrix,
    load_gold_records,
    render_markdown,
    run_matrix,
    write_misjudged_csv,
)

__all__ = [
    "APPEND_ONLY_ERROR_CODE",
    "AuditChainError",
    "AuditChainStore",
    "AuditRecord",
    "CaseOutcome",
    "DETAIL_SHEET_TITLE",
    "ExportSummary",
    "GoldRecord",
    "MAIN_SHEET_TITLE",
    "Matrix",
    "SourceCoord",
    "StageRow",
    "VERDICT_SHEET_TITLE",
    "export_audit_records",
    "load_gold_records",
    "record_from_event",
    "records_from_events",
    "render_markdown",
    "run_matrix",
    "write_misjudged_csv",
]
