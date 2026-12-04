"""M7 EMR 写回（出站 ④）：字段规范、幂等键、请求可追溯与失败待办队列。

写回电子病历是本产品「改变真实业务状态」的落点。字段规范定死、幂等键定死、
每次写回留痕可查——三件事都在 :mod:`blood_audit.writeback.emr` 里。

**写回失败不能丢**：失败的那一笔进 :mod:`blood_audit.writeback.queue` 的待办
队列，按指数退避重试；4xx 字段校验失败直接判失败（同一报文重试没有意义），
自动重试用尽转人工处理队列。积压深度与最老等待时长进指标，受理台看得见。

* :class:`~blood_audit.writeback.emr.EmrWritebackClient` —— 写回客户端
* :data:`~blood_audit.writeback.emr.POST_MANAGEMENT_SPEC` /
  :data:`~blood_audit.writeback.emr.ADVERSE_EVENT_SPEC` —— 两种写回类型的
  字段规范
* :func:`~blood_audit.writeback.emr.idempotency_key_for` —— 幂等键
* :func:`~blood_audit.writeback.emr.assert_writeback_scope` —— 写回范围核对
* :class:`~blood_audit.writeback.queue.PendingWritebackQueue` —— 写回待办队列
* :class:`~blood_audit.writeback.queue.RetryPolicy` —— 指数退避口径
* :class:`~blood_audit.writeback.reconcile.Reconciler` —— 回写一致性对账
"""

from __future__ import annotations

from .emr import (
    ADVERSE_EVENT_SPEC,
    EMR_RECORDS_QUERY_PARAM,
    EMR_WRITEBACK_PATH,
    FORBIDDEN_PAYLOAD_KEYS,
    POST_MANAGEMENT_SPEC,
    RECORD_KIND_ADVERSE,
    RECORD_KIND_POST,
    WRITEBACK_ERROR_CODES,
    WRITEBACK_TYPE_ADVERSE,
    WRITEBACK_TYPE_CODES,
    WRITEBACK_TYPE_POST,
    EmrFetchResult,
    EmrWritebackClient,
    WritebackField,
    WritebackResult,
    WritebackScopeError,
    WritebackSpec,
    WritebackSpecError,
    WritebackTrace,
    assert_writeback_scope,
    build_payload,
    idempotency_key_for,
    payload_hash,
    spec_for,
    spec_table,
    stage_payload,
)
from .queue import (
    PENDING_ERROR_CODES,
    PENDING_STATUS_FAILED,
    PENDING_STATUS_MANUAL,
    PENDING_STATUS_PENDING,
    PENDING_STATUS_WRITTEN,
    PendingWritebackItem,
    PendingWritebackQueue,
    RetryPolicy,
    pending_error_code_table,
)
from .reconcile import (
    ACTION_MANUAL_CHECK,
    ACTION_MARK_UNWRITABLE,
    ACTION_REPLAY_WRITEBACK,
    DIFF_CHAIN_CLOSED_NO_RECORD,
    DIFF_FIELD_MISMATCH,
    DIFF_RECORD_BUT_CHAIN_NOT_CLOSED,
    RECONCILE_ERROR_CODES,
    ReconcileDiff,
    ReconcileReport,
    Reconciler,
    reconcile_error_code_table,
    write_reconcile_csv,
)

__all__ = [
    "ACTION_MANUAL_CHECK",
    "ACTION_MARK_UNWRITABLE",
    "ACTION_REPLAY_WRITEBACK",
    "ADVERSE_EVENT_SPEC",
    "DIFF_CHAIN_CLOSED_NO_RECORD",
    "DIFF_FIELD_MISMATCH",
    "DIFF_RECORD_BUT_CHAIN_NOT_CLOSED",
    "EMR_RECORDS_QUERY_PARAM",
    "EMR_WRITEBACK_PATH",
    "FORBIDDEN_PAYLOAD_KEYS",
    "PENDING_ERROR_CODES",
    "PENDING_STATUS_FAILED",
    "PENDING_STATUS_MANUAL",
    "PENDING_STATUS_PENDING",
    "PENDING_STATUS_WRITTEN",
    "POST_MANAGEMENT_SPEC",
    "RECONCILE_ERROR_CODES",
    "RECORD_KIND_ADVERSE",
    "RECORD_KIND_POST",
    "WRITEBACK_ERROR_CODES",
    "WRITEBACK_TYPE_ADVERSE",
    "WRITEBACK_TYPE_CODES",
    "WRITEBACK_TYPE_POST",
    "EmrFetchResult",
    "EmrWritebackClient",
    "PendingWritebackItem",
    "PendingWritebackQueue",
    "ReconcileDiff",
    "ReconcileReport",
    "Reconciler",
    "RetryPolicy",
    "WritebackField",
    "WritebackResult",
    "WritebackScopeError",
    "WritebackSpec",
    "WritebackSpecError",
    "WritebackTrace",
    "assert_writeback_scope",
    "build_payload",
    "idempotency_key_for",
    "payload_hash",
    "pending_error_code_table",
    "reconcile_error_code_table",
    "spec_for",
    "spec_table",
    "stage_payload",
    "write_reconcile_csv",
]
