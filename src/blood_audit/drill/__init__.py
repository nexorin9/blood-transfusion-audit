"""演练与准入层：迎检演练、急救优先队列、前置准入拒绝。

三个模块各管一件事：

* :mod:`.mock_node` —— **替身责任通道**：握手 → 接棒 → 产出回传。源产品主路径
  对应 ``github_ref/vllm/rust/src/mock-engine/src/lib.rs::run_engine`` 的替身
  节点（``--engine-count`` / ``--output-token-chunk-size`` / ``--seed`` 确定性 +
  HELLO / READY 握手）。
* :mod:`.admission` —— **前置准入闸门与急救优先队列**：源产品主路径对应
  ``github_ref/vllm/vllm/engine/protocol.py::EngineClient.check_admission``
  （超出队列上限先拒并带明确状态）。
* :mod:`.runner` —— **演练模式入口**：注入模拟袋次跑通九环节全链，演练记录
  单独存放，不混入真实审核记录。

演练**不碰生产数据**：袋号一律以 ``DRILL-`` 开头，记录写进 ``data/drill/``；
即便写进了库，审核记录与统计也默认把演练挡在外面（口径见
:mod:`blood_audit.drill_scope`），要纳入得显式打开参数。
"""

from __future__ import annotations

from ..drill_scope import (
    DRILL_SOURCE_KIND,
    filter_real_records,
    is_drill_bag,
    is_drill_record,
    partition_records,
    scope_summary,
)
from .admission import (
    ADMISSION_POLICY_VERSION,
    CAPACITY_BASIS,
    E_ADMISSION_CAPACITY_EXCEEDED,
    E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED,
    EMERGENCY_CAPACITY_BASIS,
    EMERGENCY_EXEMPTION_BASIS,
    AdmissionDecision,
    AdmissionGate,
    AdmissionPolicy,
    AdmissionRejection,
    AdmissionRejectionLedger,
    AdmissionRequest,
)
from .mock_node import (
    DEFAULT_MOCK_NODES,
    KIND_AUDIT_ARCHIVED,
    KIND_BEDSIDE_OBSERVATION,
    KIND_CLINICAL_APPROVAL,
    KIND_CROSSMATCH_RESULT,
    KIND_DISPENSE_RECORDED,
    KIND_PROCEDURE_RECORDED,
    OBSERVATION_VALUES,
    HandshakeResult,
    MockCallback,
    MockNode,
    MockNodeConfig,
    MockTask,
)
from .runner import (
    DRILL_BAG_PREFIX,
    DrillOptions,
    DrillReport,
    DrillRequest,
    DrillRunner,
    DrillScopeError,
    run_drill,
)

__all__ = [
    "ADMISSION_POLICY_VERSION",
    "CAPACITY_BASIS",
    "DEFAULT_MOCK_NODES",
    "DRILL_BAG_PREFIX",
    "DRILL_SOURCE_KIND",
    "E_ADMISSION_CAPACITY_EXCEEDED",
    "E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED",
    "EMERGENCY_CAPACITY_BASIS",
    "EMERGENCY_EXEMPTION_BASIS",
    "KIND_AUDIT_ARCHIVED",
    "KIND_BEDSIDE_OBSERVATION",
    "KIND_CLINICAL_APPROVAL",
    "KIND_CROSSMATCH_RESULT",
    "KIND_DISPENSE_RECORDED",
    "KIND_PROCEDURE_RECORDED",
    "OBSERVATION_VALUES",
    "AdmissionDecision",
    "AdmissionGate",
    "AdmissionPolicy",
    "AdmissionRejection",
    "AdmissionRejectionLedger",
    "AdmissionRequest",
    "DrillOptions",
    "DrillReport",
    "DrillRequest",
    "DrillRunner",
    "DrillScopeError",
    "HandshakeResult",
    "MockCallback",
    "MockNode",
    "MockNodeConfig",
    "MockTask",
    "filter_real_records",
    "is_drill_bag",
    "is_drill_record",
    "partition_records",
    "run_drill",
    "scope_summary",
]
