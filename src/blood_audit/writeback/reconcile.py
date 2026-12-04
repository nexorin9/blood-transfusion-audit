"""回写一致性对账：链上闭环才算闭环。

**「已回写 EMR」才算闭环，仅在屏上亮过不算**（口径写在
:func:`blood_audit.wiring.ChainWiring.settle_closure`）。这条口径在**链上**
是硬红线——回写没成功不许置已闭环；但红线只管住「我们自己怎么记」，
管不住「对端到底存了没有」。对端可能拒收、可能落在另一个环节、可能人工
改过、可能压根没点上那个按钮。本模块补的就是这一段：**把我方链状态与
对端 EMR 记录逐袋比对，把对不上的那几条列出来，并逐条给处置建议**。

三类不一致（就这三类，别的都是「一致」）：

==========================  ====================================================
``chain_closed_no_record``   链已闭环，但 EMR 侧**没有这条记录**——我方记了
                             闭环，对端没有；这条临床用血记录在病历里是缺的
``record_but_chain_not_closed``  EMR 侧**有这条记录**，但链未闭环——可能是对端
                             收了、我方没记上（人工补录、换了一台机器重发），
                             也可能是别的原因，**要人核对**，系统不替人挑一边
``field_mismatch``           两边都有这条记录，但**字段对不上**——申请单号、
                             申请科室、记录类别、环节配置版本、环节数
==========================  ====================================================

处置建议就三条（清单逐条给，不自动改链状态）：

* **重放写回**（:data:`ACTION_REPLAY_WRITEBACK`）——对端确实没有这条记录，
  而我方有留痕（请求体哈希 + 幂等键），重放同一份报文即可；幂等键照旧，
  对端据此判重，不会长出第二份。
* **人工核对**（:data:`ACTION_MANUAL_CHECK`）——对端有、我方链没闭环。
  **不自动推进链**：链没闭环可能是写回确实没成功（那要重放），也可能是对端
  那条是别的原因写上去的（那要人看）。系统不猜。
* **标记为不可回写**（:data:`ACTION_MARK_UNWRITABLE`）——两边都有但字段不
  一致。对端已经存了记录，重放会被幂等键挡下；差异要人工核对，**不能覆盖
  对端已有的那份**。

**对账通道不可达 ≠ 对端没有记录**：回读失败时报「通道不可达」（固定码 +
处置动作），**不报「记录丢失」**。把两者混起来，会让一份好端端躺在病历里
的记录被当成丢失，然后被重放写回——这是本模块最要防的错。

对应源产品客户端 crate 协议层的**具名编码**与**错误带目标类型 + 值回显**
口径（``github_ref/vllm/rust/src/engine-core-client/src/protocol/mod.rs``）：
对账要报的每一个差异，都带**字段路径**与**期望 / 实得**，不报一句「对不上」。
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping, Sequence

from ..models import StageState
from ..stream.events import KIND_WRITEBACK, KIND_WRITEBACK_RETRIED
from .emr import (
    RECORD_KIND_ADVERSE,
    RECORD_KIND_POST,
    WRITEBACK_TYPE_ADVERSE,
    WRITEBACK_TYPE_POST,
    EmrFetchResult,
    EmrWritebackClient,
)

__all__ = [
    "ACTION_LABEL_MANUAL_CHECK",
    "ACTION_LABEL_MARK_UNWRITABLE",
    "ACTION_LABEL_REPLAY_WRITEBACK",
    "ACTION_MANUAL_CHECK",
    "ACTION_MARK_UNWRITABLE",
    "ACTION_REPLAY_WRITEBACK",
    "DIFF_CHAIN_CLOSED_NO_RECORD",
    "DIFF_FIELD_MISMATCH",
    "DIFF_LABELS",
    "DIFF_RECORD_BUT_CHAIN_NOT_CLOSED",
    "RECONCILE_COMPARE_FIELDS",
    "RECONCILE_CSV_COLUMNS",
    "RECONCILE_ERROR_CODES",
    "CompareField",
    "ReconcileDiff",
    "ReconcileReport",
    "Reconciler",
    "reconcile_error_code_table",
    "write_reconcile_csv",
]


# ---------------------------------------------------------------------------
# 口径常量
# ---------------------------------------------------------------------------

#: 链已闭环，对端 EMR 没有这条记录。
DIFF_CHAIN_CLOSED_NO_RECORD = "chain_closed_no_record"
#: 对端 EMR 有这条记录，链未闭环。
DIFF_RECORD_BUT_CHAIN_NOT_CLOSED = "record_but_chain_not_closed"
#: 两边都有，字段对不上。
DIFF_FIELD_MISMATCH = "field_mismatch"

DIFF_LABELS: dict[str, str] = {
    DIFF_CHAIN_CLOSED_NO_RECORD: "链已闭环但 EMR 无记录",
    DIFF_RECORD_BUT_CHAIN_NOT_CLOSED: "EMR 有记录但链未闭环",
    DIFF_FIELD_MISMATCH: "字段不一致",
}

#: 重放写回：对端确实没有，我方有留痕，重放同一份报文即可。
ACTION_REPLAY_WRITEBACK = "replay_writeback"
#: 人工核对：对端有、我方链没闭环，要人看，不自动推进链。
ACTION_MANUAL_CHECK = "manual_check"
#: 标记为不可回写：两边都有但字段不一致，不覆盖对端已有记录。
ACTION_MARK_UNWRITABLE = "mark_unwritable"

ACTION_LABEL_REPLAY_WRITEBACK = "重放写回"
ACTION_LABEL_MANUAL_CHECK = "人工核对"
ACTION_LABEL_MARK_UNWRITABLE = "标记为不可回写"

ACTION_LABELS: dict[str, str] = {
    ACTION_REPLAY_WRITEBACK: ACTION_LABEL_REPLAY_WRITEBACK,
    ACTION_MANUAL_CHECK: ACTION_LABEL_MANUAL_CHECK,
    ACTION_MARK_UNWRITABLE: ACTION_LABEL_MARK_UNWRITABLE,
}

#: 对账层固定错误码表（码不随文案变；报告与导出物引用同一张表）。
RECONCILE_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_RECONCILE_NOT_CONFIGURED": {
        "含义": "对账通道未配置（EMR 写回地址或令牌缺失）",
        "处置": "按启动自检提示补齐 EMR_BASE_URL / EMR_API_TOKEN 后重跑对账",
    },
    "E_RECONCILE_EMR_UNREACHABLE": {
        "含义": "回读 EMR 侧记录失败（连不上、超时或对端报错）",
        "处置": "回读失败不等于对端没有记录；先排除通道故障再重跑对账",
    },
    "E_RECONCILE_EMR_REJECTED": {
        "含义": "对端拒收了对账请求（4xx：令牌无权、路径不对、参数不合法）",
        "处置": "核对 EMR_BASE_URL / 令牌权限与查询参数写法后重跑",
    },
    "E_RECONCILE_RESPONSE_INVALID": {
        "含义": "对端回了 2xx，但正文不是可认的记录列表",
        "处置": "核对该记录接口的返回格式；本轮不把读不懂当成「对端没有」",
    },
}


def reconcile_error_code_table() -> list[dict[str, str]]:
    """错误码表（导出物与 README 的「错误与降级」一节共用同一份）。"""
    return [
        {"code": code, "含义": item["含义"], "处置": item["处置"]}
        for code, item in RECONCILE_ERROR_CODES.items()
    ]


@dataclass(frozen=True)
class CompareField:
    """一个要比对的字段。

    ``name`` 是**报文里的键名**（两边都用这一套），``label`` 是中文名。
    ``kind`` 为 ``int`` 时按整数比（环节数），其余按文本比（去空白后逐字比）。
    """

    name: str
    label: str
    kind: str = "text"


#: 要比对的字段。**只比这四个**——都是「对账时真正会在意」的：
#: 申请单号（对端按它关联医嘱与费用）、申请科室（责任落谁身上）、
#: 记录类别（对端按它分派表单）、环节配置版本（按哪一版口径写的）。
#:
#: **不比环节数**：写回发生在输后管理环，那一刻的环节时间线被**定格**进
#: 报文；对端的记录里就是这个定格版本。链后来走完「临床用血审核」环到了
#: 已闭环，此时链上是九环、对端是八环——拿两个**时点**的数相比，不是
#: 不一致，是口径错。这种「看起来像差异其实不是」的差异最伤人：它会把
#: 每一条链都推给人工复核，复核的人很快就不看这份清单了。
RECONCILE_COMPARE_FIELDS: tuple[CompareField, ...] = (
    CompareField("request_no", "用血申请单号"),
    CompareField("requesting_dept", "申请科室"),
    CompareField("record_kind", "记录类别"),
    CompareField("config_version", "环节配置版本"),
)

#: 对账清单的 CSV 列（袋号、差异类型与建议动作是必备的三样）。
RECONCILE_CSV_COLUMNS: list[str] = [
    "bag_no",
    "request_no",
    "requesting_dept",
    "writeback_type",
    "diff_type",
    "diff_label",
    "field_name",
    "field_label",
    "detail",
    "expected",
    "actual",
    "action",
    "action_label",
    "action_note",
    "target_resource_id",
    "checked_at",
]


# ---------------------------------------------------------------------------
# 结论
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ReconcileDiff:
    """一条不一致。"""

    bag_no: str
    diff_type: str
    detail: str
    action: str
    action_note: str
    at: datetime
    writeback_type: str = ""
    request_no: str = ""
    requesting_dept: str = ""
    target_resource_id: str = ""
    field_name: str = ""
    field_label: str = ""
    expected: str = ""
    actual: str = ""

    @property
    def diff_label(self) -> str:
        return DIFF_LABELS.get(self.diff_type, self.diff_type)

    @property
    def action_label(self) -> str:
        return ACTION_LABELS.get(self.action, self.action)

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "request_no": self.request_no,
            "requesting_dept": self.requesting_dept,
            "writeback_type": self.writeback_type,
            "diff_type": self.diff_type,
            "diff_label": self.diff_label,
            "field_name": self.field_name,
            "field_label": self.field_label,
            "detail": self.detail,
            "expected": self.expected,
            "actual": self.actual,
            "action": self.action,
            "action_label": self.action_label,
            "action_note": self.action_note,
            "target_resource_id": self.target_resource_id,
            "checked_at": self.at.isoformat(sep=" "),
        }


@dataclass(frozen=True)
class ReconcileReport:
    """一次日对账的整体结论。"""

    at: datetime
    diffs: tuple[ReconcileDiff, ...] = ()
    checked_bags: int = 0
    checked_records: int = 0
    channel_ok: bool = True
    channel_code: str = ""
    channel_reason: str = ""
    channel_disposition: str = ""

    @property
    def ok(self) -> bool:
        """对账本身跑通了没有（不是「有没有差异」）。"""
        return self.channel_ok

    @property
    def consistent(self) -> bool:
        """有没有对不上的那几条。"""
        return not self.diffs

    def counts(self) -> dict[str, int]:
        """按差异类型计数。"""
        out = {key: 0 for key in DIFF_LABELS}
        for diff in self.diffs:
            out[diff.diff_type] = out.get(diff.diff_type, 0) + 1
        return out

    def by_bag(self) -> dict[str, list[ReconcileDiff]]:
        """按袋号归集（一条袋可能有多个字段不一致）。"""
        out: dict[str, list[ReconcileDiff]] = {}
        for diff in self.diffs:
            out.setdefault(diff.bag_no, []).append(diff)
        return out

    def to_dict(self) -> dict[str, Any]:
        return {
            "at": self.at.isoformat(sep=" "),
            "checked_bags": self.checked_bags,
            "checked_records": self.checked_records,
            "channel_ok": self.channel_ok,
            "channel_code": self.channel_code,
            "channel_reason": self.channel_reason,
            "channel_disposition": self.channel_disposition,
            "counts": self.counts(),
            "diffs": [diff.to_dict() for diff in self.diffs],
        }

    def summary_text(self) -> str:
        """人读的一段摘要（可直接贴进工作群）。"""
        if not self.channel_ok:
            return (
                f"对账没跑通：{self.channel_code} · {self.channel_reason}"
                f"（处置：{self.channel_disposition}）"
            )
        counts = self.counts()
        parts = [
            f"{DIFF_LABELS[key]} {value} 条"
            for key, value in counts.items()
            if value
        ]
        head = (
            f"对账完成：查了 {self.checked_bags} 袋 · "
            f"读到对端记录 {self.checked_records} 条"
        )
        if not parts:
            return head + " · 两边一致，无差异"
        return head + " · " + "、".join(parts)


# ---------------------------------------------------------------------------
# 对账器
# ---------------------------------------------------------------------------


class Reconciler:
    """日对账器。

    参数
    ----
    store:
        受理台的落库口（袋链状态 + 事件链）。**我方一侧的真源**：链状态是
        投影，写回凭据在事件链里（``writeback.result`` / ``writeback.retried``）。
    client:
        EMR 写回客户端（用它 :meth:`fetch_records` 回读对端记录）。
    """

    def __init__(self, store: Any, client: EmrWritebackClient) -> None:
        self._store = store
        self._client = client

    # -- 我方一侧 ---------------------------------------------------------

    def _local_writebacks(self) -> dict[str, dict[str, Any]]:
        """从事件链里读「我方写过什么」。

        **凭据在事件链里，不在链状态里**：链状态是投影，事件才是留痕。受理台
        重启一次，对账仍然敢跑——这正是「留痕」的意义。
        """
        out: dict[str, dict[str, Any]] = {}
        for event in self._store.events_after(0, limit=100000):
            if event.kind not in (KIND_WRITEBACK, KIND_WRITEBACK_RETRIED):
                continue
            detail = dict(event.detail or {})
            if not detail.get("ok"):
                continue
            out[event.bag_no] = {
                "writeback_type": str(detail.get("writeback_type") or ""),
                "target_resource_id": str(detail.get("target_resource_id") or ""),
                "status_code": detail.get("status_code", 0),
                "at": event.at,
            }
        return out

    def _chain_side(
        self, snapshot: Any, local: Mapping[str, Any] | None
    ) -> dict[str, Any]:
        """把一条链投影成「我方这一侧」的对账视图。"""
        payload = snapshot.payload if isinstance(snapshot.payload, dict) else {}
        stages = payload.get("stages")
        stage_count = len(stages) if isinstance(stages, (list, tuple)) else 0
        fields = payload.get("fields")
        fields = fields if isinstance(fields, dict) else {}
        adverse = ""
        view = payload.get("stages_view")
        if isinstance(view, dict):
            adverse_view = view.get("adverse_event")
            if isinstance(adverse_view, dict):
                adverse = str(adverse_view.get("event_type") or "")
        if not adverse:
            adverse = str(fields.get("adverse_event_type") or "")

        writeback_type = ""
        if local:
            writeback_type = str(local.get("writeback_type") or "")
        if not writeback_type and adverse:
            writeback_type = WRITEBACK_TYPE_ADVERSE

        return {
            "bag_no": snapshot.bag_no,
            "request_no": snapshot.request_no,
            "requesting_dept": snapshot.requesting_dept,
            "config_version": snapshot.config_version,
            "stage_count": stage_count,
            "state": snapshot.state,
            "closed": snapshot.state == StageState.CLOSED.value,
            "writeback_type": writeback_type,
            "local_written": bool(local),
            "target_resource_id": str((local or {}).get("target_resource_id") or ""),
            "has_adverse": bool(adverse),
        }

    @staticmethod
    def _expected_record_kind(side: Mapping[str, Any]) -> str:
        """这条链**应该**在对端存成哪一类记录。"""
        if side["writeback_type"] == WRITEBACK_TYPE_ADVERSE or side["has_adverse"]:
            return RECORD_KIND_ADVERSE
        return RECORD_KIND_POST

    @staticmethod
    def _in_scope(side: Mapping[str, Any]) -> bool:
        """这条链进不进本轮对账范围。

        在范围：已闭环、有过写回凭据、正处在输后管理 / 不良反应处置中。
        其余（还在前面几环）还没到写回的时候，对账它们没有意义。
        """
        if side["closed"] or side["local_written"]:
            return True
        return side["state"] in (
            StageState.POST_MANAGED.value,
            StageState.ADVERSE_HANDLING.value,
        )

    # -- 对端一侧 ---------------------------------------------------------

    def _fetch(self, bag_no: str) -> EmrFetchResult:
        return self._client.fetch_records(bag_no)

    @staticmethod
    def _channel_failure(fetched: EmrFetchResult) -> tuple[str, str, str]:
        """回读失败 → 对账层的（码，原因，处置）。

        出站层报的是「哪一次出站失败了」，对账层报的是「这一轮对账的通道
        怎么了」——同一件事两套码，前端与报告引用的是后者。
        """
        code = fetched.code
        if code == "E_OUTBOUND_NOT_CONFIGURED":
            return (
                "E_RECONCILE_NOT_CONFIGURED",
                fetched.reason,
                fetched.disposition,
            )
        if code == "E_WRITEBACK_RESPONSE_INVALID":
            return (
                "E_RECONCILE_RESPONSE_INVALID",
                fetched.reason,
                fetched.disposition,
            )
        if 400 <= fetched.status_code < 500:
            return ("E_RECONCILE_EMR_REJECTED", fetched.reason, fetched.disposition)
        return ("E_RECONCILE_EMR_UNREACHABLE", fetched.reason, fetched.disposition)

    # -- 主入口 ------------------------------------------------------------

    def run(
        self, *, bag_no: str = "", at: datetime | None = None
    ) -> ReconcileReport:
        """跑一次对账。

        **只读**：不写链状态、不改事件链、不触发任何写回。对账的产物是一份
        清单，处置由人决定——系统不替人改业务状态。
        """
        moment = at or datetime.now()
        local = self._local_writebacks()
        diffs: list[ReconcileDiff] = []
        checked_bags = 0
        checked_records = 0
        channel_ok = True
        channel_code = ""
        channel_reason = ""
        channel_disposition = ""

        for snapshot in self._store.load_chains(include_terminal=True):
            if bag_no and snapshot.bag_no != bag_no:
                continue
            side = self._chain_side(snapshot, local.get(snapshot.bag_no))
            if not self._in_scope(side):
                continue
            checked_bags += 1

            fetched = self._fetch(snapshot.bag_no)
            if not fetched.ok:
                # **通道不可达不是「对端没有记录」**：报通道异常，不报丢失。
                channel_ok = False
                channel_code, channel_reason, channel_disposition = (
                    self._channel_failure(fetched)
                )
                continue

            records = [
                record
                for record in fetched.records
                if str(record.get("bag_no") or snapshot.bag_no) == snapshot.bag_no
            ]
            checked_records += len(records)

            if not records:
                if side["closed"]:
                    diffs.append(
                        self._diff_closed_no_record(side, moment)
                    )
                continue

            record = records[0]
            if not side["closed"]:
                diffs.append(self._diff_record_not_closed(side, record, moment))
                continue

            diffs.extend(self._field_diffs(side, record, moment))

        return ReconcileReport(
            at=moment,
            diffs=tuple(diffs),
            checked_bags=checked_bags,
            checked_records=checked_records,
            channel_ok=channel_ok,
            channel_code=channel_code,
            channel_reason=channel_reason,
            channel_disposition=channel_disposition,
        )

    # -- 三类差异的具体口径 ------------------------------------------------

    def _diff_closed_no_record(
        self, side: Mapping[str, Any], moment: datetime
    ) -> ReconcileDiff:
        """链已闭环但对端没有记录。"""
        return ReconcileDiff(
            bag_no=side["bag_no"],
            diff_type=DIFF_CHAIN_CLOSED_NO_RECORD,
            detail=(
                "链状态是「已闭环」，但 EMR 侧按袋号回读不到记录——"
                "这条临床用血记录在病历里是缺的"
            ),
            action=ACTION_REPLAY_WRITEBACK,
            action_note=(
                "重放写回：按留痕里的请求体哈希与幂等键重发同一份报文，"
                "对端据此判重，不会长出第二份"
            ),
            at=moment,
            writeback_type=side["writeback_type"],
            request_no=side["request_no"],
            requesting_dept=side["requesting_dept"],
            target_resource_id=side["target_resource_id"],
            expected=f"链状态=已闭环，EMR 侧应有 1 条记录",
            actual="EMR 侧回读到 0 条记录",
        )

    def _diff_record_not_closed(
        self, side: Mapping[str, Any], record: Mapping[str, Any], moment: datetime
    ) -> ReconcileDiff:
        """对端有记录但链未闭环。"""
        return ReconcileDiff(
            bag_no=side["bag_no"],
            diff_type=DIFF_RECORD_BUT_CHAIN_NOT_CLOSED,
            detail=(
                "EMR 侧有这条记录，但链状态还停在「%s」——"
                "我方没记上闭环，系统不替人推进：先核对这条记录是谁写的、"
                "写对没有" % side["state"]
            ),
            action=ACTION_MANUAL_CHECK,
            action_note=(
                "人工核对：确认对端那条记录与本袋一致后，再人工推进链到闭环；"
                "若确认写回未成功，改走重放写回"
            ),
            at=moment,
            writeback_type=side["writeback_type"],
            request_no=side["request_no"],
            requesting_dept=side["requesting_dept"],
            target_resource_id=str(
                record.get("id")
                or record.get("resource_id")
                or record.get("record_id")
                or ""
            ),
            expected="链状态=已闭环（我方记了闭环）",
            actual=f"链状态={side['state']}，EMR 侧有 1 条记录",
        )

    def _field_diffs(
        self,
        side: Mapping[str, Any],
        record: Mapping[str, Any],
        moment: datetime,
    ) -> list[ReconcileDiff]:
        """字段逐项比对。**只比双方都有的字段**——对端没回的字段不算不一致。"""
        diffs: list[ReconcileDiff] = []
        expected_values = {
            "request_no": side["request_no"],
            "requesting_dept": side["requesting_dept"],
            "record_kind": self._expected_record_kind(side),
            "config_version": side["config_version"],
        }
        for item in RECONCILE_COMPARE_FIELDS:
            if item.name not in record:
                continue
            actual_value = record.get(item.name)
            expected_value = expected_values.get(item.name, "")
            if item.kind == "int":
                same = _as_int(expected_value) == _as_int(actual_value)
                expected_text = str(_as_int(expected_value))
                actual_text = str(_as_int(actual_value))
            else:
                expected_text = str(expected_value or "").strip()
                actual_text = str(actual_value or "").strip()
                same = expected_text == actual_text
            if same:
                continue
            diffs.append(
                ReconcileDiff(
                    bag_no=side["bag_no"],
                    diff_type=DIFF_FIELD_MISMATCH,
                    detail=(
                        f"{item.label}两边对不上：我方是 {expected_text or '（空）'}，"
                        f"EMR 侧是 {actual_text or '（空）'}"
                    ),
                    action=ACTION_MARK_UNWRITABLE,
                    action_note=(
                        "标记为不可回写：对端已经存了这条记录，重放会被幂等键挡下；"
                        "差异要人工核对，不覆盖对端已有的那份"
                    ),
                    at=moment,
                    writeback_type=side["writeback_type"],
                    request_no=side["request_no"],
                    requesting_dept=side["requesting_dept"],
                    target_resource_id=str(
                        record.get("id")
                        or record.get("resource_id")
                        or record.get("record_id")
                        or ""
                    ),
                    field_name=item.name,
                    field_label=item.label,
                    expected=expected_text,
                    actual=actual_text,
                )
            )
        return diffs


def _as_int(value: Any) -> int:
    """转整数；转不动就 0（不猜）。"""
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


# ---------------------------------------------------------------------------
# 留痕
# ---------------------------------------------------------------------------


def write_reconcile_csv(report: ReconcileReport, path: Path) -> Path:
    """把对账结果落成 ``reports/reconcile-<日期>.csv``。

    列：袋号、差异类型、建议动作（必备三样），外加申请单号、申请科室、
    写回类型、字段路径、期望 / 实得、目标资源 id 与核对时刻。

    **一条差异一行**：字段不一致时每个对不上的字段各占一行——审核岗要按
    字段逐条核，不是一句「这条对不上」。
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=RECONCILE_CSV_COLUMNS)
        writer.writeheader()
        for diff in report.diffs:
            row = diff.to_dict()
            writer.writerow({key: row.get(key, "") for key in RECONCILE_CSV_COLUMNS})
    return path
