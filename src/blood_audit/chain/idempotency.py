"""幂等键与重复回传去重：键的定义、内容指纹、重复台账、内容冲突待裁定。

床旁网络不好就会重发。回传重发有两种味道，**处理方式不一样**：

* **同一份内容重发**（网络抖动重试、投递目录被扫了两遍）→ **只登记一次**，
  但重复事实**不能吞**：重复次数与两次到达的时间差要记进事件链，超阈值给提示；
* **同一环节、同一份内容却对不上**（两次观察值不一样）→ 判**内容冲突**，
  链挂起等人工裁定——系统手里没有第三条信息能判断哪一份是真的，猜错的那一次
  就是一条错误的审核记录。

幂等键的定义（与状态机层同一套口径）：

* **回传**：``袋号 + 环节序号`` → ``BT-2026-0001:stage:7``
* **发血**：``袋号 + 发血事件号`` → ``BT-2026-0001:dispense:DISP-1``

键上落**唯一索引**（见 :mod:`blood_audit.stream.store` 的 ``idempotency_key``
表）：同一键在库里只能有一行，第二个进程再登记同一条会被数据库挡下。

**内容指纹怎么算**：只算这一环的**业务事实**（这一环的时间、责任人、观察值），
不算到达时间、不算来源行号、不算节点备注——那三样每次重发都不一样，拿它们
算指纹会把每一次重发都误判成「内容变了」。观察值按**去重后排序**算，
所以同一份观察重复登记不会改变指纹；值变了才会。
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Mapping

__all__ = [
    "CONFLICT_CODE",
    "DUPLICATE_HINT_THRESHOLD",
    "IDEMPOTENCY_CODES",
    "KIND_DISPENSE",
    "KIND_SKIP",
    "KIND_STAGE",
    "REGISTRY_KEY",
    "STAGE_CONTENT_FIELDS",
    "STATUS_CONFLICT",
    "STATUS_DUPLICATE",
    "STATUS_REGISTERED",
    "IdempotencyConflict",
    "IdempotencyDecision",
    "IdempotencyRecord",
    "IdempotencyRegistry",
    "content_hash",
    "dispense_key",
    "duplicate_hint",
    "observation_digest",
    "stage_content",
    "stage_key",
]


#: 幂等键的种类
KIND_STAGE = "stage"  # 环节回传
KIND_DISPENSE = "dispense"  # 发血事件
KIND_SKIP = "skip"  # 跳环留痕

#: 幂等台账在袋链上的存放位置（``chain.fields`` 里的键）。
#:
#: 放这里是为了**跟着链一起落库**：链序列化时台账跟着走，重启后重复回传
#: 仍然命中同一把键。
REGISTRY_KEY = "idempotency"

#: 登记结论
STATUS_REGISTERED = "registered"  # 首次登记
STATUS_DUPLICATE = "duplicate"  # 命中键且内容一致 → 只登记一次
STATUS_CONFLICT = "conflict"  # 命中键但内容不一致 → 挂起等人工裁定

#: 内容冲突的错误码（固定，可断言）
CONFLICT_CODE = "E_IDEMPOTENCY_CONTENT_CONFLICT"

#: 重复回传达到多少次开始给提示（可由环境变量覆盖）
DUPLICATE_HINT_THRESHOLD = 3

#: 幂等相关的错误码表（错误码在册，便于界面与接口按码取文案）
IDEMPOTENCY_CODES: dict[str, dict[str, str]] = {
    CONFLICT_CODE: {
        "code": CONFLICT_CODE,
        "message": "同一幂等键的回传内容与首次登记不一致，链挂起等人工裁定",
        "hint": (
            "两次回传内容对不上：可能是漏改后重发，也可能是发错了袋。"
            "请责任科室核实后再裁定，系统不自动取任何一边"
        ),
        "action": "挂起待裁定",
    },
}

#: 环节名 → 该环业务事实的规范字段名（``stages.yaml`` 的 ``time_field`` 口径）。
#:
#: 环节名是**院内口径**（本院可增减改名），字段名是**规范字段**——两者分开，
#: 改名时指纹口径不跟着漂。
STAGE_CONTENT_FIELDS: dict[str, tuple[str, ...]] = {
    "用血申请": ("request_at", "request_no", "reason_code"),
    "输血治疗知情同意": ("consent_signed_at", "consent_signed_by"),
    "适应证判断": (
        "indication_approved_at",
        "indication_approved_by",
        "indication_reason_code",
    ),
    "配血": ("crossmatch_result",),
    "取血发血": ("issued_at", "issued_by"),
    "临床输血": (
        "procedure_started_at",
        "procedure_ended_at",
        "procedure_performed_by",
    ),
    "输血中观察": (),
    "输血后管理": ("post_management_at", "post_management_by"),
    "临床用血审核": ("audit_at", "audit_by"),
}


# ---------------------------------------------------------------------------
# 键与指纹
# ---------------------------------------------------------------------------


def stage_key(bag_no: str, seq: int) -> str:
    """回传幂等键：袋号 + 环节序号。"""
    return f"{bag_no}:stage:{int(seq)}"


def dispense_key(bag_no: str, event_no: str) -> str:
    """发血幂等键：袋号 + 发血事件号。"""
    return f"{bag_no}:dispense:{str(event_no).strip()}"


def content_hash(content: Any) -> str:
    """内容指纹：规范 JSON → sha256 前 16 位。

    同一份内容永远算出同一个指纹；内容里任何一个值变了，指纹就变。
    """
    payload = json.dumps(
        _canonical(content), ensure_ascii=False, sort_keys=True, default=str
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def duplicate_hint(count: int, threshold: int | None = None) -> str:
    """重复回传超阈值时给一句提示（没超返回空串）。

    提示只说**现象与下一步**，不替人下结论——是不是真的重发，责任科室自己看。
    """
    limit = _hint_threshold() if threshold is None else int(threshold)
    if count < limit:
        return ""
    return (
        f"同一环节已重复回传 {count} 次（阈值 {limit} 次），"
        "请核实是床旁网络重试还是重复填报，确认后在受理台上销号"
    )


def _hint_threshold() -> int:
    raw = os.environ.get("BLOOD_DUPLICATE_HINT_THRESHOLD", "").strip()
    if raw.isdigit() and int(raw) > 0:
        return int(raw)
    return DUPLICATE_HINT_THRESHOLD


def observation_digest(chain: Any) -> list[list[str]]:
    """输中观察的内容摘要：**去重后排序**。

    同一份观察重复登记（重发）不改变摘要；观察值变了才改变。
    """
    rows: set[tuple[str, str, str, str]] = set()
    for item in getattr(chain, "observations", []) or []:
        observed_at = getattr(item, "observed_at", None)
        rows.add(
            (
                str(getattr(item, "item", "") or ""),
                str(getattr(item, "value", "") or ""),
                observed_at.isoformat(sep=" ") if isinstance(observed_at, datetime) else "",
                str(getattr(item, "recorder", "") or ""),
            )
        )
    return [list(row) for row in sorted(rows)]


def stage_content(chain: Any, spec: Any) -> dict[str, Any]:
    """某一环的**业务事实**摘要（指纹的输入）。

    只取这一环该有的事实：环节配置里的 ``time_field`` / ``end_time_field``，
    加上按环节名兜底的规范字段；输中观察这一环取观察摘要。

    **到达时间、来源行号、节点备注都不算**——那三样每次重发都不一样。
    """
    names: set[str] = set()
    time_field = str(getattr(spec, "time_field", "") or "")
    end_field = str(getattr(spec, "end_time_field", "") or "")
    if time_field:
        names.add(time_field)
    if end_field:
        names.add(end_field)
    stage_name = str(getattr(spec, "stage", "") or "")
    names.update(STAGE_CONTENT_FIELDS.get(stage_name, ()))

    content: dict[str, Any] = {}
    for name in sorted(names):
        content[name] = _field_value(chain, name)

    required_items = tuple(getattr(spec, "required_observation_items", ()) or ())
    if required_items or stage_name == "输血中观察":
        content["observations"] = observation_digest(chain)
    return content


def _field_value(chain: Any, name: str) -> Any:
    fields = getattr(chain, "fields", {}) or {}
    value = fields.get(name)
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if value is None:
        return ""
    return value


def _canonical(value: Any) -> Any:
    """把内容折成可稳定序列化的形态（排序、去 datetime）。"""
    if isinstance(value, Mapping):
        return {
            str(key): _canonical(val)
            for key, val in sorted(value.items(), key=lambda kv: str(kv[0]))
        }
    if isinstance(value, (list, tuple)):
        return [_canonical(item) for item in value]
    if isinstance(value, set):
        rendered = [_canonical(item) for item in value]
        return sorted(
            rendered,
            key=lambda item: json.dumps(item, ensure_ascii=False, sort_keys=True, default=str),
        )
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def _iso(value: datetime | None) -> str:
    return value.isoformat(sep=" ") if value else ""


def _as_dt(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str) and value.strip():
        try:
            return datetime.fromisoformat(value.strip())
        except ValueError:
            return None
    return None


# ---------------------------------------------------------------------------
# 台账记录
# ---------------------------------------------------------------------------


@dataclass
class IdempotencyRecord:
    """一把幂等键的登记记录。

    ``content_hash`` 是**首次登记**那一份内容的指纹——后续同键到达都跟它比。
    """

    key: str
    kind: str = KIND_STAGE
    bag_no: str = ""
    seq: int = 0
    event_no: str = ""
    content_hash: str = ""
    node_id: str = ""
    first_seen_at: datetime | None = None
    last_seen_at: datetime | None = None
    repeat_count: int = 0
    status: str = STATUS_REGISTERED
    arrivals: list[str] = field(default_factory=list)
    conflict: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "kind": self.kind,
            "bag_no": self.bag_no,
            "seq": self.seq,
            "event_no": self.event_no,
            "content_hash": self.content_hash,
            "node_id": self.node_id,
            "first_seen_at": _iso(self.first_seen_at),
            "last_seen_at": _iso(self.last_seen_at),
            "repeat_count": self.repeat_count,
            "status": self.status,
            "arrivals": list(self.arrivals),
            "conflict": dict(self.conflict),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "IdempotencyRecord":
        return cls(
            key=str(payload.get("key") or ""),
            kind=str(payload.get("kind") or KIND_STAGE),
            bag_no=str(payload.get("bag_no") or ""),
            seq=int(payload.get("seq") or 0),
            event_no=str(payload.get("event_no") or ""),
            content_hash=str(payload.get("content_hash") or ""),
            node_id=str(payload.get("node_id") or ""),
            first_seen_at=_as_dt(payload.get("first_seen_at")),
            last_seen_at=_as_dt(payload.get("last_seen_at")),
            repeat_count=int(payload.get("repeat_count") or 0),
            status=str(payload.get("status") or STATUS_REGISTERED),
            arrivals=[str(item) for item in (payload.get("arrivals") or [])],
            conflict=dict(payload.get("conflict") or {}),
        )


@dataclass
class IdempotencyConflict:
    """一条**内容冲突**：同键但两次内容对不上，等人工裁定。"""

    request_id: str
    key: str
    bag_no: str = ""
    seq: int = 0
    event_no: str = ""
    stage: str = ""
    first_content_hash: str = ""
    conflict_content_hash: str = ""
    first_seen_at: datetime | None = None
    conflict_at: datetime | None = None
    repeat_count: int = 1
    responsible_dept: str = ""
    responsible_staff: str = ""
    status: str = "pending"
    resolved_at: datetime | None = None
    decision: dict[str, Any] = field(default_factory=dict)

    @property
    def pending(self) -> bool:
        return self.status == "pending"

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "key": self.key,
            "bag_no": self.bag_no,
            "seq": self.seq,
            "event_no": self.event_no,
            "stage": self.stage,
            "first_content_hash": self.first_content_hash,
            "conflict_content_hash": self.conflict_content_hash,
            "first_seen_at": _iso(self.first_seen_at),
            "conflict_at": _iso(self.conflict_at),
            "repeat_count": self.repeat_count,
            "responsible_dept": self.responsible_dept,
            "responsible_staff": self.responsible_staff,
            "status": self.status,
            "resolved_at": _iso(self.resolved_at),
            "decision": dict(self.decision),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "IdempotencyConflict":
        return cls(
            request_id=str(payload.get("request_id") or ""),
            key=str(payload.get("key") or ""),
            bag_no=str(payload.get("bag_no") or ""),
            seq=int(payload.get("seq") or 0),
            event_no=str(payload.get("event_no") or ""),
            stage=str(payload.get("stage") or ""),
            first_content_hash=str(payload.get("first_content_hash") or ""),
            conflict_content_hash=str(payload.get("conflict_content_hash") or ""),
            first_seen_at=_as_dt(payload.get("first_seen_at")),
            conflict_at=_as_dt(payload.get("conflict_at")),
            repeat_count=int(payload.get("repeat_count") or 1),
            responsible_dept=str(payload.get("responsible_dept") or ""),
            responsible_staff=str(payload.get("responsible_staff") or ""),
            status=str(payload.get("status") or "pending"),
            resolved_at=_as_dt(payload.get("resolved_at")),
            decision=dict(payload.get("decision") or {}),
        )


@dataclass
class IdempotencyDecision:
    """一次登记的结论。"""

    key: str
    status: str
    record: IdempotencyRecord
    content_hash: str = ""
    duplicate_count: int = 0
    first_node_id: str = ""
    first_seen_at: datetime | None = None
    last_seen_at: datetime | None = None
    arrival_delta_seconds: int | None = None
    hint: str = ""
    conflict: dict[str, Any] = field(default_factory=dict)

    @property
    def registered(self) -> bool:
        return self.status == STATUS_REGISTERED

    @property
    def duplicate(self) -> bool:
        return self.status == STATUS_DUPLICATE

    @property
    def conflicted(self) -> bool:
        return self.status == STATUS_CONFLICT

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "status": self.status,
            "content_hash": self.content_hash,
            "duplicate_count": self.duplicate_count,
            "first_node_id": self.first_node_id,
            "first_seen_at": _iso(self.first_seen_at),
            "last_seen_at": _iso(self.last_seen_at),
            "arrival_delta_seconds": self.arrival_delta_seconds,
            "hint": self.hint,
            "conflict": dict(self.conflict),
        }


# ---------------------------------------------------------------------------
# 台账
# ---------------------------------------------------------------------------


class IdempotencyRegistry:
    """幂等台账：键 → 首次登记 + 重复计数 + 到达时间。

    台账是**跟着链走**的（落在 ``chain.fields['idempotency']``），所以重启、
    重放、跨进程都对得上同一把键。进程内加锁：受理台是多线程的，床旁投递
    目录监听与 SSE 回传可能同时登记同一把键。
    """

    def __init__(self, payload: Mapping[str, Any] | None = None) -> None:
        self._lock = threading.RLock()
        self._records: dict[str, IdempotencyRecord] = {}
        self._conflicts: dict[str, IdempotencyConflict] = {}
        if payload:
            self.load(payload)

    # -- 读 ---------------------------------------------------------------

    def get(self, key: str) -> IdempotencyRecord | None:
        with self._lock:
            return self._records.get(key)

    def records(self) -> list[IdempotencyRecord]:
        with self._lock:
            return sorted(self._records.values(), key=lambda item: item.key)

    def conflict_for(self, key: str) -> IdempotencyConflict | None:
        with self._lock:
            return self._conflicts.get(key)

    def pending_conflicts(self) -> list[IdempotencyConflict]:
        with self._lock:
            return [item for item in self._conflicts.values() if item.pending]

    def duplicate_total(self) -> int:
        """整条链上被幂等拦下的重复次数合计。"""
        with self._lock:
            return sum(item.repeat_count for item in self._records.values())

    # -- 写 ---------------------------------------------------------------

    def register(
        self,
        key: str,
        *,
        kind: str = KIND_STAGE,
        bag_no: str = "",
        content: Any = None,
        at: datetime | None = None,
        seq: int = 0,
        event_no: str = "",
        node_id: str = "",
        stage: str = "",
        responsible_dept: str = "",
        responsible_staff: str = "",
    ) -> IdempotencyDecision:
        """登记一次到达。

        * 键**没见过** → 首次登记，返回 ``registered``；
        * 键见过且**内容一致** → 只登记一次，返回 ``duplicate``（带重复计数与
          到达时间差）；
        * 键见过但**内容不一致** → 返回 ``conflict``，并挂起一条待裁定请求
          （**不自动取任何一边**）。
        """
        moment = at or datetime.now()
        digest = content_hash(content)
        with self._lock:
            record = self._records.get(key)
            if record is None:
                record = IdempotencyRecord(
                    key=key,
                    kind=kind,
                    bag_no=bag_no,
                    seq=seq,
                    event_no=event_no,
                    content_hash=digest,
                    node_id=node_id,
                    first_seen_at=moment,
                    last_seen_at=moment,
                    repeat_count=0,
                    status=STATUS_REGISTERED,
                    arrivals=[_iso(moment)],
                )
                self._records[key] = record
                return IdempotencyDecision(
                    key=key,
                    status=STATUS_REGISTERED,
                    record=record,
                    content_hash=digest,
                    duplicate_count=0,
                    first_node_id=node_id,
                    first_seen_at=moment,
                    last_seen_at=moment,
                )

            record.repeat_count += 1
            record.last_seen_at = moment
            record.arrivals.append(_iso(moment))
            delta = (
                int((moment - record.first_seen_at).total_seconds())
                if record.first_seen_at
                else None
            )

            if record.content_hash == digest:
                # 同一份内容重发 → 只登记一次，但重复事实留痕
                return IdempotencyDecision(
                    key=key,
                    status=STATUS_DUPLICATE,
                    record=record,
                    content_hash=digest,
                    duplicate_count=record.repeat_count,
                    first_node_id=record.node_id,
                    first_seen_at=record.first_seen_at,
                    last_seen_at=moment,
                    arrival_delta_seconds=delta,
                    hint=duplicate_hint(record.repeat_count),
                )

            # 同键不同内容 → 内容冲突，挂起等人工裁定
            record.status = STATUS_CONFLICT
            conflict = self._conflicts.get(key)
            if conflict is None:
                conflict = IdempotencyConflict(
                    request_id=f"{key}:conflict",
                    key=key,
                    bag_no=bag_no or record.bag_no,
                    seq=seq or record.seq,
                    event_no=event_no or record.event_no,
                    stage=stage,
                    first_content_hash=record.content_hash,
                    conflict_content_hash=digest,
                    first_seen_at=record.first_seen_at,
                    conflict_at=moment,
                    repeat_count=1,
                    responsible_dept=responsible_dept,
                    responsible_staff=responsible_staff,
                )
                self._conflicts[key] = conflict
            else:
                conflict.repeat_count += 1
                conflict.conflict_at = moment
            record.conflict = conflict.to_dict()
            return IdempotencyDecision(
                key=key,
                status=STATUS_CONFLICT,
                record=record,
                content_hash=digest,
                duplicate_count=record.repeat_count,
                first_node_id=record.node_id,
                first_seen_at=record.first_seen_at,
                last_seen_at=moment,
                arrival_delta_seconds=delta,
                hint=duplicate_hint(record.repeat_count),
                conflict=conflict.to_dict(),
            )

    def resolve(
        self,
        key: str,
        *,
        keep: str = "first",
        decided_by: str = "",
        reason: str = "",
        at: datetime | None = None,
    ) -> IdempotencyDecision:
        """裁定一条内容冲突。

        ``keep='first'`` 保留首次登记的内容，``keep='latest'`` 采信后到的那一份。
        裁定必须带**裁定人 + 理由**——只有结论没有理由，事后没法复核。
        """
        moment = at or datetime.now()
        with self._lock:
            record = self._records.get(key)
            conflict = self._conflicts.get(key)
            if record is None or conflict is None:
                raise KeyError(f"没有待裁定的幂等冲突：{key}")
            if not decided_by.strip() or not reason.strip():
                raise ValueError("裁定必须写明裁定人与理由")
            if keep not in {"first", "latest"}:
                raise ValueError(f"未知的裁定取值：{keep}")

            if keep == "latest":
                record.content_hash = conflict.conflict_content_hash
            conflict.status = "resolved"
            conflict.resolved_at = moment
            conflict.decision = {
                "keep": keep,
                "decided_by": decided_by.strip(),
                "reason": reason.strip(),
                "at": _iso(moment),
                "content_hash": record.content_hash,
            }
            record.status = STATUS_REGISTERED
            record.conflict = conflict.to_dict()
            return IdempotencyDecision(
                key=key,
                status=STATUS_REGISTERED,
                record=record,
                content_hash=record.content_hash,
                duplicate_count=record.repeat_count,
                first_node_id=record.node_id,
                first_seen_at=record.first_seen_at,
                last_seen_at=record.last_seen_at,
                conflict=conflict.to_dict(),
            )

    # -- 序列化 -----------------------------------------------------------

    def to_payload(self) -> dict[str, Any]:
        """可落进 ``chain.fields`` 的形态（跟着链一起落库）。"""
        with self._lock:
            return {
                "records": {
                    key: record.to_dict() for key, record in self._records.items()
                },
                "conflicts": {
                    key: conflict.to_dict() for key, conflict in self._conflicts.items()
                },
            }

    def load(self, payload: Mapping[str, Any]) -> None:
        """从 ``chain.fields`` 的形态复原台账。"""
        with self._lock:
            records = payload.get("records")
            if isinstance(records, Mapping):
                for key, item in records.items():
                    if isinstance(item, Mapping):
                        self._records[str(key)] = IdempotencyRecord.from_dict(item)
            conflicts = payload.get("conflicts")
            if isinstance(conflicts, Mapping):
                for key, item in conflicts.items():
                    if isinstance(item, Mapping):
                        self._conflicts[str(key)] = IdempotencyConflict.from_dict(item)
