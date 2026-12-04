"""床旁投递目录监听：批次幂等 · 半截文件不受理 · 归档与回执。

输血科的既有做法是「把床旁输血记录回传单丢进共享目录，信息科或输血科自己
再收一遍」。本模块把这个动作变成**可运营的通道**：

    投递目录 data/inbox/
        ├── 床旁回传-20260103.xlsx        ← 床旁丢进来的（监听这一层）
        ├── processed/                     ← 已受理归档（旁挂 .receipt.json 回执）
        ├── rejected/                      ← 拒收（扩展名不认得 / 表头认不出）
        └── held/                          ← 挂起（同一批次内容不同 / 连续未写完）

四条纪律：

**① 批次幂等。** 一批投递表只登记一次。批次号优先取表里带的「批次号」栏；
表里没有就由「文件名 + 内容哈希」派生。同一个批次再投一次 → 回执与结果里
回显「**已接收过**」，**不产生第二条链**。同一批次号却带来**内容不同**的
表 → 不覆盖、不合并，挂起等人工裁定（``E_INBOX_BATCH_CONFLICT``）——猜错的
代价太大，两份都留着让人看。

**② 半截文件不受理。** 床旁常用共享盘拷贝，文件还在写时目录里就已经能看到它。
所以文件**连续两轮大小不变**才受理：第一轮见到只记下大小与时间，等下一轮
确认没再长。连续三轮仍在长大 → 报错并挂起（``E_INBOX_FILE_UNSTABLE``）。

**③ 归档与回执。** 受理完成的表移到 ``processed/``，旁挂一份回执
（``.receipt.json``）：条数、袋号、失败数、失败原因——床旁与输血科对着回执
就知道这张表哪几格没填、哪一袋有问题，不用再翻原表。

**④ 失败不静默。** 认不出的格式、认不出的表头、同批次内容冲突，各有固定错误码
与处置动作；文件不会凭空消失——要么归档并附回执，要么移进 ``rejected/`` /
``held/`` 并附错误说明。

回执里的值一律过脱敏器：患者姓名与住院号不会因为「写个回执」就漏出去。
"""

from __future__ import annotations

import hashlib
import json
import shutil
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from sqlalchemy import (
    Boolean,
    DateTime,
    Integer,
    String,
    Text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker

from ..errors import IngestError
from ..models import BagChain, assert_redacted
from .fieldcheck import validate_chain
from .file_adapter import build_chains
from .file_adapter import source_layout as file_source_layout
from .redact import scrub_values

__all__ = [
    "ACCEPTED_SUFFIXES",
    "ARCHIVE_DIRNAME",
    "BATCH_COLUMN_NAMES",
    "BATCH_CONFLICT_CODE",
    "DeliveryBatchBagRow",
    "DeliveryBatchLedger",
    "DeliveryBatchRow",
    "DeliveryFileOutcome",
    "DeliveryInboxObservationRow",
    "DeliveryInboxWatcher",
    "DeliveryPollReport",
    "HELD_DIRNAME",
    "INGEST_FAILED_CODE",
    "IGNORED_SUFFIXES",
    "PROCESSED_DIRNAME",
    "RECEIPT_SUFFIX",
    "REJECTED_DIRNAME",
    "UNSTABLE_CODE",
    "UNSTABLE_ROUNDS",
    "UNSUPPORTED_FORMAT_CODE",
    "derive_batch_id",
    "explicit_batch_no",
]


#: 认的投递表扩展名（与 :mod:`blood_audit.ingest.file_adapter` 一致）。
ACCEPTED_SUFFIXES: frozenset[str] = frozenset({".csv", ".txt", ".xlsx", ".xlsm"})

#: 临时文件后缀：拷贝进行中的中间产物，**不看也不报**（它们不是投递表）。
IGNORED_SUFFIXES: frozenset[str] = frozenset(
    {".tmp", ".part", ".partial", ".crdownload", ".download"}
)

#: 回执与错误说明的旁挂后缀。
RECEIPT_SUFFIX = ".receipt.json"
ERROR_SUFFIX = ".error.json"

#: 归档 / 拒收 / 挂起三个子目录（相对投递目录）。
PROCESSED_DIRNAME = "processed"
REJECTED_DIRNAME = "rejected"
HELD_DIRNAME = "held"

#: 连续多少轮仍未稳定就挂起（**三轮**）。
UNSTABLE_ROUNDS = 3

#: 固定错误码（与 :data:`blood_audit.errors.INGEST_ERROR_CODES` 一致）。
UNSUPPORTED_FORMAT_CODE = "E_FILE_UNSUPPORTED_FORMAT"
BATCH_CONFLICT_CODE = "E_INBOX_BATCH_CONFLICT"
UNSTABLE_CODE = "E_INBOX_FILE_UNSTABLE"
#: 收到了但接不进主链（回调失败）。表不落账，人来处理完重投即可。
INGEST_FAILED_CODE = "E_INBOX_INGEST_FAILED"

#: 「这批之前收过」的回显文案。批次幂等的**用户可见**结果就是这一句。
RECEIVED_BEFORE_TEXT = "已接收过"

#: 投递表里「批次号」这一栏可能叫什么（表头原样匹配）。
BATCH_COLUMN_NAMES: frozenset[str] = frozenset(
    {"批次号", "批次编号", "批次", "回传批次号", "batch_no", "batch_id"}
)


# ---------------------------------------------------------------------------
# 台账
# ---------------------------------------------------------------------------


class _InboxBase(DeclarativeBase):
    pass


class DeliveryBatchRow(_InboxBase):
    """一批投递表的登记记录（**一批一行**）。

    ``batch_id`` 是主键——**同一批次只登记一次**这条纪律落在数据库结构上，
    不是靠上层「记得别写重复」。重复投递会把 ``delivery_count`` 加一（重复
    事实留痕），但**不再产生第二条登记**。
    """

    __tablename__ = "delivery_batch"

    batch_id: Mapped[str] = mapped_column(String(160), primary_key=True)
    source_name: Mapped[str] = mapped_column(String(255), default="")
    content_sha256: Mapped[str] = mapped_column(String(64), default="", index=True)
    status: Mapped[str] = mapped_column(String(32), default="accepted")
    received_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    row_count: Mapped[int] = mapped_column(Integer, default=0)
    bag_count: Mapped[int] = mapped_column(Integer, default=0)
    failure_count: Mapped[int] = mapped_column(Integer, default=0)
    bag_nos_json: Mapped[str] = mapped_column(Text, default="[]")
    receipt_path: Mapped[str] = mapped_column(Text, default="")
    archive_path: Mapped[str] = mapped_column(Text, default="")
    delivery_count: Mapped[int] = mapped_column(Integer, default=1)
    note: Mapped[str] = mapped_column(Text, default="")


class DeliveryBatchBagRow(_InboxBase):
    """一个批次里登记过的一袋（**一袋一行**）。

    主键是 ``(batch_id, bag_no)``——**同一批里的同一袋只登记一次**，这条
    纪律同样落在数据库结构上：重复投递撞唯一键就写不进去，链不会凭空多出
    第二条。
    """

    __tablename__ = "delivery_batch_bag"

    batch_id: Mapped[str] = mapped_column(String(160), primary_key=True)
    bag_no: Mapped[str] = mapped_column(String(64), primary_key=True)
    source_row: Mapped[int] = mapped_column(Integer, default=0)
    registered_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class DeliveryInboxObservationRow(_InboxBase):
    """投递目录里一个候选文件的观察记录（**半截文件判定靠它**）。

    记下这一轮看到的大小与时间；下一轮大小变了 → 文件还在写；连续几轮都没变
    → 写完了，可以受理。``unstable_rounds`` 连续累加到 :data:`UNSTABLE_ROUNDS`
    就挂起。
    """

    __tablename__ = "delivery_inbox_observation"

    file_name: Mapped[str] = mapped_column(String(255), primary_key=True)
    size: Mapped[int] = mapped_column(Integer, default=0)
    mtime_ns: Mapped[int] = mapped_column(Integer, default=0)
    unstable_rounds: Mapped[int] = mapped_column(Integer, default=0)
    first_seen_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class DeliveryBatchLedger:
    """投递批次的登记台账 + 候选文件的观察记录。

    挂在受理台**同一个引擎**上（与事件流、审计链共用连接池）：批次台账、袋链
    状态与事件要能一起提交——「表收了但账没记上」是最难查的那种错。

    参数
    ----
    engine:
        SQLAlchemy 引擎。开发与测试用 SQLite，生产换 PostgreSQL，只改连接串。
    """

    def __init__(self, engine: Any) -> None:
        self._engine = engine
        _InboxBase.metadata.create_all(engine)
        self._sessionmaker = sessionmaker(
            bind=engine, expire_on_commit=False, future=True
        )

    @property
    def engine(self) -> Any:
        return self._engine

    def session(self) -> Session:
        return self._sessionmaker()

    def close(self) -> None:
        self._engine.dispose()

    # -- 批次 -------------------------------------------------------------

    def get_batch(self, batch_id: str) -> DeliveryBatchRow | None:
        with self.session() as session:
            return session.get(DeliveryBatchRow, batch_id)

    def record_batch(
        self,
        *,
        batch_id: str,
        source_name: str,
        content_sha256: str,
        received_at: datetime,
        row_count: int,
        bag_count: int,
        failure_count: int,
        bag_nos: Sequence[str],
        receipt_path: str,
        archive_path: str,
        note: str = "",
    ) -> DeliveryBatchRow:
        """登记一批（**只登记一次**：主键冲突即视为重复，不覆盖原记录）。"""
        with self.session() as session, session.begin():
            row = session.get(DeliveryBatchRow, batch_id)
            if row is None:
                row = DeliveryBatchRow(batch_id=batch_id)
                session.add(row)
            row.source_name = source_name
            row.content_sha256 = content_sha256
            row.status = "accepted"
            row.received_at = received_at
            row.last_seen_at = received_at
            row.row_count = row_count
            row.bag_count = bag_count
            row.failure_count = failure_count
            row.bag_nos_json = json.dumps(list(bag_nos), ensure_ascii=False)
            row.receipt_path = receipt_path
            row.archive_path = archive_path
            row.note = note
            session.flush()
            return row

    def note_redelivery(
        self, batch_id: str, seen_at: datetime, note: str = ""
    ) -> DeliveryBatchRow | None:
        """同一批次又来了一次：**不新建登记**，只把重复次数加一。"""
        with self.session() as session, session.begin():
            row = session.get(DeliveryBatchRow, batch_id)
            if row is None:
                return None
            row.delivery_count = (row.delivery_count or 0) + 1
            row.last_seen_at = seen_at
            if note:
                row.note = note
            session.flush()
            return row

    def register_bag(
        self,
        *,
        batch_id: str,
        bag_no: str,
        source_row: int,
        registered_at: datetime,
    ) -> bool:
        """登记一袋。**同一批里的同一袋只登记一次**（撞主键即跳过）。

        返回是否**真的**登记了新的一行：重复投递时返回 ``False``——这就是
        「同批次重投不产生第二条链」在结构上的落点。
        """
        with self.session() as session, session.begin():
            existing = session.get(DeliveryBatchBagRow, (batch_id, bag_no))
            if existing is not None:
                return False
            session.add(
                DeliveryBatchBagRow(
                    batch_id=batch_id,
                    bag_no=bag_no,
                    source_row=source_row,
                    registered_at=registered_at,
                )
            )
            session.flush()
            return True

    def bag_rows(self, batch_id: str) -> list[DeliveryBatchBagRow]:
        """这个批次登记过的袋子（一袋一行，按登记顺序）。"""
        with self.session() as session:
            rows = (
                session.query(DeliveryBatchBagRow)
                .filter(DeliveryBatchBagRow.batch_id == batch_id)
                .order_by(DeliveryBatchBagRow.bag_no.asc())
                .all()
            )
            return list(rows)

    def registered_bag_count(self, batch_id: str) -> int:
        """这个批次一共登记了几袋（重复投递后**不该变**）。"""
        return len(self.bag_rows(batch_id))

    def note_rejected(
        self,
        *,
        file_name: str,
        content_sha256: str,
        seen_at: datetime,
        status: str,
        note: str,
    ) -> None:
        """记一笔「这个文件没受理」。

        批次号可能还没有（表都读不出来），因此这里按**文件名 + 内容哈希**登记
        一条状态行——重复扫描同一份坏文件不会刷屏，但事后能查清「这张表为什么
        没进系统」。

        键前缀用 ``attempt:`` 而**不是** ``file:``：``file:`` 是真批次的键
        （见 :func:`derive_batch_id`），两者共用一个命名空间的话，一次挂起
        会把同一张表后续的重投误判成「已接收过」——挂起的表就再也投不进来了。
        """
        batch_id = f"attempt:{file_name}:{content_sha256[:16]}"
        with self.session() as session, session.begin():
            row = session.get(DeliveryBatchRow, batch_id)
            if row is None:
                row = DeliveryBatchRow(batch_id=batch_id)
                session.add(row)
            row.source_name = file_name
            row.content_sha256 = content_sha256
            row.status = status
            row.last_seen_at = seen_at
            row.received_at = row.received_at or seen_at
            row.delivery_count = (row.delivery_count or 0) + 1
            row.note = note
            session.flush()

    def list_batches(self, limit: int = 50) -> list[DeliveryBatchRow]:
        """最近的批次登记（**含没受理的**：状态列说清是哪一类）。"""
        with self.session() as session:
            rows = (
                session.query(DeliveryBatchRow)
                .order_by(DeliveryBatchRow.last_seen_at.desc())
                .limit(max(1, int(limit)))
                .all()
            )
            return list(rows)

    # -- 候选文件观察 -----------------------------------------------------

    def get_observation(self, file_name: str) -> DeliveryInboxObservationRow | None:
        with self.session() as session:
            return session.get(DeliveryInboxObservationRow, file_name)

    def put_observation(
        self,
        *,
        file_name: str,
        size: int,
        mtime_ns: int,
        unstable_rounds: int,
        seen_at: datetime,
    ) -> DeliveryInboxObservationRow:
        with self.session() as session, session.begin():
            row = session.get(DeliveryInboxObservationRow, file_name)
            if row is None:
                row = DeliveryInboxObservationRow(file_name=file_name)
                session.add(row)
            row.size = size
            row.mtime_ns = mtime_ns
            row.unstable_rounds = unstable_rounds
            row.first_seen_at = row.first_seen_at or seen_at
            row.last_seen_at = seen_at
            session.flush()
            return row

    def clear_observation(self, file_name: str) -> None:
        with self.session() as session, session.begin():
            row = session.get(DeliveryInboxObservationRow, file_name)
            if row is not None:
                session.delete(row)


# ---------------------------------------------------------------------------
# 结果形态
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DeliveryFileOutcome:
    """一个投递文件在一轮扫描里的结论。

    ``status`` 取值：

    * ``accepted`` —— 已受理并归档（回执已写）；
    * ``duplicate`` —— 这一批**已接收过**，不重复登记；
    * ``deferred`` —— 文件还在写（或刚见到还没确认写完），下一轮再看；
    * ``held`` —— 挂起等人处理（批次内容冲突 / 连续多轮未写完）；
    * ``rejected`` —— 拒收（扩展名不认得 / 表头认不出）。
    """

    file_name: str
    status: str
    message: str = ""
    code: str = ""
    batch_id: str = ""
    row_count: int = 0
    bag_nos: tuple[str, ...] = ()
    failure_count: int = 0
    failures: tuple[dict[str, Any], ...] = ()
    receipt_path: str = ""
    archive_path: str = ""
    source_name: str = ""
    #: 受理出来的袋链。**只有 ``accepted`` 时有值**——重复投递不重复产出链，
    #: 拒收与挂起也没有链。调用方拿它把袋子接进主链（见
    #: :mod:`blood_audit.ingest.bedside_chain`）。不进 :meth:`to_dict`：
    #: 袋链是富对象，序列化留给主链那一步。
    chains: tuple[BagChain, ...] = field(default=(), repr=False, compare=False)

    @property
    def accepted(self) -> bool:
        return self.status == "accepted"

    @property
    def duplicate(self) -> bool:
        return self.status == "duplicate"

    def to_dict(self) -> dict[str, Any]:
        return {
            "file_name": self.file_name,
            "status": self.status,
            "message": self.message,
            "code": self.code,
            "batch_id": self.batch_id,
            "row_count": self.row_count,
            "bag_nos": list(self.bag_nos),
            "failure_count": self.failure_count,
            "failures": [dict(item) for item in self.failures],
            "receipt_path": self.receipt_path,
            "archive_path": self.archive_path,
        }


@dataclass
class DeliveryPollReport:
    """一轮扫描的运行摘要。"""

    scanned_at: datetime
    inbox_dir: str
    outcomes: list[DeliveryFileOutcome] = field(default_factory=list)

    def by_status(self, status: str) -> list[DeliveryFileOutcome]:
        return [item for item in self.outcomes if item.status == status]

    @property
    def accepted(self) -> list[DeliveryFileOutcome]:
        return self.by_status("accepted")

    @property
    def duplicates(self) -> list[DeliveryFileOutcome]:
        return self.by_status("duplicate")

    @property
    def deferred(self) -> list[DeliveryFileOutcome]:
        return self.by_status("deferred")

    @property
    def held(self) -> list[DeliveryFileOutcome]:
        return self.by_status("held")

    @property
    def rejected(self) -> list[DeliveryFileOutcome]:
        return self.by_status("rejected")

    @property
    def needs_attention(self) -> list[DeliveryFileOutcome]:
        """需要人工看一眼的（挂起 + 拒收）。"""
        return self.held + self.rejected

    def summary_text(self) -> str:
        return (
            f"投递目录扫描：受理 {len(self.accepted)} 张 · "
            f"已接收过 {len(self.duplicates)} 张 · "
            f"未写完 {len(self.deferred)} 张 · "
            f"挂起 {len(self.held)} 张 · "
            f"拒收 {len(self.rejected)} 张"
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "scanned_at": self.scanned_at.isoformat(sep=" "),
            "inbox_dir": self.inbox_dir,
            "counts": {
                "accepted": len(self.accepted),
                "duplicate": len(self.duplicates),
                "deferred": len(self.deferred),
                "held": len(self.held),
                "rejected": len(self.rejected),
            },
            "outcomes": [item.to_dict() for item in self.outcomes],
        }


# ---------------------------------------------------------------------------
# 批次号
# ---------------------------------------------------------------------------


def explicit_batch_no(table: Any) -> tuple[str, bool]:
    """从投递表的表头里取「批次号」栏。

    批次号是**投递通道自己的**概念（哪一次回传），不是袋链上的业务字段——
    所以这里直接看表头，不往共享字段词表里加（加了会让三种取数形态的字段
    对齐测试多出一个键，而袋链上并不需要这个字段）。

    返回 ``(批次号, 是否唯一)``：

    * 没有批次号栏 → ``("", True)``；
    * 一张表里只有一个批次号 → ``(值, True)``；
    * 一张表里混了多个批次号 → ``(第一个, False)``——这张表不是一批，此时
      不用它当批次号（由文件名 + 内容哈希派生），并在回执里说明。
    """
    index: int | None = None
    for position, name in enumerate(table.fields):
        if (name or "").strip() in BATCH_COLUMN_NAMES:
            index = position
            break
    if index is None:
        return "", True

    values: list[str] = []
    for row in table.rows:
        if index >= len(row):
            continue
        raw = str(row[index] or "").strip()
        if raw and raw not in values:
            values.append(raw)
    if not values:
        return "", True
    return values[0], len(values) == 1


def derive_batch_id(
    *,
    file_name: str,
    content_sha256: str,
    stated_batch_no: str = "",
    stated_is_unique: bool = True,
) -> str:
    """派生批次号。

    * 表里带了**唯一**的批次号 → ``batch:<批次号>``（换文件名重投也认得出）；
    * 否则 → ``file:<文件名>:<内容哈希前 16 位>``。
    """
    if stated_batch_no and stated_is_unique:
        return f"batch:{stated_batch_no}"
    return f"file:{file_name}:{content_sha256[:16]}"


# ---------------------------------------------------------------------------
# 监听器
# ---------------------------------------------------------------------------


class DeliveryInboxWatcher:
    """床旁投递目录监听器。

    参数
    ----
    inbox_dir:
        投递目录（默认 ``data/inbox``）。监听这一层；``processed/`` /
        ``rejected/`` / ``held/`` 三个子目录不参与扫描。
    ledger:
        批次台账（挂受理台同一个引擎上）。
    clock:
        时钟钩子（测试里固定时间用）。
    sink:
        受理成功的回调，签名 ``(chains, file_name, batch_id) -> None``。**受理
        不是终点**：袋子要接进主链（判定、时限、告警），接在哪由调用方决定
        ——监听器只管「收表、登记批次、归档、回执」，不进主链的活。

        回调在**归档之前**调用：回调失败时表还躺在投递目录里，下一轮会重试；
        回调成功才归档落账。表不会因为接链失败而凭空消失。
    """

    def __init__(
        self,
        inbox_dir: Path | str,
        *,
        ledger: DeliveryBatchLedger,
        clock: Callable[[], datetime] | None = None,
        sink: Callable[[Sequence[BagChain], str, str], None] | None = None,
    ) -> None:
        self.inbox = Path(inbox_dir)
        self.ledger = ledger
        self._clock = clock or datetime.now
        self._sink = sink

    # -- 目录 -------------------------------------------------------------

    @property
    def processed_dir(self) -> Path:
        return self.inbox / PROCESSED_DIRNAME

    @property
    def rejected_dir(self) -> Path:
        return self.inbox / REJECTED_DIRNAME

    @property
    def held_dir(self) -> Path:
        return self.inbox / HELD_DIRNAME

    def ensure_dirs(self) -> None:
        """建好投递目录与三个归档子目录（运维不用先手工建目录）。"""
        for path in (
            self.inbox,
            self.processed_dir,
            self.rejected_dir,
            self.held_dir,
        ):
            path.mkdir(parents=True, exist_ok=True)

    # -- 主路径 -----------------------------------------------------------

    def poll(self) -> DeliveryPollReport:
        """扫一遍投递目录，把能受理的表受理掉。

        **一个坏文件不让整轮扫描停摆**：单张表处理出意外错误时，它自己被
        记成「处理失败」，其余表照常受理。
        """
        moment = self._clock()
        self.ensure_dirs()
        report = DeliveryPollReport(scanned_at=moment, inbox_dir=str(self.inbox))
        for path in sorted(self.inbox.iterdir()):
            if not path.is_file():
                continue
            if self._is_ignored(path):
                continue
            try:
                report.outcomes.append(self._handle(path, moment))
            except Exception as exc:  # noqa: BLE001 - 监听器不许被一个坏文件带崩
                report.outcomes.append(
                    DeliveryFileOutcome(
                        file_name=path.name,
                        status="rejected",
                        message=f"这张表处理时出了意外错误：{exc}",
                        code=INGEST_FAILED_CODE,
                        source_name=path.name,
                    )
                )
        return report

    def _is_ignored(self, path: Path) -> bool:
        """临时文件与本产品自己的旁挂文件：**不看也不报**。"""
        name = path.name
        if name.startswith(".") or name.startswith("~$"):
            return True
        if name.endswith(RECEIPT_SUFFIX) or name.endswith(ERROR_SUFFIX):
            return True
        return path.suffix.lower() in IGNORED_SUFFIXES

    def _handle(self, path: Path, moment: datetime) -> DeliveryFileOutcome:
        """处理一个候选文件。"""
        suffix = path.suffix.lower()
        if suffix not in ACCEPTED_SUFFIXES:
            return self._reject(
                path,
                moment,
                code=UNSUPPORTED_FORMAT_CODE,
                message=(
                    f"不认识的投递格式 {suffix or '（无后缀）'}，"
                    "请导出为 xlsx 或 csv 后重新投递"
                ),
            )

        stable, outcome = self._check_stable(path, moment)
        if not stable:
            return outcome
        return self._ingest(path, moment)

    # -- 半截文件判定 -----------------------------------------------------

    def _check_stable(
        self, path: Path, moment: datetime
    ) -> tuple[bool, DeliveryFileOutcome]:
        """文件是不是写完了。

        * 第一次见到 → 只记下大小与时间，**本轮不受理**（下一轮确认没再长）；
        * 大小变了 → 还在写，本轮跳过；
        * 大小两轮不变 → 写完了，可以受理；
        * 连续三轮仍未稳定 → 报错并挂起。
        """
        stat = path.stat()
        size = int(stat.st_size)
        mtime_ns = int(stat.st_mtime_ns)
        observation = self.ledger.get_observation(path.name)

        if observation is None:
            self.ledger.put_observation(
                file_name=path.name,
                size=size,
                mtime_ns=mtime_ns,
                unstable_rounds=1,
                seen_at=moment,
            )
            return False, DeliveryFileOutcome(
                file_name=path.name,
                status="deferred",
                message="刚看到这个文件，下一轮确认大小不再变化再受理",
                code=UNSTABLE_CODE,
                source_name=path.name,
            )

        if int(observation.size) != size:
            rounds = int(observation.unstable_rounds or 0) + 1
            self.ledger.put_observation(
                file_name=path.name,
                size=size,
                mtime_ns=mtime_ns,
                unstable_rounds=rounds,
                seen_at=moment,
            )
            if rounds >= UNSTABLE_ROUNDS:
                return False, self._hold(
                    path,
                    moment,
                    code=UNSTABLE_CODE,
                    message=(
                        f"连续 {rounds} 轮文件大小都在变，判定为还没写完"
                        "（多半是共享盘拷贝卡住了），已挂起等人工确认"
                    ),
                )
            return False, DeliveryFileOutcome(
                file_name=path.name,
                status="deferred",
                message=f"文件还在写入中（大小在变，第 {rounds} 轮），下一轮再看",
                code=UNSTABLE_CODE,
                source_name=path.name,
            )

        # 大小两轮没变：写完了
        self.ledger.clear_observation(path.name)
        return True, DeliveryFileOutcome(file_name=path.name, status="accepted")

    # -- 受理 -------------------------------------------------------------

    def _ingest(self, path: Path, moment: datetime) -> DeliveryFileOutcome:
        """读表 → 判批次 → 登记 / 拒收 / 挂起 → 归档 + 写回执。"""
        raw = path.read_bytes()
        content_sha = hashlib.sha256(raw).hexdigest()

        try:
            chains, table = build_chains(path)
        except IngestError as exc:
            return self._reject(
                path,
                moment,
                code=exc.code,
                message=exc.message,
                content_sha=content_sha,
                source=exc.source or path.name,
            )

        stated, is_unique = explicit_batch_no(table)
        batch_id = derive_batch_id(
            file_name=path.name,
            content_sha256=content_sha,
            stated_batch_no=stated,
            stated_is_unique=is_unique,
        )

        existing = self.ledger.get_batch(batch_id)
        if existing is not None and existing.status == "accepted":
            same_content = str(existing.content_sha256 or "") == content_sha
            if same_content:
                return self._duplicate(path, moment, batch_id, existing, content_sha)
            return self._hold(
                path,
                moment,
                code=BATCH_CONFLICT_CODE,
                message=(
                    f"批次 {batch_id} 之前已经收过，但这份表的内容和当时不一样；"
                    "两份都留着，请人工核对后再决定以哪一份为准"
                ),
                content_sha=content_sha,
                batch_id=batch_id,
            )

        failures = self._collect_failures(chains, table)
        bag_nos = tuple(chain.bag_no for chain in chains)
        row_count = len(table.rows)
        note = "" if is_unique else "这张表里混了多个批次号，按文件当作一批受理"

        # 接链**先于归档**：接不进去就表不落账、表还在投递目录里，下一轮重试。
        # 顺序反过来的话，表已经归档、批次已经登记，袋子却没进链——这一批就
        # 永远接不上了（重投会被当成「已接收过」）。
        if self._sink is not None:
            try:
                self._sink(chains, path.name, batch_id)
            except Exception as exc:  # noqa: BLE001 - 一张表接不进链不该让整轮扫描崩
                return self._hold(
                    path,
                    moment,
                    code=INGEST_FAILED_CODE,
                    message=(
                        f"这张表收到了，但袋子接不进主链：{exc}；"
                        "已挂起，处理完把文件放回投递目录即可重投"
                    ),
                    content_sha=content_sha,
                    batch_id=batch_id,
                )

        receipt_payload = {
            "批次号": stated or batch_id,
            "源文件": path.name,
            "接收时间": moment.isoformat(sep=" "),
            "状态": "已受理",
            "条数": row_count,
            "袋数": len(bag_nos),
            "袋号": list(bag_nos),
            "失败数": len(failures),
            "失败原因": failures,
            "批次键": batch_id,
            "说明": note,
        }
        archive_path = self._move_to(path, self.processed_dir)
        receipt_path = self._write_receipt(
            self.processed_dir, archive_path.name, receipt_payload
        )
        self.ledger.record_batch(
            batch_id=batch_id,
            source_name=path.name,
            content_sha256=content_sha,
            received_at=moment,
            row_count=row_count,
            bag_count=len(bag_nos),
            failure_count=len(failures),
            bag_nos=bag_nos,
            receipt_path=str(receipt_path),
            archive_path=str(archive_path),
            note=note,
        )
        # 一袋一行登记：**同一批里的同一袋只登记一次**。这条纪律落在主键上，
        # 不是靠上层记得别写重复——重复投递撞唯一键就写不进去。
        for chain in chains:
            self.ledger.register_bag(
                batch_id=batch_id,
                bag_no=chain.bag_no,
                source_row=chain.source_rows[0] if chain.source_rows else 0,
                registered_at=moment,
            )
        return DeliveryFileOutcome(
            file_name=path.name,
            status="accepted",
            message=f"已受理：{row_count} 条 / {len(bag_nos)} 袋",
            batch_id=batch_id,
            row_count=row_count,
            bag_nos=bag_nos,
            failure_count=len(failures),
            failures=tuple(failures),
            receipt_path=str(receipt_path),
            archive_path=str(archive_path),
            source_name=path.name,
            chains=tuple(chains),
        )

    def _duplicate(
        self,
        path: Path,
        moment: datetime,
        batch_id: str,
        existing: DeliveryBatchRow,
        content_sha: str,
    ) -> DeliveryFileOutcome:
        """同一批次又来一次：**已接收过**，不重复登记、不产生第二条链。"""
        self.ledger.note_redelivery(
            batch_id,
            moment,
            note=f"{RECEIVED_BEFORE_TEXT}（首次受理于 {existing.received_at}）",
        )
        payload = {
            "批次号": batch_id,
            "源文件": path.name,
            "接收时间": moment.isoformat(sep=" "),
            "状态": RECEIVED_BEFORE_TEXT,
            "条数": int(existing.row_count or 0),
            "袋数": int(existing.bag_count or 0),
            "袋号": json.loads(existing.bag_nos_json or "[]"),
            "失败数": int(existing.failure_count or 0),
            "失败原因": [],
            "批次键": batch_id,
            "说明": (
                f"{RECEIVED_BEFORE_TEXT}：这一批已于 {existing.received_at} 受理，"
                "本次不重复登记"
            ),
        }
        archive_path = self._move_to(path, self.processed_dir)
        receipt_path = self._write_receipt(
            self.processed_dir, archive_path.name, payload
        )
        return DeliveryFileOutcome(
            file_name=path.name,
            status="duplicate",
            message=f"{RECEIVED_BEFORE_TEXT}：这一批不重复登记",
            code="",
            batch_id=batch_id,
            row_count=int(existing.row_count or 0),
            bag_nos=tuple(json.loads(existing.bag_nos_json or "[]")),
            failure_count=int(existing.failure_count or 0),
            receipt_path=str(receipt_path),
            archive_path=str(archive_path),
            source_name=path.name,
        )

    def _collect_failures(
        self, chains: Sequence[BagChain], table: Any
    ) -> list[dict[str, Any]]:
        """这一批里**哪一袋、哪一环、哪一格**有问题（回执的「失败原因」）。

        口径与受理层的字段级必填校验一致：**error 级**缺口才算失败——某一栏
        这一来源本来就没有（warn）不算，那是「这一环不由本来源作证」。
        """
        layout = file_source_layout(table)
        failures: list[dict[str, Any]] = []
        for chain in chains:
            report = validate_chain(chain, layout=layout)
            for gap in report.gaps:
                if gap.severity != "error":
                    continue
                failures.append(
                    {
                        "袋号": chain.bag_no,
                        "环节": gap.stage,
                        "码": gap.code,
                        "字段": gap.label,
                        "说明": gap.message,
                        "来源": gap.source,
                    }
                )
        return failures

    # -- 拒收 / 挂起 ------------------------------------------------------

    def _reject(
        self,
        path: Path,
        moment: datetime,
        *,
        code: str,
        message: str,
        content_sha: str = "",
        source: str = "",
    ) -> DeliveryFileOutcome:
        """拒收：格式认不出、表头认不出。文件移进 ``rejected/`` 并附说明。"""
        if not content_sha:
            content_sha = _sha256_of(path)
        self.ledger.note_rejected(
            file_name=path.name,
            content_sha256=content_sha,
            seen_at=moment,
            status="rejected",
            note=message,
        )
        target = self._move_to(path, self.rejected_dir)
        error_path = self._write_error(
            self.rejected_dir,
            target.name,
            {
                "源文件": path.name,
                "时间": moment.isoformat(sep=" "),
                "状态": "拒收",
                "错误码": code,
                "说明": message,
                "来源": source or path.name,
            },
        )
        return DeliveryFileOutcome(
            file_name=path.name,
            status="rejected",
            message=message,
            code=code,
            archive_path=str(target),
            receipt_path=str(error_path),
            source_name=path.name,
        )

    def _hold(
        self,
        path: Path,
        moment: datetime,
        *,
        code: str,
        message: str,
        content_sha: str = "",
        batch_id: str = "",
    ) -> DeliveryFileOutcome:
        """挂起：等人处理（批次内容冲突 / 连续多轮未写完）。"""
        if not content_sha:
            content_sha = _sha256_of(path)
        self.ledger.note_rejected(
            file_name=path.name,
            content_sha256=content_sha,
            seen_at=moment,
            status="held",
            note=message,
        )
        self.ledger.clear_observation(path.name)
        target = self._move_to(path, self.held_dir)
        error_path = self._write_error(
            self.held_dir,
            target.name,
            {
                "源文件": path.name,
                "时间": moment.isoformat(sep=" "),
                "状态": "挂起",
                "错误码": code,
                "批次键": batch_id,
                "说明": message,
            },
        )
        return DeliveryFileOutcome(
            file_name=path.name,
            status="held",
            message=message,
            code=code,
            batch_id=batch_id,
            archive_path=str(target),
            receipt_path=str(error_path),
            source_name=path.name,
        )

    # -- 文件与回执 --------------------------------------------------------

    def _move_to(self, path: Path, directory: Path) -> Path:
        """把文件移进归档目录（同名不覆盖：加序号）。"""
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / path.name
        if target.exists():
            stem, suffix = path.stem, path.suffix
            index = 2
            while True:
                candidate = directory / f"{stem} ({index}){suffix}"
                if not candidate.exists():
                    target = candidate
                    break
                index += 1
        shutil.move(str(path), str(target))
        return target

    def _write_receipt(
        self, directory: Path, name: str, payload: Mapping[str, Any]
    ) -> Path:
        """写回执（值过脱敏器，患者标识不会因为写回执漏出去）。"""
        return self._write_sidecar(directory, name, payload, RECEIPT_SUFFIX)

    def _write_error(
        self, directory: Path, name: str, payload: Mapping[str, Any]
    ) -> Path:
        """写错误说明（同样是脱敏后的载荷）。"""
        return self._write_sidecar(directory, name, payload, ERROR_SUFFIX)

    def _write_sidecar(
        self,
        directory: Path,
        name: str,
        payload: Mapping[str, Any],
        suffix: str,
    ) -> Path:
        data = scrub_values(dict(payload))
        assert_redacted(data)
        target = directory / f"{name}{suffix}"
        target.write_text(
            json.dumps(data, ensure_ascii=False, indent=2, default=str) + "\n",
            encoding="utf-8",
        )
        return target


def _sha256_of(path: Path) -> str:
    """文件内容哈希（读不出就按空内容算，不抛——监听不能因一个坏文件崩掉）。"""
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return ""
