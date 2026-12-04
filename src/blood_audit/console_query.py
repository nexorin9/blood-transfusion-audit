"""受理台总览表的查询口径：状态归类 · 筛选 · 排序 · 分页。

这一层是**总览表口径的唯一真源**，服务端接口与浏览器界面共用同一套定义：

- 「状态」列写什么，由 :func:`classify_status` 说了算；
- 筛选、排序、分页在服务端做，界面只负责把参数透传过去。

**为什么不让界面自己筛**：筛查条件（已超时 / 已挂起 / 兜底中）是**后端算出来
的**，界面再算一遍就会出现两套口径——屏上写着「已超时」，导出的审核记录里
却找不到这一条，审核岗对不上账。口径只有一份，两边都用它。

状态取值（与 ``web/app.js`` 的 ``statusOf`` 一一对应）：

======== ==========================================================
取值     含义
======== ==========================================================
待认领   链停在第一环等人领棒（责任通道不可达时也归这一档）
在途     链在走，没有卡点
待确认   停在两处院内确认点（知情同意签署 / 适应证判断签字）
已挂起   血库与床旁两套记录跨在发血时间两侧，等人裁定
已超时   剩余时限已过（已超时时长另有列）
不良反应 不良反应处置中（旁路分支）
已闭环   输后管理已回写 EMR，闭环
已作废   申请撤销或误发袋次作废，链不再推进
======== ==========================================================
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Sequence

#: 总览表「状态」列的取值集合（筛选下拉的选项与后端筛选共用这一份）。
CONSOLE_STATUSES: tuple[str, ...] = (
    "待认领",
    "在途",
    "待确认",
    "已挂起",
    "已超时",
    "不良反应",
    "已闭环",
    "已作废",
)

#: 终态：已闭环 / 已作废。这两档默认不在「在途袋次」里，筛它们时才带上。
TERMINAL_STATUSES: tuple[str, ...] = ("已闭环", "已作废")

#: 可用排序方式：
#:
#: - ``remaining``：按剩余时限升序（最紧急的排最上面），默认；
#: - ``requested_at``：按申请时间升序（先申请先处理，床旁排班按这个顺序）。
SORT_ORDERS: tuple[str, ...] = ("remaining", "requested_at")

#: 每页条数默认值与上限。前端默认 100 条一页，总数超过一页就走分页。
DEFAULT_PAGE_SIZE = 100
MAX_PAGE_SIZE = 500


class QueryError(ValueError):
    """查询参数不合法。

    带字段路径与值回显——和受理层的错误对象同一套规矩：**码固定、路径固定、
    值原样回显**，现场照着就能改。
    """

    def __init__(self, message: str, *, field_path: str, value: Any = None) -> None:
        super().__init__(message)
        self.message = message
        self.field_path = field_path
        self.value = value


def _parse_dt(value: Any) -> datetime | None:
    """把落库的时间串还原成 datetime（认得两种写法）。"""
    if isinstance(value, datetime):
        return value
    text = str(value or "").strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(text[: len(fmt) + 2].strip(), fmt)
        except ValueError:
            continue
    return None


def classify_status(item: dict[str, Any]) -> str:
    """总览表「状态」列的取值（后端筛选与界面徽标共用）。

    判定顺序有讲究：

    1. 先看终态（已闭环 / 已作废）——终态不该被超时盖掉；
    2. 不良反应处置中单列——它在走旁路，不是常规在途；
    3. 已挂起排在已超时**之前**：这一环卡在「两套记录对不上」，要做的事是
       **去裁**，不是去催；剩下的时限在「剩余时限」列里照样标红；
    4. 最后才看超时与待确认。
    """
    state = str(item.get("state") or "")
    if state == "已闭环":
        return "已闭环"
    if state == "已作废":
        return "已作废"
    if state == "不良反应处置中":
        return "不良反应"
    arbitration = item.get("arbitration")
    if isinstance(arbitration, dict) and arbitration.get("pending"):
        return "已挂起"
    remaining = item.get("remaining_seconds")
    if isinstance(remaining, (int, float)) and remaining < 0:
        return "已超时"
    if state == "待确认":
        return "待确认"
    if state == "申请":
        return "待认领"
    return "在途"


def _remaining_seconds(item: dict[str, Any]) -> float:
    remaining = item.get("remaining_seconds")
    if isinstance(remaining, (int, float)):
        return float(remaining)
    return float("inf")


def sentinel_state(item: dict[str, Any]) -> dict[str, Any] | None:
    """这条链是不是正被一条不可达的通道卡着。

    **哨兵不是链的状态，是通道的状态**——链可能停在任何一环，而「这条链被
    通道卡住」是另一维度。所以「状态」列的取值集合不变，哨兵单独一栏：总览
    上标红 + 「通道不可达」提示，详情抽屉给出最后成功时间与失败次数。

    只有 ``status == "触发"`` 的哨兵算数——恢复过的（``已恢复``）不再标红，
    但记录还留在链上，事后能查「这段时间红过多久」。
    """
    state = item.get("sentinel")
    if not isinstance(state, dict):
        return None
    if str(state.get("status") or "") != "触发":
        return None
    return state


def matches_status(item: dict[str, Any], status: str) -> bool:
    """状态筛选：命中该状态，或属于该状态的族。

    「已挂起」是一族（跨段口径挂起），其余按单值命中。
    """
    if not status:
        return True
    return classify_status(item) == status


def filter_items(
    items: Sequence[dict[str, Any]],
    *,
    status: str = "",
    dept: str = "",
    q: str = "",
    remaining_min: int | None = None,
    remaining_max: int | None = None,
    sentinel_only: bool = False,
) -> list[dict[str, Any]]:
    """按状态 / 科室 / 关键字 / 剩余时限区间 / 哨兵筛。

    多个条件**可叠加**（AND）：先按科室挑，再按状态挑，最后按剩余时限挑——
    审核岗常问「普外科里快超时的那几条」，一个条件不够用。

    ``remaining_min`` / ``remaining_max`` 的单位是**分钟**：下限是「还剩至少
    这么多分钟」，上限是「还剩至多这么多分钟」。上限 ≤ 0 时把已超时的也带上
    （剩余是负数，自然落在上限里）。

    ``sentinel_only`` 只留**正被不可达通道卡住**的袋次——审核岗早交班第一眼
    要看的就是这一批。
    """
    if status and status not in CONSOLE_STATUSES:
        raise QueryError(
            "状态筛选值不在取值表内",
            field_path="status",
            value=status,
        )
    needle = str(q or "").strip().lower()
    dept_name = str(dept or "").strip()
    low = None if remaining_min is None else float(remaining_min) * 60
    high = None if remaining_max is None else float(remaining_max) * 60

    result: list[dict[str, Any]] = []
    for item in items:
        if not matches_status(item, status):
            continue
        if sentinel_only and sentinel_state(item) is None:
            continue
        if dept_name and str(item.get("requesting_dept") or "") != dept_name:
            continue
        if needle:
            haystack = " ".join(
                (
                    str(item.get("bag_no") or ""),
                    str(item.get("request_no") or ""),
                )
            ).lower()
            if needle not in haystack:
                continue
        if low is not None or high is not None:
            # 没有时限的袋次**不落在任何时限区间里**：它不是「还剩 0 分钟」，
            # 是这一环根本没定下时限（床旁表可能没带这一栏）。
            if not item.get("due_at"):
                continue
            remaining = _remaining_seconds(item)
            if low is not None and remaining < low:
                continue
            if high is not None and remaining > high:
                continue
        result.append(item)
    return result


def sort_items(items: Sequence[dict[str, Any]], sort: str = "remaining") -> list[dict[str, Any]]:
    """排序：默认按剩余时限升序（最紧急在上），可切按申请时间。

    两种排序都用**稳定的二级键**兜底：同一时刻进来的袋次不至于在每次刷新
    里换来换去（审核岗正盯着某一行看时，行不能自己跳走）。
    """
    order = str(sort or "remaining")
    if order not in SORT_ORDERS:
        raise QueryError("排序方式不在取值表内", field_path="sort", value=sort)
    ordered = list(items)
    if order == "requested_at":
        ordered.sort(
            key=lambda item: (
                _parse_dt(item.get("requested_at")) or datetime.max,
                str(item.get("bag_no") or ""),
            )
        )
        return ordered
    ordered.sort(
        key=lambda item: (
            _remaining_seconds(item),
            _parse_dt(item.get("updated_at")) or datetime.max,
            str(item.get("bag_no") or ""),
        )
    )
    return ordered


def paginate(
    items: Sequence[dict[str, Any]],
    *,
    page: int = 1,
    page_size: int = DEFAULT_PAGE_SIZE,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """分页：返回 ``(这一页的条目, 分页元信息)``。

    页码从 1 起。页码越界不报错，**夹回最后一页**——审核岗点着「下一页」
    翻到最后一页再点一次，不该看到一个报错页。
    """
    try:
        size = int(page_size)
    except (TypeError, ValueError):
        raise QueryError("每页条数必须是整数", field_path="page_size", value=page_size)
    if size <= 0:
        raise QueryError("每页条数必须大于 0", field_path="page_size", value=page_size)
    size = min(size, MAX_PAGE_SIZE)
    try:
        current = int(page)
    except (TypeError, ValueError):
        raise QueryError("页码必须是整数", field_path="page", value=page)
    if current <= 0:
        raise QueryError("页码从 1 起", field_path="page", value=page)

    total = len(items)
    pages = max(1, (total + size - 1) // size)
    current = min(current, pages)
    start = (current - 1) * size
    return list(items[start : start + size]), {
        "total": total,
        "page": current,
        "pages": pages,
        "page_size": size,
    }
