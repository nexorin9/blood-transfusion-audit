"""演练作用域：分清「演练记录」与「真实审核记录」的唯一口径。

迎检与评审前要能演练全链——但演练和真实跑的是**同一套代码**：同一张责任
通道注册表、同一条环节状态机、同一个落库路径。所以「演练不碰生产」不能只
靠「大家记得别把演练数据当真」，必须有一条**机器可判**的口径：

    每条记录都带演练标记 → 导出与统计默认按标记把演练挡在外面
    → 需要时由参数显式纳入

三条判定依据（任一命中即算演练记录）：

1. **袋号带 ``DRILL-`` 前缀** —— 演练袋次一律用这个前缀，与真实袋号不会撞；
2. **记录上的 ``drill`` 标记为真** —— 演练自己落下的记录都带这个标记；
3. **``source_kind`` 是 ``drill``** —— 链状态表里那一列，来源一眼可辨。

本模块**不依赖包内任何其它模块**——它要被落库层、导出层、统计层同时引用，
放在包根（而不是 ``drill/`` 子包里）才不会绕成环。

**为什么默认排除而不是默认纳入**：审核记录是要交出去的凭据（医务科拿去当
月度审核底稿）。演练记录混进去，底稿就废了；而把演练显式纳入只需要一个
参数，评审现场想演示「这袋也是演练的」随时能放进来。默认排除是把风险挡在
默认路径上，显式纳入是把选择权留给现场。
"""

from __future__ import annotations

from typing import Any, Iterable, Mapping, Sequence

__all__ = [
    "DRILL_BAG_PREFIX",
    "DRILL_SOURCE_KIND",
    "filter_real_records",
    "is_drill_bag",
    "is_drill_record",
    "partition_records",
    "scope_summary",
]

#: 演练袋号前缀。带这个前缀的袋次**永远不是**真实袋次。
DRILL_BAG_PREFIX = "DRILL-"

#: 演练链在 ``chain_state.source_kind`` 里的取值。
DRILL_SOURCE_KIND = "drill"


def is_drill_bag(bag_no: Any) -> bool:
    """袋号是不是演练袋号（前缀判定，大小写不敏感）。"""
    if not bag_no:
        return False
    return str(bag_no).strip().upper().startswith(DRILL_BAG_PREFIX)


def _get(record: Any, key: str) -> Any:
    """从字典或对象上取一个字段，两种都支持。"""
    if isinstance(record, Mapping):
        return record.get(key)
    return getattr(record, key, None)


def is_drill_record(record: Any) -> bool:
    """这条记录是不是演练记录。

    依据三条：袋号前缀、``drill`` 标记、``source_kind``。任一命中即为演练。
    """
    if record is None:
        return False
    if is_drill_bag(_get(record, "bag_no")):
        return True
    if bool(_get(record, "drill")):
        return True
    source_kind = _get(record, "source_kind")
    if source_kind and str(source_kind) == DRILL_SOURCE_KIND:
        return True
    detail = _get(record, "detail")
    if isinstance(detail, Mapping) and bool(detail.get("drill")):
        return True
    return False


def filter_real_records(
    records: Iterable[Any], *, include_drill: bool = False
) -> list[Any]:
    """取「真实审核记录」。

    默认把演练记录挡在外面；``include_drill=True`` 时一并纳入（用于评审现场
    把演练记录也摆出来看）。
    """
    items = list(records)
    if include_drill:
        return items
    return [item for item in items if not is_drill_record(item)]


def partition_records(records: Iterable[Any]) -> tuple[list[Any], list[Any]]:
    """分成两堆：``(真实记录, 演练记录)``。"""
    real: list[Any] = []
    drill: list[Any] = []
    for item in records:
        (drill if is_drill_record(item) else real).append(item)
    return real, drill


def scope_summary(records: Sequence[Any]) -> dict[str, Any]:
    """作用域小结：导出与统计都靠它把「排除了多少演练记录」讲清楚。

    排除时**要留痕**——导出底稿上写着「本次另有 3 条演练记录未纳入」，事后
    复核的人才知道演练确实发生过、也确实被挡住了。
    """
    real, drill = partition_records(records)
    return {
        "total": len(real) + len(drill),
        "real": len(real),
        "drill": len(drill),
        "excluded_drill_bags": sorted(
            {
                str(_get(item, "bag_no"))
                for item in drill
                if _get(item, "bag_no")
            }
        ),
    }
