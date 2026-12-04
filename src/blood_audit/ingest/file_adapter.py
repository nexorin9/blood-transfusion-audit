"""③ 床旁输血记录投递表适配器（取数形态 ③）。

现场真相：床旁回传既有做法就是一张一张表格丢进目录。表长什么样没人管，于是
同一张表里会同时出现：**GB18030 生僻字**（Excel 在中文 Windows 上另存就是
GB18030）、**合并表头**（合并单元格里只有第一个有值，其余为空）、**多表头**
（标题行 + 分组行 + 字段行）、**缺列**（床旁表本就不带适应证签字栏）、**空值与
脏行**（空行、多余字段、缺必填值）、**袋号格式不统一**（`BT-2026-0001` /
`bt20260002` / ` BT 2026 0003 ` / `0004`）。

**两种文件格式同一条路**：``xlsx``（床旁多半是 Excel）与 ``csv``（Excel 另存）
读进来之后走**同一套**表头识别与归并逻辑——现场换格式不换口径。

本适配器把这些"脏"分成两类处理，边界清楚：

* **硬失败**（抛 :class:`~blood_audit.errors.DecodeError`）：字节流解不出来、
  表结构认不出来、必需列缺了、多行都像表头。带着**字段路径 + 实际值回显**
  抛出，绝不静默跳过——继续读只会把后面的行读歪。
* **行级脏**（收进 :class:`~blood_audit.models.ChainIssue`）：某一行某个字段脏。
  值原样留在 ``fields_raw`` 里，解析值置空，问题进清单，产物与界面都能看见。

**字段解析与另外两种形态共用一份**（:func:`blood_audit.ingest.normalize.
normalize_fields`）：所以三种形态落下来的袋链能逐字段相等（conformance 测试在
``tests/test_adapters.py``）。
"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

from ..errors import DecodeError
from ..models import BagChain, ChainIssue, Observation
from .fieldcheck import FIELD_SPECS, SourceLayout
from .fieldmap import active_alias_map, record_alias_fold
from .normalize import canonical_name, decode_text, normalize_fields
from .normalize import parse_timestamp as _parse_timestamp

__all__ = [
    "CANONICAL_COLUMNS",
    "EXPECTED_MISSING_COLUMNS",
    "REQUIRED_COLUMNS",
    "DeliveryTable",
    "build_chains",
    "decode_bytes",
    "normalize_bag_no",
    "parse_timestamp",
    "read_delivery_table",
    "source_layout",
]

#: 床旁投递表的列名 → 统一袋链字段名（院内叫法 → 统一字段名）。
#: 别名登记的**总表**在 :data:`blood_audit.ingest.normalize.CANONICAL_ALIASES`，
#: 这里列的是床旁表实际会出现的那些中文列名（界面提示与错误文案按中文说）。
CANONICAL_COLUMNS: dict[str, str] = {
    "袋号": "bag_no",
    "血型ABO": "abo",
    "血型RhD": "rhd",
    "容量(ml)": "volume_ml",
    "配血结果": "crossmatch_result",
    "发血时间": "issued_at",
    "发血人": "issued_by",
    "输血开始时间": "procedure_started_at",
    "输血结束时间": "procedure_ended_at",
    "输血执行人": "procedure_performed_by",
    "知情同意签署时间": "consent_signed_at",
    "知情同意签署人": "consent_signed_by",
    "适应证判断签字": "indication_approved_by",
    "适应证判断时间": "indication_approved_at",
    "申请单号": "request_no",
    "申请科室": "requesting_dept",
    "申请时间": "request_at",
    "优先级": "priority",
    "适应证码": "reason_code",
    "急救标志": "emergency",
    "产品编码": "product_code",
    "输后管理时间": "post_management_at",
    "输后管理人": "post_management_by",
    "记录科室": "dept",
    "作废时间": "voided_at",
    "作废人": "voided_by",
    "作废理由": "void_reason",
    "重复申请单号": "duplicate_request_no",
    "同申请另一袋号": "sibling_bag_no",
    "观察项": "observation_item",
    "观察值": "observation_value",
    "观察时间": "observation_at",
    "记录人": "recorder",
}

#: 床旁表**合理地**不带的列（该环节由临床侧系统补，不在床旁回传范围）。
#: 缺列要报出来，但不能当成导入失败——现场会因此以为表填错了。
EXPECTED_MISSING_COLUMNS: tuple[str, ...] = ("适应证判断签字", "适应证判断时间")

#: 没有这一列就没法归并成袋链——缺了直接硬失败，并点名缺哪一列。
REQUIRED_COLUMNS: tuple[str, ...] = ("袋号",)

#: 只落在观察条目里、**不进袋链字段**的列（三种形态必须逐字段相等）
_OBSERVATION_COLUMNS: frozenset[str] = frozenset(
    {"observation_item", "observation_value", "observation_at", "recorder"}
)

#: 试解码顺序：Excel 另存的中文 CSV 绝大多数是 GB18030（GBK 超集）
DECODE_ENCODINGS: tuple[str, ...] = ("utf-8-sig", "gb18030")

#: 行级取数的固定错误码（码 → 含义 + 处置建议）。全系统总表
#: （:mod:`blood_audit.audit.error_registry`）把各表汇总成一张。
FILE_ROW_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_ROW_NO_BAG_NO": {
        "含义": "这一行没有袋号，归不到具体袋次",
        "处置": "补上袋号后重新投递；袋号是全链主键，没袋号的行不受理",
    },
    "E_COLUMN_ABSENT": {
        "含义": "这一行缺了表头里声明的列",
        "处置": "按表头补齐这一格；床旁表本就不带的栏不算填错（该来源不作证）",
    },
    "E_VALUE_FORMAT": {
        "含义": "这一格的值不是该有的形态（时间写法 / 数值 / 布尔）",
        "处置": "按提示的期望形态改这一格；受理层不静默纠正",
    },
    "E_ROW_EXTRA_FIELDS": {
        "含义": "这一行比表头多出几列",
        "处置": "核对表头与数据行是否对齐（多半是表头行数判断错了）；对齐后重新投递",
    },
    "E_VALUE_EMPTY": {
        "含义": "这一格是空的",
        "处置": "补填这一格；补不了就走跳环留痕（理由 + 审批人）",
    },
}

_BAG_NO_RE = re.compile(r"^BT(\d{4})(\d{4})$")

#: 认识的表头列名（含别名总表里的中文叫法）→ 用于认出「哪一行是字段行」
_KNOWN_HEADERS: frozenset[str] = frozenset(CANONICAL_COLUMNS.keys())


def decode_bytes(path: Path | str) -> tuple[str, str]:
    """把投递表读成文本。

    统一走受理层的字节流解码器（:func:`blood_audit.ingest.normalize.decode_text`）：
    先按 UTF-8 试，再退回 GB18030；两者都失败时抛 :class:`DecodeError`，错误里
    带**字节位置 + 原始字节回显**（对齐源产品解码错误的"值回显"口径）。
    """
    path = Path(path)
    return decode_text(
        path.read_bytes(),
        source=path.name,
        target_type="bedside_delivery_table",
        label="投递表",
    )


def normalize_bag_no(raw: str) -> str:
    """袋号归一：去掉空格 / 短横 / 下划线并大写，再补回标准分段。

    ``BT-2026-0001`` / ``bt20260002`` / `` BT 2026 0003 `` 归一成同一个键；
    ``0004`` 这种缺年份的短号**不猜**年份，原样保留（短号不与长号合并）。
    """
    compact = re.sub(r"[\s_\-]", "", (raw or "")).upper()
    matched = _BAG_NO_RE.match(compact)
    if matched:
        return f"BT-{matched.group(1)}-{matched.group(2)}"
    return compact


def parse_timestamp(raw: str) -> datetime:
    """严格解析 ISO 时间（统一走受理层编解码器的唯一实现）。

    不合形态直接报错，不做静默纠正——悄悄把 ``2026/1/3`` 当成 ``2026-01-03``
    会把错误的时间带进审核底稿。
    """
    return _parse_timestamp(raw)


@dataclass
class DeliveryTable:
    """一张床旁投递表的读法结果。"""

    path: Path
    encoding: str
    title: str
    groups: list[str]
    fields: list[str]
    header_lines: int
    rows: list[list[str]] = field(default_factory=list)
    row_numbers: list[int] = field(default_factory=list)
    missing_columns: list[str] = field(default_factory=list)

    @property
    def column_index(self) -> dict[str, int]:
        """统一字段名 → 列序号（同名列取**最左边**那一列）。"""
        index: dict[str, int] = {}
        for column, name in enumerate(self.fields):
            canonical = canonical_name(name)
            if canonical and canonical not in index:
                index[canonical] = column
        return index


def _fill_forward(values: list[str]) -> list[str]:
    """合并单元格填充：空格子沿用左侧最近的一个非空值。"""
    filled: list[str] = []
    last = ""
    for value in values:
        text = (value or "").strip()
        if text:
            last = text
        filled.append(last)
    return filled


def _cell_text(value: object) -> str:
    """把工作簿里的一个单元格转成文本（日期按 ISO，布尔转「是 / 否」，空值留空）。"""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "是" if value else "否"
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def _read_xlsx_rows(path: Path) -> tuple[list[list[str]], list[int]]:
    """读 xlsx 的第一张工作表，返回（每行单元格文本，物理行号）。"""
    try:
        from openpyxl import load_workbook
    except ImportError as exc:  # pragma: no cover - 依赖缺失时的提示
        raise DecodeError(
            "读 xlsx 投递表需要 openpyxl",
            field_path="file",
            value="openpyxl 未安装",
            expected="pip install openpyxl",
            target_type="bedside_delivery_table",
            source=path.name,
        ) from exc

    try:
        workbook = load_workbook(path, read_only=True, data_only=True)
    except Exception as exc:
        raise DecodeError(
            f"xlsx 工作簿打不开：{exc}",
            field_path="file",
            value=str(exc)[:160],
            expected="可打开的 .xlsx 文件",
            target_type="bedside_delivery_table",
            source=path.name,
        ) from exc

    try:
        sheet = workbook[workbook.sheetnames[0]]
        rows: list[list[str]] = []
        numbers: list[int] = []
        for number, row in enumerate(sheet.iter_rows(values_only=True), start=1):
            rows.append([_cell_text(cell) for cell in row])
            numbers.append(number)
        return rows, numbers
    finally:
        workbook.close()


def _read_csv_rows(text: str) -> tuple[list[list[str]], list[int]]:
    """读 CSV 文本，返回（每行单元格，物理行号）。"""
    rows: list[list[str]] = []
    numbers: list[int] = []
    reader = csv.reader(text.splitlines())
    for cells in reader:
        physical = reader.line_num
        rows.append(list(cells))
        numbers.append(physical)
    return rows, numbers


def read_delivery_table(path: Path | str) -> DeliveryTable:
    """读一张床旁投递表：认表头、认字段、收数据行。

    表头结构按现场常见形态处理：**标题行**（整行合并，值只在第一格）+
    **分组行**（分组名合并，值只在每组首格）+ **字段行**（真正的列名）。

    xlsx 与 csv 走**同一条**识别逻辑：现场换文件格式不换口径。
    """
    path = Path(path)
    suffix = path.suffix.lower()

    if suffix in {".xlsx", ".xlsm"}:
        rows, row_numbers = _read_xlsx_rows(path)
        encoding = "xlsx"
    elif suffix in {".csv", ".txt", ""}:
        text, encoding = decode_bytes(path)
        rows, row_numbers = _read_csv_rows(text)
    else:
        raise DecodeError(
            f"不支持的投递表格式：{suffix or '（无后缀）'}",
            code="E_FILE_UNSUPPORTED_FORMAT",
            field_path="file",
            value=suffix,
            expected=".xlsx 或 .csv",
            target_type="bedside_delivery_table",
            source=path.name,
        )

    if not rows:
        raise DecodeError(
            "投递表没有内容行",
            field_path="file",
            value="",
            expected="至少一行表头",
            target_type="bedside_delivery_table",
            source=path.name,
        )

    field_row_index = _find_field_row(rows)
    if field_row_index is None:
        raise DecodeError(
            "认不出表头：没有一行能对上已知的床旁字段名",
            field_path=f"file.rows[1:{min(len(rows), 10)}]",
            value=" | ".join((row[0] if row else "") for row in rows[:3]),
            expected="含「袋号 / 输血开始时间 / 知情同意签署时间」等已知列名的表头行",
            target_type="bedside_delivery_table",
            source=path.name,
        )

    fields = _fill_forward(rows[field_row_index])
    fields = [(f or "").strip() for f in fields]

    title = ""
    groups: list[str] = []
    header_lines = row_numbers[field_row_index]
    if field_row_index >= 2:
        title_cells = rows[field_row_index - 2]
        non_empty = [c for c in title_cells if c.strip()]
        if len(non_empty) == 1:
            title = non_empty[0].strip()
    if field_row_index >= 1:
        groups = _fill_forward(rows[field_row_index - 1])

    known = {f for f in fields if f}
    # 列名对得上，靠的是**规范字段名**：院内配了别名表（「血袋编号」也算袋号）
    # 时，床旁表换了叫法照样收得进来。
    known_canonical = {canonical_name(name) for name in known if name}
    missing = [
        c for c in EXPECTED_MISSING_COLUMNS if canonical_name(c) not in known_canonical
    ]
    absent_required = [
        c for c in REQUIRED_COLUMNS if canonical_name(c) not in known_canonical
    ]
    if absent_required:
        raise DecodeError(
            f"投递表缺必需列：{'、'.join(absent_required)}",
            code="E_FILE_COLUMN_MISSING",
            field_path=f"file.header[{header_lines}]",
            value="、".join(absent_required),
            expected="、".join(REQUIRED_COLUMNS),
            target_type="bedside_delivery_table",
            source=path.name,
        )

    data_rows: list[list[str]] = []
    data_numbers: list[int] = []
    for offset in range(field_row_index + 1, len(rows)):
        cells = rows[offset]
        if not cells or all(not (c or "").strip() for c in cells):
            continue  # 空行：跳过（现场打印常带空行）
        data_rows.append(cells)
        data_numbers.append(row_numbers[offset])

    return DeliveryTable(
        path=path,
        encoding=encoding,
        title=title,
        groups=groups,
        fields=fields,
        header_lines=header_lines,
        rows=data_rows,
        row_numbers=data_numbers,
        missing_columns=missing,
    )


def _find_field_row(rows: list[list[str]]) -> int | None:
    """找出字段名那一行：至少对上 3 个已知列名。

    **多行都像字段行 → 硬失败**（``E_FILE_HEADER_AMBIGUOUS``）：认错一行，
    后面每一条判定都会挂在错的栏上，比导不进来更糟。
    """
    hits: list[int] = []
    for index, cells in enumerate(rows[:12]):
        matched = sum(1 for cell in cells if cell.strip() in _KNOWN_HEADERS)
        if matched >= 3:
            hits.append(index)
    if len(hits) > 1:
        raise DecodeError(
            f"表里有 {len(hits)} 行都像字段行（第 {hits[0] + 1} 行与第 {hits[1] + 1} 行），"
            "认不准该取哪一行",
            code="E_FILE_HEADER_AMBIGUOUS",
            field_path=f"file.rows[{hits[0] + 1}:{hits[-1] + 1}]",
            value=" | ".join((row[0] if row else "") for row in (rows[hits[0]], rows[hits[1]])),
            expected="只有一行是字段行",
            target_type="bedside_delivery_table",
            source="表头识别",
        )
    return hits[0] if hits else None


def source_layout(table: DeliveryTable) -> SourceLayout:
    """这张投递表的**来源版图**：带了哪些栏、每栏的坐标、单位写没写清。

    单位这一项从**栏名**里认：「容量(ml)」写明了单位，「容量」没写——后者
    在现场就是 ml 与 L 混着填的来源，字段级校验会把它报出来。
    """
    present: set[str] = set()
    coordinates: dict[str, str] = {}
    units: dict[str, str] = {}
    for column in table.fields:
        name = (column or "").strip()
        if not name:
            continue
        canonical = canonical_name(name)
        if not canonical:
            continue
        present.add(canonical)
        coordinates.setdefault(canonical, f"投递表「{name}」栏")
        spec = FIELD_SPECS.get(canonical)
        if spec and spec.unit and spec.unit.lower() in name.lower():
            units.setdefault(canonical, spec.unit)
    return SourceLayout(
        kind="file",
        label=f"投递表 {table.path.name}",
        present=frozenset(present),
        coordinates=coordinates,
        units=units,
    )


def build_chains(path: Path | str) -> tuple[list[BagChain], DeliveryTable]:
    """把一张投递表归并成统一袋链。

    归并规则：同一个**归一袋号**的行合并成一条链；袋号为空但填了观察项的行，
    按**上一条袋次**的续行处理（现场手工表就是一笔袋号下面挂几行观察）。
    """
    table = read_delivery_table(path)
    index = table.column_index
    alias_map = active_alias_map()
    # 只留**院内自己加的**那几条折列（内置表的折列随包分发，不进事件链）
    folds = {
        alias: canonical
        for alias, canonical in alias_map.folds(table.fields).items()
        if alias in alias_map.site_overrides
    }

    #: 本表**带了哪些栏**（规范字段名）。判定内核只对登记在册的字段下
    #: 「缺项」结论——床旁表本就不带「适应证判断签字」「申请单号」，
    #: 那一栏不存在 ≠ 那一栏没填，混为一谈会变成现场天天响的假警报。
    covered_fields = frozenset(
        canonical_name(name) for name in table.fields if name
    )

    chains: dict[str, BagChain] = {}
    order: list[str] = []
    last_bag_no: str | None = None

    def chain_for(bag_no: str) -> BagChain:
        if bag_no not in chains:
            # source_kind 标出「这条链是从哪种形态来的」——导出物上的来源
            # 坐标（投递表第 N 行）靠它落。
            chains[bag_no] = BagChain(
                bag_no=bag_no,
                covered_fields=covered_fields,
                source_kind="file",
            )
            order.append(bag_no)
        return chains[bag_no]

    for cells, physical in zip(table.rows, table.row_numbers):
        raw_bag_no = _cell(cells, index.get("bag_no"))
        observation_item = _cell(cells, index.get("observation_item"))
        observation_value = _cell(cells, index.get("observation_value"))

        if not raw_bag_no:
            if observation_item or observation_value:
                if last_bag_no is None:
                    raise DecodeError(
                        "续行没有可归属的袋次：首行就缺袋号",
                        field_path=f"rows[{physical}].bag_no",
                        value="",
                        expected="非空袋号",
                        target_type="bedside_delivery_table",
                        source=f"{table.path.name}:{physical}",
                    )
                chain = chain_for(last_bag_no)
                chain.source_rows.append(physical)
                chain.observations.append(
                    _build_observation(cells, index, physical, chain)
                )
                continue
            # 完全空行 / 只有格式残渣的行：记一条问题，不静默丢
            if any((c or "").strip() for c in cells):
                chain = chain_for(last_bag_no) if last_bag_no else None
                issue = ChainIssue(
                    code="E_ROW_NO_BAG_NO",
                    field_path=f"rows[{physical}].bag_no",
                    message="这一行没有袋号，也没有可归属的续行内容",
                    value="",
                    expected="非空袋号",
                    source_row=physical,
                )
                if chain is not None:
                    chain.add_issue(issue)
            continue

        bag_no = normalize_bag_no(raw_bag_no)
        chain = chain_for(bag_no)
        chain.bag_no_raw.append(raw_bag_no)
        chain.source_rows.append(physical)
        last_bag_no = bag_no

        _merge_unit_fields(chain, cells, index, physical)

        if observation_item or observation_value:
            chain.observations.append(
                _build_observation(cells, index, physical, chain)
            )

    for chain in chains.values():
        _finalize(chain, index)
        # 院内配了别名覆盖表时，折列结果进事件链（事后能说清这袋从哪列来）
        record_alias_fold(
            chain,
            folds,
            alias_map=alias_map,
            source_label=f"投递表 {table.path.name}",
        )

    if table.missing_columns:
        # 缺列挂在每条链上：床旁表本就不带这几栏，但受理层必须报出来。
        for chain in chains.values():
            for column in table.missing_columns:
                chain.add_issue(
                    ChainIssue(
                        code="E_COLUMN_ABSENT",
                        field_path=f"header.{column}",
                        message=f"这张投递表没有「{column}」栏，该环节需由临床侧系统补",
                        value="",
                        expected=column,
                        source_row=table.header_lines,
                    )
                )

    return [chains[key] for key in order], table


def _cell(cells: list[str], column: int | None) -> str:
    if column is None or column >= len(cells):
        return ""
    return (cells[column] or "").strip()


def _build_observation(
    cells: list[str], index: dict[str, int], physical: int, chain: BagChain
) -> Observation:
    raw_at = _cell(cells, index.get("observation_at"))
    observed_at: datetime | None = None
    if raw_at:
        try:
            observed_at = parse_timestamp(raw_at)
        except ValueError as exc:
            chain.add_issue(
                ChainIssue(
                    code="E_VALUE_FORMAT",
                    field_path=f"rows[{physical}].observation_at",
                    message=str(exc),
                    value=raw_at,
                    expected="ISO8601 时间 YYYY-MM-DD HH:MM",
                    source_row=physical,
                )
            )
    return Observation(
        item=_cell(cells, index.get("observation_item")),
        value=_cell(cells, index.get("observation_value")),
        observed_at=observed_at,
        recorder=_cell(cells, index.get("recorder")),
        source_row=physical,
    )


def _merge_unit_fields(
    chain: BagChain, cells: list[str], index: dict[str, int], physical: int
) -> None:
    """把一条"血袋级"字段并进袋链（同字段多行时以先出现的为准，不覆盖）。

    解析走受理层共用的一份 :func:`normalize_fields`：所以床旁表、只读视图、
    正式接口落下来的字段**解析口径完全一致**——这是三形态逐字段相等的前提。
    """
    if len(cells) > len(index) and len(cells) > 14:
        chain.add_issue(
            ChainIssue(
                code="E_ROW_EXTRA_FIELDS",
                field_path=f"rows[{physical}]",
                message=f"这一行有 {len(cells)} 个值，表头只有 14 列，多出来的字段按原样丢弃但已记录",
                value="|".join(cells[14:]),
                expected="与表头列数一致",
                source_row=physical,
            )
        )

    raw_row: dict[str, str] = {}
    for canonical, column in index.items():
        if canonical in _OBSERVATION_COLUMNS:
            continue
        raw = _cell(cells, column)
        if not raw:
            # 空格子也记下**行号**：字段级诊断要能指回「这一袋的第几行这一格
            # 没填」，不能只说「这一栏空着」。
            chain.field_rows.setdefault(canonical, physical)
            continue
        raw_row[canonical] = raw
    fields, fields_raw, field_rows, issues = normalize_fields(
        raw_row, source_row=physical
    )
    chain.issues.extend(issues)

    for canonical, value in fields.items():
        if canonical in chain.fields:
            continue  # 同字段多行：保留先出现的值
        chain.fields[canonical] = value
    for canonical, raw in fields_raw.items():
        if canonical in chain.fields_raw:
            continue
        chain.fields_raw[canonical] = raw
        if canonical in field_rows:
            chain.field_rows[canonical] = field_rows[canonical]


def _finalize(chain: BagChain, index: dict[str, int]) -> None:
    """补齐必填项的缺值问题（袋号已有，其余按环节归集）。"""
    required = {
        "abo": "血型ABO",
        "rhd": "血型RhD",
        "volume_ml": "容量(ml)",
        "crossmatch_result": "配血结果",
        "issued_at": "发血时间",
        "procedure_started_at": "输血开始时间",
        "procedure_ended_at": "输血结束时间",
        "consent_signed_at": "知情同意签署时间",
    }
    for canonical, label in required.items():
        if canonical not in chain.fields_raw:
            chain.add_issue(
                ChainIssue(
                    code="E_VALUE_EMPTY",
                    field_path=f"bag.{canonical}",
                    message=f"「{label}」是必填项，这一袋没填",
                    value="",
                    expected=label,
                    source_row=chain.source_rows[0] if chain.source_rows else None,
                )
            )
