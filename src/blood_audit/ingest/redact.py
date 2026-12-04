"""脱敏中间件：入站即剥离，落地前再兜一道。

患者姓名与住院号在本产品里**只允许出现在一个地方**：受理瞬间，算出一个
``patient_ref``（住院号后 4 位 + 稳定哈希）就算完。模型层已经把这条纪律做成
结构保证（明细表列白名单里根本没有这两个字段），但**结构保证管不住三条
还会漏的路**：

* **入站**：三种取数形态拿到的原始记录里都可能夹着患者标识——床旁表把姓名
  写在备注栏、FHIR 扩展里带住院号、只读视图顺手 ``select`` 出了病案号。
  :meth:`Redactor.strip_identifiers` 在报文进受理层的第一步就摘掉它们，并把
  原值登记进**本进程的敏感值登记表**。
* **日志与异常**：登记过的原值在自由文本（异常消息、日志字段、报文片段）里
  一律替换成占位符。这一层对齐源产品统一报文编解码层「错误带类型名 + 值
  回显」的口径——但**值回显先过脱敏器**：源产品的回显里不会有患者标识，本
  产品的回显里可能有，所以那条契约要改写，不能照抄。
* **事件链与导出**：事件锚点只存字段路径与来源坐标（不存原值）；导出产物的
  每个单元格都过一遍脱敏器（:func:`write_redacted_xlsx`）。

**为什么登记表是进程级的**：受理台是常驻服务，一个进程一个盐、一份登记表。
登记表里只放**原值字符串**，不放「姓名 → 住院号」的对应关系；进程退出即弃。
"""

from __future__ import annotations

import json
import os
import threading
from datetime import datetime
from pathlib import Path
from collections.abc import Mapping as MappingABC
from typing import Any, Mapping

from ..models import (
    ADMISSION_NO_FIELDS,
    DEFAULT_REF_SALT,
    IDENTIFIER_FIELDS,
    PATIENT_NAME_FIELDS,
    make_patient_ref,
)
from .fieldmap import active_alias_map

__all__ = [
    "ADMISSION_NO_FIELDS",
    "IDENTIFIER_FIELDS",
    "LOG_FIELD_WHITELIST",
    "PATIENT_NAME_FIELDS",
    "PLACEHOLDER_ADMISSION",
    "PLACEHOLDER_IDENTITY",
    "PLACEHOLDER_NAME",
    "REF_SALT_ENV",
    "TRANSIENT_IDENTIFIER_FIELDS",
    "Redactor",
    "current_redactor",
    "current_salt",
    "log_record",
    "patient_ref_for",
    "redact_record",
    "reset_redactor",
    "scrub_exception",
    "scrub_payload",
    "scrub_text",
    "scrub_value",
    "scrub_values",
    "write_log_line",
    "write_redacted_xlsx",
]

#: 哈希盐的环境变量名。**换盐会让历史 patient_ref 全部变化**（跨轮对账会断），
#: 因此生产必须固定一个盐并留档。
REF_SALT_ENV = "BLOOD_REF_SALT"

#: 脱敏占位符。三种分开写，是为了让看日志的人一眼分得出抹掉的是什么。
PLACEHOLDER_NAME = "<姓名已脱敏>"
PLACEHOLDER_ADMISSION = "<住院号已脱敏>"
PLACEHOLDER_IDENTITY = "<患者标识已脱敏>"

#: 别名表把「姓名 / 患者姓名 / 住院号 / 病案号」折成的规范名（**只透传**，
#: 算完 patient_ref 即丢）。这层不能靠 :data:`IDENTIFIER_FIELDS` 兜——它收的是
#: 规范名，这几个是折过之后的中间名。
TRANSIENT_IDENTIFIER_FIELDS: frozenset[str] = frozenset(
    {"_patient_name", "_admission_no"}
)

#: 结构化日志的字段白名单：**不在表里的字段一律不落日志**。
#:
#: 白名单制而不是黑名单制，是因为日志字段是**将来才长出来的**——加一个字段
#: 就多一处可能泄漏的地方。白名单把默认状态设成"不落"，新增字段要显式开口子。
LOG_FIELD_WHITELIST: frozenset[str] = frozenset(
    {
        "ts",
        "level",
        "event",
        "module",
        "request_id",
        "bag_no",
        "chain_seq",
        "stage",
        "state",
        "dept",
        "staff_id",
        "code",
        "message",
        "reason",
        "count",
        "duration_ms",
        "source_hash",
        "config_version",
        "channel_id",
        "status_code",
        # —— 运行摘要的六个数（任务 47）——
        "accepted",
        "closed",
        "missed",
        "alerts",
        "failed",
        "elapsed_ms",
        # —— 运行摘要的上下文 ——
        "batch",
        "degraded",
        "active_channel",
        "path",
        "note",
    }
)

#: 纯数字的敏感值要够长才做整体替换：4 位数字满地都是（年份、床号、容量），
#: 整体抹掉会把有用的诊断信息一起抹了。6 位以上才认定为住院号 / 手机号。
_MIN_DIGIT_SECRET_LEN = 6
#: 非数字的敏感值（姓名）短于 2 个字符不具备区分度，同样不做整体替换。
_MIN_TEXT_SECRET_LEN = 2


def current_salt() -> str:
    """当前生效的哈希盐：环境变量 ``BLOOD_REF_SALT`` 优先，未设置回内置默认盐。"""
    return (os.environ.get(REF_SALT_ENV, "") or "").strip() or DEFAULT_REF_SALT


def _is_scrubbable(text: str) -> bool:
    """这个原值值不值得做整体替换。

    * 纯数字：至少 6 位（住院号、手机号、身份证号都够长；4 位数字满地都是）。
    * 其它：至少 2 个字符（一个字的姓名不具备区分度，整体替换会把中文正文
      抹花）。
    """
    stripped = text.strip()
    if len(stripped) < _MIN_TEXT_SECRET_LEN:
        return False
    if stripped.isdigit():
        return len(stripped) >= _MIN_DIGIT_SECRET_LEN
    return True


class Redactor:
    """脱敏器：登记敏感原值，把它们从载荷 / 文本 / 异常 / 日志里抹掉。

    一个进程一个实例（见 :func:`current_redactor`）。登记表只存原值字符串，
    不存「姓名 → 住院号」的对应关系——没人能从登记表里还原出一个患者。
    """

    def __init__(self, salt: str = "") -> None:
        self._salt = (salt or "").strip() or current_salt()
        self._secrets: dict[str, str] = {}
        self._lock = threading.Lock()
        # 登记表按「原值长 → 短」排好的**缓存**。登记表只在有新的敏感原值
        # 进来时才变，而 :meth:`scrub_text` 是**每个字符串**都要调一次——
        # 压测（Task 42）量出来每次都重排一遍登记表是受理路径上的第二大
        # 开销。缓存只是把同一份排序结果复用，替换语义一字未改：
        # 同一批原值、同一顺序、同样的替换。
        self._secrets_sorted: list[tuple[str, str]] = []
        self._secrets_dirty = False

    # -- 盐 ---------------------------------------------------------------

    @property
    def salt(self) -> str:
        return self._salt

    def sync_salt(self, salt: str) -> None:
        """把盐对齐到当前环境变量。盐变了，历史 patient_ref 与新算的对不上，
        因此换盐必须留档（见 :data:`REF_SALT_ENV`）。"""
        resolved = (salt or "").strip() or current_salt()
        if resolved != self._salt:
            self._salt = resolved

    def patient_ref(self, admission_no: str) -> str:
        """脱敏标识：住院号后 4 位 + 稳定哈希（原住院号不落库）。"""
        return make_patient_ref(admission_no, self._salt)

    # -- 敏感值登记 -------------------------------------------------------

    def register(self, value: Any, kind: str = "identity") -> str:
        """登记一个敏感原值，之后它在自由文本里会被替换掉。

        ``kind`` 决定占位符：``name`` / ``admission`` / 其它一律按「患者标识」。
        返回登记上去的原值（太短或为空则返回空串，表示没登记）。
        """
        text = str(value or "").strip()
        if not text or not _is_scrubbable(text):
            return ""
        placeholder = {
            "name": PLACEHOLDER_NAME,
            "admission": PLACEHOLDER_ADMISSION,
        }.get(kind, PLACEHOLDER_IDENTITY)
        with self._lock:
            if self._secrets.get(text) != placeholder:
                self._secrets[text] = placeholder
                self._secrets_dirty = True
        return text

    def registered(self) -> list[str]:
        """当前登记的敏感原值（只给测试与自检看，不给日志看）。"""
        with self._lock:
            return sorted(self._secrets)

    # -- 文本与载荷 -------------------------------------------------------

    def _ordered_secrets(self) -> list[tuple[str, str]]:
        """登记表按「原值长 → 短」排好的一份（带缓存）。

        排序结果只跟登记表有关，登记表不变就不必重排——这是压测量出来的
        纯开销削减，替换语义一字未改。
        """
        with self._lock:
            if self._secrets_dirty or not self._secrets_sorted:
                self._secrets_sorted = sorted(
                    self._secrets.items(), key=lambda kv: -len(kv[0])
                )
                self._secrets_dirty = False
            return self._secrets_sorted

    def scrub_text(self, text: str) -> str:
        """把登记过的原值从自由文本里替换成占位符。"""
        if not isinstance(text, str) or not text:
            return text
        secrets = self._ordered_secrets()
        if not secrets:
            return text
        # 原值比整段文本还长就不可能命中——短的键值、时间戳、状态枚举
        # 直接跳过匹配，省掉逐条子串查找。
        if len(text) < self._shortest_secret_len(secrets):
            return text
        for secret, placeholder in secrets:
            if secret in text:
                text = text.replace(secret, placeholder)
        return text

    @staticmethod
    def _shortest_secret_len(secrets: list[tuple[str, str]]) -> int:
        """登记表里最短原值的长度（缓存里已按长 → 短排好，最后一条即最短）。"""
        return len(secrets[-1][0]) if secrets else 0

    def scrub_value(self, value: Any) -> Any:
        """脱敏一个值：字符串走文本替换，结构化值递归。"""
        if isinstance(value, str):
            return self.scrub_text(value)
        if isinstance(value, MappingABC):
            return self.scrub_payload(value)
        if isinstance(value, (list, tuple)):
            return [self.scrub_value(item) for item in value]
        return value

    def scrub_payload(self, payload: Any) -> Any:
        """脱敏一个结构化载荷（**入站边界用**：标识键整个丢掉）。

        * **键名命中患者标识**：整个条目丢掉（不留空壳——空壳会让人以为
          「这一栏没填」），并把它的值登记成敏感值；
        * **自由文本**：按登记表替换。

        内部结构里如果出现这种键，说明有人绕过了受理层——那种情况要**大声
        失败**（见 :func:`blood_audit.models.assert_redacted`），不能悄悄丢掉。
        内部结构用 :meth:`scrub_values`。
        """
        if isinstance(payload, MappingABC):
            cleaned: dict[str, Any] = {}
            for key, value in payload.items():
                key_text = str(key)
                if self._is_identifier_key(key_text):
                    self.register(value, self._identifier_kind(key_text))
                    continue
                cleaned[key_text] = self.scrub_payload(value)
            return cleaned
        if isinstance(payload, (list, tuple)):
            return [self.scrub_payload(item) for item in payload]
        if isinstance(payload, str):
            return self.scrub_text(payload)
        return payload

    def scrub_values(self, payload: Any) -> Any:
        """只脱敏**值**，不动键名与结构（**内部结构用**）。

        登记过的原值在自由文本里替换成占位符；但键名一律原样保留——键名命中
        患者标识是**结构性事故**，该由 :func:`~blood_audit.models.assert_redacted`
        大声报错，而不是在这里被悄悄吞掉。
        """
        if isinstance(payload, MappingABC):
            return {str(key): self.scrub_values(value) for key, value in payload.items()}
        if isinstance(payload, (list, tuple)):
            return [self.scrub_values(item) for item in payload]
        if isinstance(payload, str):
            return self.scrub_text(payload)
        return payload

    # -- 入站剥离 ---------------------------------------------------------

    def strip_identifiers(self, raw: Mapping[str, Any]) -> tuple[dict[str, Any], str]:
        """入站剥离：摘掉患者标识，返回 ``(净化后的映射, patient_ref)``。

        判定依据有两条，任一命中即算患者标识：

        * 原始键名命中 :data:`IDENTIFIER_FIELDS`（姓名 / 住院号 / 病案号 /
          身份证号 / 手机号……）；
        * 别名表折出来的规范名命中 :data:`TRANSIENT_IDENTIFIER_FIELDS`。
        """
        clean: dict[str, Any] = {}
        admission_no = ""
        for key, value in raw.items():
            key_text = str(key)
            canonical = self._canonical(key_text)
            if self._is_identifier_key(key_text, canonical):
                kind = self._identifier_kind(key_text, canonical)
                self.register(value, kind)
                if kind == "admission" and not admission_no:
                    admission_no = str(value or "").strip()
                continue
            clean[key] = value
        patient_ref = self.patient_ref(admission_no) if admission_no else ""
        return clean, patient_ref

    # -- 异常与日志 -------------------------------------------------------

    def scrub_exception(self, exc: BaseException) -> str:
        """异常消息脱敏。

        只留**一句话**，不带堆栈、不带原始报文——堆栈里常夹着请求体片段，
        那是最容易把患者标识带出去的地方。
        """
        message = str(exc)
        message = self.scrub_text(message)
        code = getattr(exc, "code", "")
        prefix = f"[{code}] " if code else ""
        return f"{prefix}{message}"

    def log_record(self, event: str, **fields: Any) -> dict[str, Any]:
        """按白名单拼一条结构化日志记录（还没写盘）。"""
        record: dict[str, Any] = {
            "ts": datetime.now().isoformat(sep=" ", timespec="milliseconds"),
            "level": str(fields.pop("level", "INFO") or "INFO"),
            "event": str(event),
        }
        for key, value in fields.items():
            if key not in LOG_FIELD_WHITELIST:
                continue  # 白名单外：不落
            record[key] = self.scrub_value(value)
        return record

    # -- 内部 -------------------------------------------------------------

    @staticmethod
    def _canonical(key: str) -> str:
        try:
            return active_alias_map().canonical(key)
        except Exception:  # pragma: no cover - 别名表不可用时按原名处理
            return key

    @staticmethod
    def _is_identifier_key(key: str, canonical: str = "") -> bool:
        if key in IDENTIFIER_FIELDS:
            return True
        if canonical and canonical in IDENTIFIER_FIELDS:
            return True
        return bool(canonical and canonical in TRANSIENT_IDENTIFIER_FIELDS)

    @staticmethod
    def _identifier_kind(key: str = "", canonical: str = "") -> str:
        if canonical == "_patient_name" or key in PATIENT_NAME_FIELDS:
            return "name"
        if canonical == "_admission_no" or key in ADMISSION_NO_FIELDS:
            return "admission"
        return "identity"


# ---------------------------------------------------------------------------
# 进程级脱敏器
# ---------------------------------------------------------------------------

_CURRENT: Redactor | None = None
_CURRENT_LOCK = threading.Lock()


def current_redactor() -> Redactor:
    """当前进程的脱敏器（首次调用时建，盐随环境变量走）。"""
    global _CURRENT
    with _CURRENT_LOCK:
        if _CURRENT is None:
            _CURRENT = Redactor()
        else:
            _CURRENT.sync_salt(current_salt())
        return _CURRENT


def reset_redactor() -> None:
    """清空进程级脱敏器（测试用；生产不调用）。"""
    global _CURRENT
    with _CURRENT_LOCK:
        _CURRENT = None


# ---------------------------------------------------------------------------
# 模块级便捷函数
# ---------------------------------------------------------------------------


def scrub_text(text: str) -> str:
    """把登记过的敏感原值从自由文本里替换掉。"""
    return current_redactor().scrub_text(text)


def scrub_value(value: Any) -> Any:
    """脱敏一个值（字符串 / 结构化载荷都吃）。"""
    return current_redactor().scrub_value(value)


def scrub_payload(payload: Any) -> Any:
    """脱敏一个结构化载荷（入站边界：标识键整个丢掉）。"""
    return current_redactor().scrub_payload(payload)


def scrub_values(payload: Any) -> Any:
    """只脱敏值，键名与结构不动（内部结构用）。"""
    return current_redactor().scrub_values(payload)


def scrub_exception(exc: BaseException) -> str:
    """异常消息脱敏（不带堆栈、不带原始报文）。"""
    return current_redactor().scrub_exception(exc)


def patient_ref_for(admission_no: str, *, salt: str = "") -> str:
    """脱敏标识：住院号后 4 位 + 稳定哈希。盐默认取当前生效的盐。"""
    if salt:
        return make_patient_ref(admission_no, salt)
    return current_redactor().patient_ref(admission_no)


def redact_record(
    raw: Mapping[str, Any], *, redactor: Redactor | None = None
) -> tuple[dict[str, Any], str]:
    """入站剥离：返回 ``(净化后的映射, patient_ref)``。"""
    target = redactor or current_redactor()
    return target.strip_identifiers(raw)


def log_record(event: str, **fields: Any) -> dict[str, Any]:
    """按白名单拼一条结构化日志记录（还没写盘）。"""
    return current_redactor().log_record(event, **fields)


def write_log_line(
    path: Path | str,
    event: str,
    *,
    redactor: Redactor | None = None,
    **fields: Any,
) -> dict[str, Any]:
    """往 JSON 行日志文件里追加一条记录，返回写下去的那一条。

    **一行一个 JSON 对象**：机器读得懂，人 grep 也看得懂。字段走白名单，
    值过脱敏器。
    """
    target = redactor or current_redactor()
    record = target.log_record(event, **fields)
    target_path = Path(path)
    target_path.parent.mkdir(parents=True, exist_ok=True)
    with target_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
    return record


def write_redacted_xlsx(
    path: Path | str,
    sheets: list[tuple[str, list[Any], list[list[Any]]]],
    *,
    redactor: Redactor | None = None,
    hyperlinks: Mapping[tuple[str, int, int], str] | None = None,
    column_widths: Mapping[tuple[str, int], int] | None = None,
    freeze_header: bool = True,
) -> Path:
    """写一份**逐格脱敏**的 xlsx。

    ``sheets`` 是 ``[(表名, 表头, 行)]``。每一格的值都先过脱敏器再落盘——
    导出物是要发给医务科、贴进审核底稿的东西，不能靠调用方自觉。

    ``hyperlinks`` 的键是 ``(表名, 行号, 列号)``（行列均从 **1** 起算，第 1 行
    是表头），值是跳转目标：``#'环节明细'!A5`` 这样的表内跳转，或 ``file://``
    / ``https://`` 这样的原始记录链接。审核底稿是给人用的——「点得回去」比
    「写着坐标」更有用。

    ``column_widths`` 的键是 ``(表名, 列号)``，值是列宽。默认给一个不折行、
    不撑爆的宽度。
    """
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Font
    from openpyxl.utils import get_column_letter

    target = redactor or current_redactor()
    workbook = Workbook()
    workbook.remove(workbook.active)
    for title, headers, rows in sheets:
        sheet_title = (str(title) or "Sheet")[:31]
        worksheet = workbook.create_sheet(title=sheet_title)
        worksheet.append(
            [target.scrub_value(head) if head is not None else "" for head in headers]
        )
        header_font = Font(bold=True)
        for cell in worksheet[1]:
            cell.font = header_font
            cell.alignment = Alignment(vertical="center")
        for row in rows:
            worksheet.append(
                [
                    target.scrub_value(cell) if cell is not None else ""
                    for cell in row
                ]
            )
        if freeze_header and headers:
            worksheet.freeze_panes = "A2"
        widths = column_widths or {}
        for column_index in range(1, len(headers) + 1):
            width = widths.get((sheet_title, column_index))
            if width is None:
                width = widths.get((str(title), column_index))
            worksheet.column_dimensions[get_column_letter(column_index)].width = (
                width or 16
            )
    for (sheet_title, row_no, column_no), target_url in (hyperlinks or {}).items():
        if sheet_title not in workbook.sheetnames:
            continue
        worksheet = workbook[sheet_title]
        if row_no < 1 or column_no < 1:
            continue
        try:
            cell = worksheet.cell(row=row_no, column=column_no)
        except (ValueError, IndexError):  # pragma: no cover - 越界坐标的护栏
            continue
        cell.hyperlink = target_url
        cell.style = "Hyperlink"
    target_path = Path(path)
    target_path.parent.mkdir(parents=True, exist_ok=True)
    workbook.save(target_path)
    return target_path
