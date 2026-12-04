"""环节判定层的硬拒绝错误。

:class:`ChainTransitionError` 原先定义在 :mod:`blood_audit.chain.machine` 里。
把**旁路规则**（作废分支 / 不良反应分支）拆到独立模块
:mod:`blood_audit.chain.branches` 之后，两个模块都要抛这一种错误——若它仍留在
machine 里，branches 就得反向 import machine，形成循环导入。

因此把它单独拆到本文件：``machine`` 原样再导出一次，
``from blood_audit.chain.machine import ChainTransitionError`` 的老写法照旧可用。
"""

from __future__ import annotations

from typing import Any

__all__ = ["ChainTransitionError"]


class ChainTransitionError(RuntimeError):
    """状态机层的硬拒绝：迁移不合法、幂等键冲突、作废后再推进。

    错误码固定（见 :data:`blood_audit.chain.machine.CHAIN_ERROR_CODES`），错误里
    带来源坐标——错在哪个环节序号、哪个幂等键，现场能当场翻到。
    """

    def __init__(
        self,
        message: str,
        *,
        code: str = "E_ILLEGAL_TRANSITION",
        field_path: str = "",
        value: Any = None,
        source: str = "",
    ) -> None:
        self.code = code
        self.message = message
        self.field_path = field_path
        self.value = value
        self.source = source
        super().__init__(self.render())

    def render(self) -> str:
        parts = [f"[{self.code}] {self.message}"]
        if self.field_path:
            parts.append(f"字段路径={self.field_path}")
        if self.value is not None:
            parts.append(f"实际值={self.value!r}")
        if self.source:
            parts.append(f"来源={self.source}")
        return "；".join(parts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "field_path": self.field_path,
            "value": self.value,
            "source": self.source,
        }
