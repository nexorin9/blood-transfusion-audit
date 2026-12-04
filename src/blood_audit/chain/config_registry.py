"""环节配置的版本注册表：多版本并存 · 在途链按快照版本判定 · 院内增减可比对。

一条袋链从受理到闭环要跨好几个班次，中间输血科很可能会改环节配置——加一环
（院里加了「血液辐照后回输」）、减一环（本院把「输血中观察」并进临床输血记录）、
改时限。**改配置不能让在跑的链中途换口径**：前半段按旧规则、后半段按新规则，
审核记录就没法复核了。

所以这里做三件事：

1. **注册表**：把当前生效的配置与历史归档版本放在一起，按版本号取。
   归档目录默认 ``chain/stages_versions/``，每个 ``*.yaml`` 一版。
2. **快照判定**：链在**受理时**把当时生效的版本号快照到链上
   （``chain.fields["config_version"]``）。此后判定一律按快照那一版走
   （见 :meth:`ChainMachine.config_for`）。
3. **增减可比对**：拿本院当前配置跟**制度基线**（``stages.base.yaml``）比，
   得出「增了哪些环（标院内配置、依据待补）」与「减了哪些环（带理由与审批人）」。
   基线是制度的底账，**不随院内口径改动**。
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..models import BagChain
from .machine import (
    DEFAULT_BASELINE_PATH,
    DEFAULT_STAGES_PATH,
    BaselineConfig,
    RemovedStage,
    StageConfig,
    StageSpec,
    load_baseline,
    load_stage_config,
)

__all__ = [
    "DEFAULT_VERSIONS_DIR",
    "StageConfigDiff",
    "StageConfigRegistry",
    "load_stage_registry",
]

#: 历史版本归档目录（每个 ``*.yaml`` 一版）
DEFAULT_VERSIONS_DIR = Path(__file__).parent / "stages_versions"


@dataclass(frozen=True)
class StageConfigDiff:
    """两个版本之间的环节增减比对结果。

    ``added`` 是本院**增**的环节（不在基线里，必须标院内配置、依据待补）；
    ``removed`` 是本院**减**的环节（带理由与审批人）；``changed`` 是同一环节
    口径变了（时限、必审性、跳环许可等）。
    """

    base_version: str
    target_version: str
    added: tuple[StageSpec, ...] = ()
    removed: tuple[RemovedStage, ...] = ()
    changed: tuple[tuple[str, str], ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "base_version": self.base_version,
            "target_version": self.target_version,
            "added": [
                {
                    "seq": spec.seq,
                    "stage": spec.stage,
                    "origin": spec.origin,
                    "basis_status": spec.basis_status,
                    "basis": spec.basis,
                }
                for spec in self.added
            ],
            "removed": [item.to_dict() for item in self.removed],
            "changed": [
                {"stage": stage, "change": change} for stage, change in self.changed
            ],
        }


class StageConfigRegistry:
    """环节配置的多版本注册表。

    * ``current``：当前生效的一版（受理新链用这版）。
    * ``by_version(version)``：按版本号取一版；取不到返回 ``None``，
      **不静默换版本**——由调用方决定是退回当前版本还是报错。
    * ``config_for_chain(chain)``：按链上快照的版本号取；链上没有快照
      （还没受理）时给当前版本。
    """

    def __init__(
        self,
        current: StageConfig,
        *,
        baseline: BaselineConfig | None = None,
        versions: tuple[StageConfig, ...] = (),
    ) -> None:
        self._current = current
        self._baseline = baseline
        merged: dict[str, StageConfig] = {}
        for config in versions:
            merged[config.version] = config
        merged[current.version] = current
        self._versions = merged

    # -- 只读视图 ---------------------------------------------------------

    @property
    def current(self) -> StageConfig:
        return self._current

    @property
    def baseline(self) -> BaselineConfig | None:
        return self._baseline

    @property
    def versions(self) -> tuple[str, ...]:
        return tuple(sorted(self._versions))

    def by_version(self, version: str) -> StageConfig | None:
        """按版本号取一版；没有就返回 ``None``（不静默换版本）。"""
        return self._versions.get(str(version or "").strip())

    def config_for_chain(self, chain: BagChain) -> StageConfig:
        """这条链按哪一版判定：优先用链上受理时快照的版本号。"""
        snapshot = str((chain.fields or {}).get("config_version") or "").strip()
        if snapshot:
            resolved = self.by_version(snapshot)
            if resolved is not None:
                return resolved
        return self._current

    # -- 增减比对 ---------------------------------------------------------

    def diff(self, base_version: str | None = None) -> StageConfigDiff:
        """拿本院当前配置跟某个版本比，算出增了哪些环、减了哪些环。

        ``base_version`` 省略时跟**制度基线**比（``stages.base.yaml``）——
        基线里的环节都是必审的制度环节。
        """
        target = self._current
        if base_version:
            base = self.by_version(base_version)
            if base is None:
                base = self._baseline
        else:
            base = self._baseline
        if base is None:
            return StageConfigDiff(base_version="", target_version=target.version)

        base_by_stage = {spec.stage: spec for spec in base.stages}
        target_by_stage = {spec.stage: spec for spec in target.stages}

        added = tuple(
            spec
            for spec in target.stages
            if spec.stage not in base_by_stage
        )
        removed = tuple(
            item for item in target.removed_stages if item.stage in base_by_stage
        )
        # 基线里有、目标里没有、但没写留痕的——装载时已被拒，这里只作展示
        silent = tuple(
            spec.stage
            for spec in base.stages
            if spec.stage not in target_by_stage
            and spec.stage not in {item.stage for item in target.removed_stages}
        )
        changed: list[tuple[str, str]] = []
        for spec in target.stages:
            previous = base_by_stage.get(spec.stage)
            if previous is None:
                continue
            if isinstance(previous, StageSpec):
                # 跟另一个完整版本比：时限、必审性、跳环许可、责任方都算口径变化
                for label, old_value, new_value in (
                    ("时限", previous.deadline_minutes, spec.deadline_minutes),
                    (
                        "急救时限",
                        previous.emergency_deadline_minutes,
                        spec.emergency_deadline_minutes,
                    ),
                    ("是否必审", previous.required, spec.required),
                    ("是否允许跳环", previous.allow_skip, spec.allow_skip),
                    ("责任方类型", previous.role, spec.role),
                    ("时限依据状态", previous.basis_status, spec.basis_status),
                ):
                    if old_value != new_value:
                        changed.append((spec.stage, f"{label}：{old_value} → {new_value}"))
            else:
                # 跟制度基线比：基线只记「有这一环」与「是否必审」
                if previous.required != spec.required:
                    changed.append(
                        (
                            spec.stage,
                            f"是否必审：{previous.required} → {spec.required}",
                        )
                    )
        if silent:
            changed.append(
                ("（无留痕删除）", "、".join(silent) + " 不在当前版本里，且 removed_stages 没有留痕")
            )
        return StageConfigDiff(
            base_version=base.version,
            target_version=target.version,
            added=added,
            removed=removed,
            changed=tuple(changed),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "current_version": self._current.version,
            "effective_from": self._current.effective_from,
            "versions": list(self.versions),
            "baseline_version": self._baseline.version if self._baseline else "",
            "removed_stages": [
                item.to_dict() for item in self._current.removed_stages
            ],
        }


def load_stage_registry(
    path: Path | str | None = None,
    *,
    versions_dir: Path | str | None = None,
    baseline_path: Path | str | None = None,
) -> StageConfigRegistry:
    """装载当前配置 + 历史归档 + 制度基线，注册成一张版本表。

    * ``path``：当前生效的配置（默认包内 ``stages.yaml``）；
    * ``versions_dir``：历史版本归档目录（默认 ``chain/stages_versions/``），
      目录不存在时不算错——本院还没改过配置；
    * ``baseline_path``：制度基线（默认包内 ``stages.base.yaml``）。

    归档里的每一版都按**同一套校验**装载：非法版本在装载时就拒，不留到
    某天某条在途链去调它时才炸。
    """
    config_path = Path(path) if path else DEFAULT_STAGES_PATH
    baseline_file = Path(baseline_path) if baseline_path else DEFAULT_BASELINE_PATH
    baseline: BaselineConfig | None = None
    if baseline_file.exists():
        baseline = load_baseline(baseline_file)

    current = load_stage_config(config_path, baseline=baseline)

    archive = Path(versions_dir) if versions_dir else DEFAULT_VERSIONS_DIR
    archived: list[StageConfig] = []
    if archive.exists() and archive.is_dir():
        for item in sorted(archive.glob("*.yaml")):
            if item.resolve() == config_path.resolve():
                continue
            archived.append(load_stage_config(item, baseline=baseline))

    return StageConfigRegistry(current, baseline=baseline, versions=tuple(archived))
