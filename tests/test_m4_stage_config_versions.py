"""M4 环节版本化配置与院内增减。

九环节清单每院不同、也会变。这一层管的是**口径本身**：

* **配置结构化**：每一环带序号、名称、责任方类型、时限、是否必审、是否允许
  跳环、缺失后果；版本号与生效时间写在配置头上。
* **配置校验**：序号跳号、时限非正、把后置环节设成前置环节的必审前置——一律
  **拒绝装载**并说清原因，不静默按默认值跑。
* **院内增减**：增环节必须标「院内配置」（依据待补）；减环节必须写**理由 +
  审批人**，**没有理由的删除不许发生**（制度上的必审环节尤其不许悄悄删）。
* **版本快照**：链在**受理时**快照当时生效的配置版本。之后院内改了配置，
  **在途链仍按快照那一版判定**——前半段按旧规则、后半段按新规则的链没法复核。
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
import yaml

from blood_audit.chain import (
    ChainMachine,
    ChainTransitionError,
    StageConfigRegistry,
    load_baseline,
    load_stage_config,
    load_stage_registry,
)
from blood_audit.ingest.normalize import normalize_chain

CONFIG_DIR = Path(__file__).parent.parent / "src" / "blood_audit" / "chain"
SHIPPED = CONFIG_DIR / "stages.yaml"
BASELINE = CONFIG_DIR / "stages.base.yaml"

BASE_FIELDS: dict[str, object] = {
    "bag_no": "BT-2026-0251",
    "request_no": "BL-2026-0251",
    "requesting_dept": "普外科",
    "priority": "常规",
    "request_at": "2026-03-01 08:00",
    "consent_signed_at": "2026-03-01 08:20",
    "consent_signed_by": "S-0431",
    "indication_approved_at": "2026-03-01 08:40",
    "indication_approved_by": "S-0431",
    "crossmatch_result": "相合",
    "issued_at": "2026-03-01 09:10",
    "issued_by": "T-0001",
    "procedure_started_at": "2026-03-01 10:20",
    "procedure_ended_at": "2026-03-01 11:50",
    "post_management_at": "2026-03-01 13:05",
    "post_management_by": "N-0233",
    "patient_ref": "ref-9d02",
}


def make_chain(**overrides):
    raw = dict(BASE_FIELDS)
    for key, value in overrides.items():
        if value is None:
            raw.pop(key, None)
        else:
            raw[key] = value
    return normalize_chain(raw, source_row=51, source_kind="bedside_delivery")


def reindex(stages: list[dict]) -> list[dict]:
    """增删环节后重新编号，并把 ``depends_on`` 按环节名重映射。

    环节序号变了，依赖关系要跟着走——不然配置里会留下「依赖自己」的脏数据，
    装载时会被依赖合法性校验拦下（那正是校验要干的事，但测试要先过前置）。
    """
    old_to_name = {item["seq"]: item["stage"] for item in stages}
    new_seq = {item["stage"]: index for index, item in enumerate(stages, start=1)}
    out: list[dict] = []
    for item in stages:
        new = dict(item)
        deps: list[int] = []
        for dep in item.get("depends_on") or []:
            name = old_to_name.get(dep)
            if name in new_seq:
                deps.append(new_seq[name])
        new["depends_on"] = deps
        new["seq"] = new_seq[item["stage"]]
        out.append(new)
    return out


def shipped_raw() -> dict:
    return yaml.safe_load(SHIPPED.read_text(encoding="utf-8"))


def write_config(
    tmp_path: Path,
    *,
    version: str,
    stages: list[dict] | None = None,
    removed_stages: list[dict] | None = None,
    mutate=None,
    name: str = "stages.yaml",
    with_baseline: bool = True,
) -> Path:
    """把一份改过的环节配置写到临时目录（旁边放上制度基线）。"""
    raw = shipped_raw()
    raw["version"] = version
    if stages is not None:
        raw["stages"] = stages
    raw["removed_stages"] = removed_stages if removed_stages is not None else []
    if mutate is not None:
        mutate(raw)
    tmp_path.mkdir(parents=True, exist_ok=True)
    path = tmp_path / name
    path.write_text(
        yaml.safe_dump(raw, allow_unicode=True, sort_keys=False), encoding="utf-8"
    )
    if with_baseline:
        shutil.copy(BASELINE, tmp_path / BASELINE.name)
    return path


# ---------------------------------------------------------------------------
# 一、配置结构化
# ---------------------------------------------------------------------------


def test_shipped_config_carries_every_stage_field():
    """每一环都要说清：谁负责、多久走完、能不能跳、缺了会怎样。"""
    config = load_stage_config()
    assert config.version == "stages-2026.12.03-1"
    assert config.effective_from
    assert config.baseline_version == "stages-baseline-2018-08"
    assert len(config.stages) == 9
    for spec in config.stages:
        assert spec.seq >= 1
        assert spec.stage
        assert spec.role, "责任方类型不能为空"
        assert spec.deadline_minutes > 0
        assert spec.emergency_deadline_minutes > 0
        assert isinstance(spec.required, bool)
        assert isinstance(spec.allow_skip, bool)
        assert spec.missing_consequence, "缺失后果要写清楚"
        assert spec.origin == "institutional"
        assert spec.basis_status == "confirmed"
        assert spec.basis


def test_shipped_config_declares_dependencies_on_earlier_stages():
    """前置依赖的序号必须小于本环——后置环节不能当必审前置。"""
    config = load_stage_config()
    for spec in config.stages:
        for dep in spec.depends_on:
            assert dep < spec.seq


def test_baseline_holds_the_nine_institutional_stages():
    """制度底账是九个必审环节，且不随院内口径改动。"""
    baseline = load_baseline()
    assert baseline.version == "stages-baseline-2018-08"
    assert len(baseline.stages) == 9
    assert baseline.required_names() == baseline.names
    assert "输血治疗知情同意" in baseline.names


# ---------------------------------------------------------------------------
# 二、配置校验：非法配置拒绝装载
# ---------------------------------------------------------------------------


def test_seq_gap_is_rejected_with_a_clear_reason(tmp_path):
    raw = shipped_raw()
    raw["stages"][4]["seq"] = 10  # 跳号（不制造重复序号）
    path = tmp_path / "stages.yaml"
    path.write_text(yaml.safe_dump(raw, allow_unicode=True, sort_keys=False), encoding="utf-8")
    with pytest.raises(ChainTransitionError) as excinfo:
        load_stage_config(path)
    assert excinfo.value.code == "E_CHAIN_CONFIG_INVALID"
    assert "序号必须从 1 连续排下去" in excinfo.value.message


def test_non_positive_deadline_is_rejected_with_a_clear_reason(tmp_path):
    raw = shipped_raw()
    raw["stages"][3]["deadline_minutes"] = 0
    path = tmp_path / "stages.yaml"
    path.write_text(yaml.safe_dump(raw, allow_unicode=True, sort_keys=False), encoding="utf-8")
    with pytest.raises(ChainTransitionError) as excinfo:
        load_stage_config(path)
    assert excinfo.value.code == "E_CHAIN_CONFIG_INVALID"
    assert "时限必须是正整数分钟" in excinfo.value.message


def test_depending_on_a_later_stage_is_rejected(tmp_path):
    """把后置环节设成前置环节的必审前置——非法配置，装载即拒。"""
    raw = shipped_raw()
    raw["stages"][1]["depends_on"] = [5]  # 第 2 环依赖第 5 环
    path = tmp_path / "stages.yaml"
    path.write_text(yaml.safe_dump(raw, allow_unicode=True, sort_keys=False), encoding="utf-8")
    with pytest.raises(ChainTransitionError) as excinfo:
        load_stage_config(path)
    assert excinfo.value.code == "E_CHAIN_CONFIG_INVALID"
    assert "把后置环节" in excinfo.value.message
    assert "必审前置" in excinfo.value.message


def test_unknown_confirmation_point_is_rejected(tmp_path):
    raw = shipped_raw()
    raw["stages"][1]["confirmation_point"] = "sign"
    path = tmp_path / "stages.yaml"
    path.write_text(yaml.safe_dump(raw, allow_unicode=True, sort_keys=False), encoding="utf-8")
    with pytest.raises(ChainTransitionError) as excinfo:
        load_stage_config(path)
    assert excinfo.value.code == "E_CHAIN_CONFIG_INVALID"
    assert "确认点" in excinfo.value.message


# ---------------------------------------------------------------------------
# 三、院内增减
# ---------------------------------------------------------------------------


def _hospital_stage(seq: int = 99) -> dict:
    """一个本院自增环节。

    临时序号取 99（远离九环的序号段），``reindex`` 会按位置重新编号——
    直接给 seq=2 会和「输血治疗知情同意」撞号，依赖重映射就乱了。
    """
    return {
        "seq": seq,
        "stage": "血液辐照回输确认",
        "state": "待确认",
        "role": "临床医师",
        "dept_from": "request_dept",
        "dept": "",
        "deadline_minutes": 45,
        "emergency_deadline_minutes": 15,
        "required": True,
        "allow_skip": False,
        "confirmation_point": "",
        "missing_consequence": "缺血液辐照回输确认记录",
        "basis": "",
        "origin": "hospital-local",
        "basis_status": "pending",
        "depends_on": [1],
        "time_field": "",
    }


def test_hospital_added_stage_must_be_marked_as_hospital_local(tmp_path):
    """不在制度基线里的环节，必须标「院内配置」——否则装载时拒收。"""
    stages = [dict(item) for item in shipped_raw()["stages"]]
    extra = _hospital_stage()
    extra["origin"] = "institutional"
    stages.insert(1, extra)
    path = write_config(
        tmp_path, version="stages-2026.12.03-2", stages=reindex(stages)
    )
    with pytest.raises(ChainTransitionError) as excinfo:
        load_stage_config(path)
    assert excinfo.value.code == "E_CHAIN_CONFIG_INVALID"
    assert "必须标 origin: hospital-local" in excinfo.value.message


def test_hospital_added_stage_loads_when_marked(tmp_path):
    """标了院内配置（依据待补）就能装载，并在配置里留痕。"""
    stages = [dict(item) for item in shipped_raw()["stages"]]
    stages.insert(1, _hospital_stage())
    path = write_config(
        tmp_path, version="stages-2026.12.03-2", stages=reindex(stages)
    )
    config = load_stage_config(path)
    assert len(config.stages) == 10
    added = config.by_seq(2)
    assert added.stage == "血液辐照回输确认"
    assert added.is_hospital_local
    assert added.basis_status == "pending"


def test_hospital_added_stage_marked_confirmed_needs_a_basis(tmp_path):
    """院内增环节标「依据已核」就必须给出依据文号，否则拒收。"""
    stages = [dict(item) for item in shipped_raw()["stages"]]
    extra = _hospital_stage()
    extra["basis_status"] = "confirmed"
    extra["basis"] = ""
    stages.insert(1, extra)
    path = write_config(
        tmp_path, version="stages-2026.12.03-2", stages=reindex(stages)
    )
    with pytest.raises(ChainTransitionError) as excinfo:
        load_stage_config(path)
    assert excinfo.value.code == "E_CHAIN_CONFIG_INVALID"
    assert "依据已核却没有依据文号" in excinfo.value.message


def test_removing_a_required_stage_without_a_reason_is_rejected(tmp_path):
    """必审环节不许悄悄删——没有理由的删除在装载时就被拒。"""
    stages = reindex(
        [
            dict(item)
            for item in shipped_raw()["stages"]
            if item["stage"] != "输血中观察"
        ]
    )
    path = write_config(tmp_path, version="stages-2026.12.03-2", stages=stages)
    with pytest.raises(ChainTransitionError) as excinfo:
        load_stage_config(path)
    assert excinfo.value.code == "E_CHAIN_CONFIG_INVALID"
    assert "不允许无理由删必审环节" in excinfo.value.message
    assert "输血中观察" in excinfo.value.message


def test_removed_stage_without_reason_is_rejected(tmp_path):
    """减环节的留痕里没有理由——拒收。"""
    stages = reindex(
        [
            dict(item)
            for item in shipped_raw()["stages"]
            if item["stage"] != "输血中观察"
        ]
    )
    path = write_config(
        tmp_path,
        version="stages-2026.12.03-2",
        stages=stages,
        removed_stages=[{"stage": "输血中观察", "approved_by": "输血科主任"}],
    )
    with pytest.raises(ChainTransitionError) as excinfo:
        load_stage_config(path)
    assert excinfo.value.code == "E_CHAIN_CONFIG_INVALID"
    assert "必须写理由" in excinfo.value.message


def test_removed_stage_without_approver_is_rejected(tmp_path):
    """减环节的留痕里没有审批人——查不到是谁批的，不予受理。"""
    stages = reindex(
        [
            dict(item)
            for item in shipped_raw()["stages"]
            if item["stage"] != "输血中观察"
        ]
    )
    path = write_config(
        tmp_path,
        version="stages-2026.12.03-2",
        stages=stages,
        removed_stages=[{"stage": "输血中观察", "reason": "本院并入临床输血记录"}],
    )
    with pytest.raises(ChainTransitionError) as excinfo:
        load_stage_config(path)
    assert excinfo.value.code == "E_CHAIN_CONFIG_INVALID"
    assert "必须写审批人" in excinfo.value.message


def test_removing_a_stage_with_reason_and_approver_loads_and_keeps_the_trace(tmp_path):
    """减环节写清理由 + 审批人就能装载，且这一版的留痕还在。"""
    stages = reindex(
        [
            dict(item)
            for item in shipped_raw()["stages"]
            if item["stage"] != "输血中观察"
        ]
    )
    path = write_config(
        tmp_path,
        version="stages-2026.12.03-2",
        stages=stages,
        removed_stages=[
            {
                "stage": "输血中观察",
                "reason": "本院将输中观察并入临床输血记录一并回传",
                "approved_by": "输血科主任 Z-01",
            }
        ],
    )
    config = load_stage_config(path)
    assert len(config.stages) == 8
    assert "输血中观察" not in {spec.stage for spec in config.stages}
    assert len(config.removed_stages) == 1
    removal = config.removed_stages[0]
    assert removal.stage == "输血中观察"
    assert removal.reason
    assert removal.approved_by == "输血科主任 Z-01"
    assert removal.removed_in_version == "stages-2026.12.03-2"


def test_removed_stage_name_must_exist_in_the_baseline(tmp_path):
    """留痕里的环节名写错了——拒收，不让错字混进版本。"""
    stages = reindex(
        [
            dict(item)
            for item in shipped_raw()["stages"]
            if item["stage"] != "输血中观察"
        ]
    )
    path = write_config(
        tmp_path,
        version="stages-2026.12.03-2",
        stages=stages,
        removed_stages=[
            {
                "stage": "输血中察观",
                "reason": "写错了名字",
                "approved_by": "输血科主任 Z-01",
            }
        ],
    )
    with pytest.raises(ChainTransitionError) as excinfo:
        load_stage_config(path)
    assert excinfo.value.code == "E_CHAIN_CONFIG_INVALID"
    assert "不在制度基线里" in excinfo.value.message


# ---------------------------------------------------------------------------
# 四、版本快照：改配置后老链仍按老版本判定
# ---------------------------------------------------------------------------


def _two_version_world(tmp_path):
    """造一个「先九环、后十环」的两版世界，返回 (旧版路径, 注册表目录)。"""
    old_path = write_config(
        tmp_path / "old",
        version="stages-2026.12.03-1",
        stages=[dict(item) for item in shipped_raw()["stages"]],
        name="stages.yaml",
    )
    (tmp_path / "old").mkdir(exist_ok=True)
    archive = tmp_path / "versions"
    archive.mkdir(exist_ok=True)
    shutil.copy(old_path, archive / "stages-v1.yaml")
    shipped_stages = [dict(item) for item in shipped_raw()["stages"]]
    stages = reindex(shipped_stages[:1] + [_hospital_stage()] + shipped_stages[1:])
    new_path = write_config(
        tmp_path,
        version="stages-2026.12.03-2",
        stages=stages,
        name="stages.yaml",
    )
    return new_path, archive


def test_in_flight_chain_keeps_its_snapshot_version_after_a_config_change(tmp_path):
    """改配置后老链仍按老版本判定，新链按新版本。"""
    new_path, archive = _two_version_world(tmp_path)

    old_registry = load_stage_registry(SHIPPED, versions_dir=archive)
    old_machine = ChainMachine(old_registry.current, registry=old_registry)

    chain = make_chain()
    old_machine.start(chain)
    assert chain.fields["config_version"] == "stages-2026.12.03-1"
    old_machine.advance(chain, 2, at=None)

    # 院内改了配置：加了一环「新环」，版本升到 -2，旧版进归档
    new_registry = load_stage_registry(new_path, versions_dir=archive)
    assert new_registry.current.version == "stages-2026.12.03-2"
    assert "stages-2026.12.03-1" in new_registry.versions

    new_machine = ChainMachine(new_registry.current, registry=new_registry)

    # 老链仍按旧版判定：第 3 环是「适应证判断」（新版里第 3 环已是别的环）
    assert new_machine.config_for(chain).version == "stages-2026.12.03-1"
    assert new_machine.config_for(chain).by_seq(3).stage == "适应证判断"
    new_machine.advance(chain, 3)
    landed = [node.stage for node in chain.stages]
    assert landed == ["用血申请", "输血治疗知情同意", "适应证判断"]

    # 新链按新版判定：第 2 环是院内新增的那一环
    fresh = make_chain(bag_no="BT-2026-0252", request_no="BL-2026-0252")
    new_machine.start(fresh)
    assert fresh.fields["config_version"] == "stages-2026.12.03-2"
    assert new_machine.config_for(fresh).by_seq(2).stage == "血液辐照回输确认"


def test_config_version_is_recorded_in_the_chain_events():
    """配置版本随审核记录留痕——事后能复核「当时按哪一版口径判的」。"""
    registry = load_stage_registry(SHIPPED)
    machine = ChainMachine(registry.current, registry=registry)
    chain = make_chain()
    machine.start(chain)
    started = [item for item in chain.events if item.kind == "chain.started"]
    assert started, "起链事件要留下来"
    assert started[0].detail.get("config_version") == "stages-2026.12.03-1"
    assert started[0].detail.get("config_effective_from")


def test_unknown_snapshot_version_falls_back_to_the_current_version():
    """归档被删、快照版本找不到时退回当前版本，不假装还是老口径。"""
    registry = load_stage_registry(SHIPPED)
    machine = ChainMachine(registry.current, registry=registry)
    chain = make_chain()
    chain.fields["config_version"] = "stages-1970.01.01-0"
    assert machine.config_for(chain).version == registry.current.version


def test_registry_diff_lists_added_and_removed_stages(tmp_path):
    """增减比对：增的标院内配置，减的带理由与审批人。"""
    shipped_stages = [dict(item) for item in shipped_raw()["stages"]]
    stages = reindex(shipped_stages[:1] + [_hospital_stage()] + shipped_stages[1:])
    trimmed = reindex(
        [dict(item) for item in stages if item["stage"] != "临床用血审核"]
    )
    path = write_config(
        tmp_path,
        version="stages-2026.12.03-2",
        stages=trimmed,
        removed_stages=[
            {
                "stage": "临床用血审核",
                "reason": "本院把归档并入月度质控抽查",
                "approved_by": "医务科 K-07",
            }
        ],
    )
    registry = load_stage_registry(path, baseline_path=BASELINE)
    diff = registry.diff()
    assert [spec.stage for spec in diff.added] == ["血液辐照回输确认"]
    assert diff.added[0].origin == "hospital-local"
    assert diff.added[0].basis_status == "pending"
    assert [item.stage for item in diff.removed] == ["临床用血审核"]
    assert diff.removed[0].approved_by == "医务科 K-07"
    assert diff.base_version == "stages-baseline-2018-08"
    assert diff.target_version == "stages-2026.12.03-2"


def test_registry_exposes_its_version_table():
    """注册表要能说清「现在生效的是哪一版、有哪些历史版本」。"""
    registry = load_stage_registry(SHIPPED)
    payload = registry.to_dict()
    assert payload["current_version"] == "stages-2026.12.03-1"
    assert payload["versions"] == ["stages-2026.12.03-1"]
    assert payload["baseline_version"] == "stages-baseline-2018-08"
    assert registry.by_version("stages-2026.12.03-1") is not None
    assert registry.by_version("stages-1970.01.01-0") is None


# ---------------------------------------------------------------------------
# 五、运维通道：CLI 查得到，接口查得到
# ---------------------------------------------------------------------------


def test_cli_stage_config_prints_current_version_and_changes(tmp_path, capsys):
    """信息科要能一条命令问出「现在用的是哪一版、院里增减了什么」。"""
    from blood_audit.cli import main

    exit_code = main(["stage-config", "--out-dir", str(tmp_path)])
    assert exit_code == 0
    out = capsys.readouterr().out
    assert "stages-2026.12.03-1" in out
    assert "stages-baseline-2018-08" in out
    assert "本院未增减环节" in out
    payload = json.loads((tmp_path / "stage-config.json").read_text(encoding="utf-8"))
    assert payload["stage_count"] == 9
    assert payload["versions"] == ["stages-2026.12.03-1"]


def test_cli_stage_config_reports_an_invalid_config(tmp_path, capsys):
    """非法配置要让 CLI 报明确原因并返回非零退出码，不静默按默认值跑。"""
    from blood_audit.cli import main

    raw = shipped_raw()
    raw["stages"][3]["deadline_minutes"] = -5
    path = tmp_path / "stages.yaml"
    path.write_text(
        yaml.safe_dump(raw, allow_unicode=True, sort_keys=False), encoding="utf-8"
    )
    exit_code = main(["stage-config", "--config", str(path), "--out-dir", str(tmp_path)])
    assert exit_code == 2
    assert "时限必须是正整数分钟" in capsys.readouterr().err


def test_api_exposes_the_config_version_registry():
    """受理台接口要能报出当前版本、归档版本与增减比对。"""
    from fastapi.testclient import TestClient

    from blood_audit.serve import build_app

    with TestClient(build_app()) as client:
        payload = client.get("/api/stages").json()
    assert payload["version"] == "stages-2026.12.03-1"
    assert payload["registry"]["current_version"] == "stages-2026.12.03-1"
    assert payload["registry"]["baseline_version"] == "stages-baseline-2018-08"
    assert payload["diff"]["added"] == []
    assert len(payload["stages"]) == 9
