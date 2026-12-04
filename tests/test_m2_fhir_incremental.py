"""M2 正式接口的增量拉取：游标续传 · 资源幂等 · 回执语义 · 部分成功。

正式接口不是「一次拉全量」。这一层要证明四件事：

* **续传不丢不重** —— 翻两页、拉一半重启、再拉一次：所有资源都到，且每条
  只在链上落一个节点；
* **幂等** —— 同一资源 id 重复拉取不产生第二条链上节点（台账 + 唯一索引），
  重复事实留痕（计数 + 事件）；
* **回执语义** —— 服务器回 409「袋已被占用」判为**重复发血**并留痕；回 404
  「资源被撤」在链上标「资源缺失」。两条都**不当作普通错误吞掉**；
* **部分成功** —— 一批里几条失败，已成功的照常入库，失败的落失败清单可重放，
  **不整批回滚**。

替身与生产走**同一个协议**（:class:`~blood_audit.ingest.fhir_adapter.HttpTransport`），
行为可对照。
"""

from __future__ import annotations

from urllib.parse import parse_qs, urlparse

import httpx

from blood_audit.ingest.fhir_adapter import FhirAdapter, FhirConfig, HttpResponse
from blood_audit.ingest.fhir_incremental import (
    STATUS_DUPLICATE,
    STATUS_DUPLICATE_DISPENSE,
    STATUS_RESOURCE_MISSING,
    IncrementalFhirClient,
    canonical_timestamp,
)
from blood_audit.stream.store import StreamStore

BASE_URL = "http://fhir.local"
EXT = "http://blood-audit.local/fhir/StructureDefinition/"


# ---------------------------------------------------------------------------
# 测试替身（与生产走同一个协议）
# ---------------------------------------------------------------------------


class FakeFhirTransport:
    """FHIR 出站替身。

    * ``pages`` —— ``(资源类型, 游标) -> [第 1 页, 第 2 页, …]``：翻页与游标
      续传都靠它；
    * ``reads`` —— ``"类型/id" -> HTTP 状态``：单资源读取的回执（404 / 409）；
    * ``search_errors`` —— ``资源类型 -> 异常``：整类拉取失败（超时等）。
    """

    def __init__(self) -> None:
        self.pages: dict[tuple[str, str], list[list[dict]]] = {}
        self.reads: dict[str, int] = {}
        self.read_payloads: dict[str, dict] = {}
        self.search_errors: dict[str, Exception] = {}
        self.calls: list[tuple[str, dict]] = []
        #: 每个资源类型最近一次查询用的游标（``next`` 链接不带参数，靠它续上）
        self._last_cursor: dict[str, str] = {}

    def get(self, url, *, params=None, headers=None, timeout=10.0):
        self.calls.append((url, dict(params or {})))
        parsed = urlparse(url)
        query = parse_qs(parsed.query)
        parts = [part for part in parsed.path.strip("/").split("/") if part]
        if len(parts) >= 2:
            resource_type, resource_id = parts[-2], parts[-1]
            key = f"{resource_type}/{resource_id}"
            status = self.reads.get(key, 200)
            payload = self.read_payloads.get(
                key, {"resourceType": resource_type, "id": resource_id}
            )
            return HttpResponse(status_code=status, payload=payload, text="")

        resource_type = parts[-1]
        error = self.search_errors.get(resource_type)
        if error is not None:
            raise error

        if "page" in query:
            # ``next`` 链接不带查询参数：沿用这个资源类型最近一次的游标上下文
            index = int(query["page"][0]) - 1
            cursor = self._last_cursor.get(resource_type, "")
        else:
            cursor = str((params or {}).get("_lastUpdated", ""))
            self._last_cursor[resource_type] = cursor
            index = 0
        pages = self.pages.get((resource_type, cursor))
        if pages is None:
            return HttpResponse(
                status_code=200,
                payload={
                    "resourceType": "Bundle",
                    "entry": [],
                    "link": [],
                },
                text="",
            )
        page = pages[index] if 0 <= index < len(pages) else []
        bundle: dict = {
            "resourceType": "Bundle",
            "entry": [{"resource": item} for item in page],
        }
        if index + 1 < len(pages):
            bundle["link"] = [
                {
                    "relation": "next",
                    "url": f"{BASE_URL}/{resource_type}?page={index + 2}",
                }
            ]
        return HttpResponse(status_code=200, payload=bundle, text="")

    def search_params(self, resource_type: str) -> list[dict]:
        """这个资源类型被查过几次，每次带了什么参数。"""
        return [
            params
            for url, params in self.calls
            if urlparse(url).path.strip("/").endswith(resource_type)
            and not urlparse(url).path.strip("/").count("/")
        ]


# ---------------------------------------------------------------------------
# 样例资源
# ---------------------------------------------------------------------------


def _service_request(request_id: str, request_no: str, dept: str, at: str) -> dict:
    return {
        "resourceType": "ServiceRequest",
        "id": request_id,
        "identifier": [
            {"system": "http://blood-audit.local/request-no", "value": request_no}
        ],
        "status": "active",
        "priority": {"text": "常规"},
        "authoredOn": at,
        "requester": {"display": dept},
        "meta": {"lastUpdated": at},
        "extension": [
            {"url": f"{EXT}requesting-dept", "valueString": dept},
            {"url": f"{EXT}emergency", "valueBoolean": False},
        ],
    }


def _bag(bag_id: str, bag_no: str, request_id: str, at: str) -> dict:
    return {
        "resourceType": "BiologicallyDerivedProduct",
        "id": bag_id,
        "identifier": [
            {"system": "http://blood-audit.local/bag-no", "value": bag_no}
        ],
        "productCode": {"text": "E-1234-5678-9012"},
        "property": [
            {"code": {"text": "ABO"}, "valueCodeableConcept": {"text": "A"}},
            {"code": {"text": "RhD"}, "valueCodeableConcept": {"text": "Positive"}},
        ],
        "collection": {"quantity": {"value": 400, "unit": "mL"}},
        "basedOn": [{"reference": f"ServiceRequest/{request_id}"}],
        "meta": {"lastUpdated": at},
        "extension": [
            {"url": f"{EXT}bag-no", "valueString": bag_no},
            {"url": f"{EXT}crossmatch-result", "valueString": "相合"},
        ],
    }


def _dispense(dispense_id: str, bag_no: str, request_id: str, at: str) -> dict:
    return {
        "resourceType": "BiologicallyDerivedProductDispense",
        "id": dispense_id,
        "identifier": [
            {"system": "http://blood-audit.local/issue-no", "value": dispense_id}
        ],
        "product": [{"reference": "BiologicallyDerivedProduct/bdp-0101"}],
        "basedOn": [{"reference": f"ServiceRequest/{request_id}"}],
        "whenHandedOver": at,
        "performer": [{"actor": {"display": "S-0102"}}],
        "meta": {"lastUpdated": at},
        "extension": [{"url": f"{EXT}bag-no", "valueString": bag_no}],
    }


def _procedure(procedure_id: str, bag_no: str, request_id: str, at: str) -> dict:
    return {
        "resourceType": "Procedure",
        "id": procedure_id,
        "status": "completed",
        "basedOn": [{"reference": f"ServiceRequest/{request_id}"}],
        "performedPeriod": {"start": at, "end": at},
        "meta": {"lastUpdated": at},
        "extension": [
            {"url": f"{EXT}bag-no", "valueString": bag_no},
            {"url": f"{EXT}consent-signed-at", "valueDateTime": at},
            {"url": f"{EXT}consent-signed-by", "valueString": "S-0431"},
            {"url": f"{EXT}post-management-at", "valueDateTime": at},
            {"url": f"{EXT}post-management-by", "valueString": "N-0233"},
        ],
    }


def _client(
    transport: FakeFhirTransport,
    store: StreamStore,
    *,
    max_pages: int = 20,
    revalidate_types: tuple[str, ...] = ("BiologicallyDerivedProductDispense",),
) -> IncrementalFhirClient:
    adapter = FhirAdapter(
        FhirConfig(
            base_url=BASE_URL, token="test-token", max_pages=max_pages
        ),
        transport,
    )
    return IncrementalFhirClient(
        adapter, store, revalidate_types=revalidate_types
    )


def _store(tmp_path) -> StreamStore:
    return StreamStore(url=f"sqlite:///{tmp_path}/incremental.db")


# ---------------------------------------------------------------------------
# 游标续传
# ---------------------------------------------------------------------------


def test_two_pages_are_pulled_and_cursor_advances(tmp_path):
    """两页拉完：两页的资源都入库，游标停在最后一条上。"""
    transport = FakeFhirTransport()
    transport.pages[("ServiceRequest", "")] = [
        [_service_request("req-1", "BL-2026-0201", "血液内科", "2026-01-05 07:50")],
        [_service_request("req-2", "BL-2026-0202", "普外科", "2026-01-06 08:00")],
    ]
    store = _store(tmp_path)
    client = _client(transport, store)

    result = client.pull(["ServiceRequest"])

    assert result.pages == 2
    assert result.ingested == 2
    assert result.failed == []
    assert result.cursors_before["ServiceRequest"] == ""
    assert result.cursors_after["ServiceRequest"] == "2026-01-06 08:00"
    assert result.affected_bags == []  # 申请单本身不知道袋号，等血袋来归袋


def test_restart_resumes_from_cursor_without_losing_or_repeating(tmp_path):
    """拉到一半重启：新进程从上次游标接着拉，资源不丢也不重。"""
    transport = FakeFhirTransport()
    transport.pages[("ServiceRequest", "")] = [
        [_service_request("req-1", "BL-2026-0201", "血液内科", "2026-01-05 07:50")],
        [_service_request("req-2", "BL-2026-0202", "普外科", "2026-01-06 08:00")],
    ]

    store = _store(tmp_path)
    first = _client(transport, store, max_pages=1)
    # 第一页拉完就「进程崩了」——只落第一页，后面的没拉
    crashed = first.pull(["ServiceRequest"])
    assert crashed.ingested == 1
    assert crashed.cursors_after["ServiceRequest"] == "2026-01-05 07:50"

    # 重启：同一个库、新的客户端实例。边界用 ge → 边界那条（req-1）会被重取一次
    transport.pages.clear()
    transport.pages[("ServiceRequest", "ge2026-01-05 07:50")] = [
        [
            _service_request("req-1", "BL-2026-0201", "血液内科", "2026-01-05 07:50"),
            _service_request("req-2", "BL-2026-0202", "普外科", "2026-01-06 08:00"),
        ],
        [_service_request("req-3", "BL-2026-0203", "骨科", "2026-01-07 07:30")],
    ]
    second = _client(transport, store)
    resumed = second.pull(["ServiceRequest"])

    assert resumed.cursors_before["ServiceRequest"] == "2026-01-05 07:50"
    # req-1 重取到（游标边界用 ge）→ 幂等命中，不产生第二条节点；req-2/req-3 是新的
    assert resumed.ingested == 2
    assert resumed.duplicates == 1
    assert resumed.failed == []
    # 台账里三条资源各一行，不多不少
    assert second.ledger.get_row("ServiceRequest/req-3") is not None
    assert second.ledger.get_row("ServiceRequest/req-2") is not None
    assert second.ledger.get_row("ServiceRequest/req-1") is not None
    assert second.ledger.get_row("ServiceRequest/req-1").ingest_count == 2
    assert second.ledger.get_row("ServiceRequest/req-2").ingest_count == 1


def test_cursor_uses_ge_boundary_so_same_timestamp_is_not_skipped(tmp_path):
    """边界用 ge：同一时间戳上的资源会被重取一次（台账挡住重复），不漏。"""
    transport = FakeFhirTransport()
    transport.pages[("ServiceRequest", "")] = [
        [_service_request("req-1", "BL-2026-0201", "血液内科", "2026-01-05 07:50")],
    ]
    store = _store(tmp_path)
    client = _client(transport, store)
    client.pull(["ServiceRequest"])

    second = _client(transport, store)
    second.pull(["ServiceRequest"])
    used = transport.search_params("ServiceRequest")
    assert used[0].get("_lastUpdated", "") == ""
    assert used[1]["_lastUpdated"] == "ge2026-01-05 07:50"


# ---------------------------------------------------------------------------
# 资源幂等
# ---------------------------------------------------------------------------


def test_same_resource_twice_makes_no_second_node(tmp_path):
    """同一资源 id 重复拉取：链上不产生第二条节点，重复事实留痕。"""
    transport = FakeFhirTransport()
    bag = _bag("bdp-1", "BT-2026-0301", "req-1", "2026-01-05 07:50")
    transport.pages[("BiologicallyDerivedProduct", "")] = [[bag]]
    # 边界用 ge：第二次拉取时服务器把边界那条又给了一遍
    transport.pages[("BiologicallyDerivedProduct", "ge2026-01-05 07:50")] = [[bag]]
    store = _store(tmp_path)

    client = _client(transport, store)
    first = client.pull(["BiologicallyDerivedProduct"])
    assert first.ingested == 1

    second = _client(transport, store)
    again = second.pull(["BiologicallyDerivedProduct"])
    assert again.ingested == 0
    assert again.duplicates == 1
    assert again.outcomes[0].status == STATUS_DUPLICATE

    # 台账：一行，ingest_count 记到 2
    row = second.ledger.get_row("BiologicallyDerivedProduct/bdp-1")
    assert row is not None
    assert row.ingest_count == 2
    assert row.bag_no == "BT-2026-0301"

    # 链上：一条袋链、袋号唯一
    snapshot = store.get_chain("BT-2026-0301")
    assert snapshot is not None
    assert snapshot.bag_no == "BT-2026-0301"

    # 重复事实进了事件链，不是被吞掉
    kinds = [event.kind for event in store.events_after(0)]
    assert "ingest.duplicate_resource" in kinds


# ---------------------------------------------------------------------------
# 回执语义：409 / 404
# ---------------------------------------------------------------------------


def test_conflict_409_is_judged_duplicate_dispense_and_traced(tmp_path):
    """409「袋已被占用」→ 判为重复发血并留痕，不当作普通错误吞掉。"""
    transport = FakeFhirTransport()
    bag = _bag("bdp-1", "BT-2026-0301", "req-1", "2026-01-05 07:50")
    dispense = _dispense("disp-1", "BT-2026-0301", "req-1", "2026-01-05 09:10")
    transport.pages[("BiologicallyDerivedProduct", "")] = [[bag]]
    transport.pages[("BiologicallyDerivedProductDispense", "")] = [[dispense]]
    transport.reads["BiologicallyDerivedProductDispense/disp-1"] = 409

    store = _store(tmp_path)
    client = _client(transport, store)
    client.pull(["BiologicallyDerivedProduct"])
    result = client.pull(["BiologicallyDerivedProductDispense"])

    assert result.duplicate_dispenses == 1
    outcome = result.outcomes[0]
    assert outcome.status == STATUS_DUPLICATE_DISPENSE
    assert outcome.code == "E_DUPLICATE_DISPENSE"
    assert outcome.bag_no == "BT-2026-0301"
    # 不是普通失败：没有进失败清单
    assert result.failed == []

    # 留痕：事件链里有一条重复发血
    events = store.events_after(0)
    conflicts = [e for e in events if e.kind == "ingest.duplicate_dispense"]
    assert len(conflicts) == 1
    assert conflicts[0].detail["status_code"] == 409
    assert conflicts[0].detail["event_no"] == "disp-1"

    # 链上带着这条问题（审核岗在详情里看得到）
    snapshot = store.get_chain("BT-2026-0301")
    assert snapshot is not None
    payload = snapshot.payload
    codes = [issue["code"] for issue in payload.get("issues", [])]
    assert "E_DUPLICATE_DISPENSE" in codes


def test_not_found_404_marks_resource_missing_on_chain(tmp_path):
    """404「资源被撤」→ 链上标「资源缺失」，不静默丢弃。"""
    transport = FakeFhirTransport()
    bag = _bag("bdp-1", "BT-2026-0301", "req-1", "2026-01-05 07:50")
    dispense = _dispense("disp-1", "BT-2026-0301", "req-1", "2026-01-05 09:10")
    transport.pages[("BiologicallyDerivedProduct", "")] = [[bag]]
    transport.pages[("BiologicallyDerivedProductDispense", "")] = [[dispense]]
    transport.reads["BiologicallyDerivedProductDispense/disp-1"] = 404

    store = _store(tmp_path)
    client = _client(transport, store)
    client.pull(["BiologicallyDerivedProduct"])
    result = client.pull(["BiologicallyDerivedProductDispense"])

    assert result.missing == 1
    assert result.outcomes[0].status == STATUS_RESOURCE_MISSING
    assert result.outcomes[0].code == "E_FHIR_NOT_FOUND"
    assert result.failed == []

    events = store.events_after(0)
    missing = [e for e in events if e.kind == "ingest.resource_missing"]
    assert len(missing) == 1
    assert missing[0].detail["status_code"] == 404

    snapshot = store.get_chain("BT-2026-0301")
    assert snapshot is not None
    codes = [issue["code"] for issue in snapshot.payload.get("issues", [])]
    assert "E_FHIR_NOT_FOUND" in codes


def test_second_dispense_for_same_bag_is_rejected_by_m4_unique_key(tmp_path):
    """同袋第二条发血 → 复用 M4 的唯一键，判 E_DUPLICATE_DISPENSE。"""
    transport = FakeFhirTransport()
    bag = _bag("bdp-1", "BT-2026-0301", "req-1", "2026-01-05 07:50")
    first_dispense = _dispense("disp-1", "BT-2026-0301", "req-1", "2026-01-05 09:10")
    second_dispense = _dispense("disp-2", "BT-2026-0301", "req-1", "2026-01-05 09:40")
    transport.pages[("BiologicallyDerivedProduct", "")] = [[bag]]
    transport.pages[("BiologicallyDerivedProductDispense", "")] = [
        [first_dispense, second_dispense]
    ]

    store = _store(tmp_path)
    client = _client(transport, store)
    client.pull(["BiologicallyDerivedProduct"])
    result = client.pull(["BiologicallyDerivedProductDispense"])

    assert result.duplicate_dispenses == 1
    events = store.events_after(0)
    conflicts = [e for e in events if e.kind == "ingest.duplicate_dispense"]
    assert len(conflicts) == 1
    assert conflicts[0].detail["existing_event_nos"] == ["disp-1"]

    snapshot = store.get_chain("BT-2026-0301")
    assert snapshot is not None
    codes = [issue["code"] for issue in snapshot.payload.get("issues", [])]
    assert "E_DUPLICATE_DISPENSE" in codes


# ---------------------------------------------------------------------------
# 部分成功与重放
# ---------------------------------------------------------------------------


def test_partial_failure_keeps_successes_and_blocks_cursor(tmp_path):
    """一批里一条超时：成功的照常入库，游标停在失败那条前面，失败落清单。"""
    transport = FakeFhirTransport()
    transport.pages[("ServiceRequest", "")] = [
        [
            _service_request("req-1", "BL-2026-0201", "血液内科", "2026-01-05 07:50"),
            _service_request("req-2", "BL-2026-0202", "普外科", "2026-01-06 08:00"),
        ]
    ]
    transport.search_errors["ServiceRequest"] = httpx.TimeoutException("超时")

    store = _store(tmp_path)
    client = _client(transport, store)
    result = client.pull(["ServiceRequest"])

    # 整类拉取失败：游标不动（下一轮整类重拉），失败落清单
    assert result.failed
    assert result.failed[0].code == "E_FHIR_TIMEOUT"
    assert result.failed[0].replayable is True
    assert result.cursors_after["ServiceRequest"] == ""
    pending = client.ledger.pending_failures()
    assert len(pending) == 1
    assert pending[0].code == "E_FHIR_TIMEOUT"


def test_one_resource_failing_does_not_roll_back_the_batch(tmp_path):
    """同批里一条失败：已成功的入库不回滚，游标不越过失败那条。"""
    transport = FakeFhirTransport()
    transport.pages[("BiologicallyDerivedProduct", "")] = [
        [_bag("bdp-1", "BT-2026-0301", "req-1", "2026-01-05 07:50")]
    ]
    transport.pages[("BiologicallyDerivedProductDispense", "")] = [
        [
            _dispense("disp-1", "BT-2026-0301", "req-1", "2026-01-05 09:10"),
            _dispense("disp-2", "BT-2026-0301", "req-1", "2026-01-06 09:10"),
        ]
    ]
    # 第二条的单资源读取回 500 → 这一条失败
    transport.reads["BiologicallyDerivedProductDispense/disp-2"] = 500

    store = _store(tmp_path)
    client = _client(transport, store)
    client.pull(["BiologicallyDerivedProduct"])
    result = client.pull(["BiologicallyDerivedProductDispense"])

    assert result.ingested == 1
    assert len(result.failed) == 1
    assert result.failed[0].resource_id == "disp-2"
    assert result.failed[0].replayable is True
    # 游标停在第一条（失败那条之前），不越过去
    assert (
        result.cursors_after["BiologicallyDerivedProductDispense"]
        == "2026-01-05 09:10"
    )
    # 已成功的那条确实入库了
    assert client.ledger.get_row("BiologicallyDerivedProductDispense/disp-1") is not None
    assert client.ledger.get_row("BiologicallyDerivedProductDispense/disp-2") is None
    assert store.get_chain("BT-2026-0301") is not None


def test_failed_resource_can_be_replayed(tmp_path):
    """重放：只重拉失败的那条，成功后从失败清单里划掉。"""
    transport = FakeFhirTransport()
    transport.pages[("BiologicallyDerivedProduct", "")] = [
        [_bag("bdp-1", "BT-2026-0301", "req-1", "2026-01-05 07:50")]
    ]
    transport.pages[("BiologicallyDerivedProductDispense", "")] = [
        [
            _dispense("disp-1", "BT-2026-0301", "req-1", "2026-01-05 09:10"),
            _dispense("disp-2", "BT-2026-0301", "req-1", "2026-01-06 09:10"),
        ]
    ]
    transport.reads["BiologicallyDerivedProductDispense/disp-2"] = 500

    store = _store(tmp_path)
    client = _client(transport, store)
    client.pull(["BiologicallyDerivedProduct"])
    client.pull(["BiologicallyDerivedProductDispense"])
    assert len(client.ledger.pending_failures()) == 1

    # 服务器恢复了：单资源读取回 200
    transport.reads["BiologicallyDerivedProductDispense/disp-2"] = 200
    transport.read_payloads["BiologicallyDerivedProductDispense/disp-2"] = _dispense(
        "disp-2", "BT-2026-0301", "req-1", "2026-01-06 09:10"
    )
    replayed = client.replay_failures()

    assert replayed.failed == []
    assert replayed.ingested == 1
    assert client.ledger.pending_failures() == []
    assert client.ledger.get_row("BiologicallyDerivedProductDispense/disp-2") is not None


# ---------------------------------------------------------------------------
# 袋链重建与脱敏
# ---------------------------------------------------------------------------


def test_rebuilt_chain_carries_bag_fields_and_patient_ref(tmp_path):
    """增量拉到的资源重建成一条袋链：血型、容量、脱敏标识都在。"""
    transport = FakeFhirTransport()
    request = _service_request("req-1", "BL-2026-0201", "血液内科", "2026-01-05 07:50")
    request["subject"] = {
        "reference": "Patient/pat-1",
        "identifier": [
            {"system": "http://blood-audit.local/住院号", "value": "ZY202601000123"}
        ],
        "display": "张三",
    }
    request["extension"].append(
        {"url": f"{EXT}admission-no", "valueString": "ZY202601000123"}
    )
    request["extension"].append(
        {"url": f"{EXT}patient-name", "valueString": "张三"}
    )
    transport.pages[("ServiceRequest", "")] = [[request]]
    transport.pages[("BiologicallyDerivedProduct", "")] = [
        [_bag("bdp-1", "BT-2026-0301", "req-1", "2026-01-05 07:50")]
    ]
    transport.pages[("Procedure", "")] = [
        [_procedure("proc-1", "BT-2026-0301", "req-1", "2026-01-05 10:20")]
    ]

    store = _store(tmp_path)
    client = _client(transport, store)
    client.pull(["ServiceRequest"])
    client.pull(["BiologicallyDerivedProduct"])
    client.pull(["Procedure"])

    snapshot = store.get_chain("BT-2026-0301")
    assert snapshot is not None
    assert snapshot.request_no == "BL-2026-0201"
    assert snapshot.requesting_dept == "血液内科"
    assert snapshot.patient_ref.startswith("0123-")
    payload = snapshot.payload
    assert payload["stages_view"]["bag"]["abo"] == "A"
    assert payload["stages_view"]["bag"]["collection_volume"] == 400
    # 患者姓名与住院号不落明细
    assert "住院号" not in str(payload)
    assert "张三" not in str(payload)
    # 台账里也不落：扩展里的住院号与姓名登记进脱敏器后即丢弃
    row = client.ledger.get_row("ServiceRequest/req-1")
    assert row is not None
    assert "ZY202601000123" not in row.fields_json
    assert "张三" not in row.fields_json
    assert "patient_ref" in row.fields_json


def test_unbagged_resource_is_kept_for_human_adjudication(tmp_path):
    """归不到袋次的资源不丢：挂起等人裁定。"""
    transport = FakeFhirTransport()
    orphan = {
        "resourceType": "Procedure",
        "id": "proc-x",
        "status": "completed",
        "meta": {"lastUpdated": "2026-01-05 10:20"},
    }
    transport.pages[("Procedure", "")] = [[orphan]]

    store = _store(tmp_path)
    client = _client(transport, store)
    result = client.pull(["Procedure"])

    assert result.unbagged == 1
    assert result.outcomes[0].code == "E_FHIR_UNBAGGED"
    kinds = [event.kind for event in store.events_after(0)]
    assert "ingest.resource" in kinds


def test_canonical_timestamp_folds_fhir_iso_with_offset():
    """FHIR 的带时区 ISO 时间折成项目口径的墙上时间。"""
    assert canonical_timestamp("2026-01-05T09:10:00+08:00") == "2026-01-05 09:10:00"
    assert canonical_timestamp("2026-01-05T09:10:00Z") == "2026-01-05 09:10:00"
    assert canonical_timestamp("2026-01-05 09:10") == "2026-01-05 09:10:00"
    assert canonical_timestamp("2026/1/3") == "2026/1/3"  # 折不了就原样留着
