"""① 正式接口适配器：院内 FHIR R5 服务器。

这是本产品最正规的一条取数路——院内 FHIR 服务器把用血申请、血袋、发血、输血
执行、输中观察、不良反应都发成标准资源，我们按 **FHIR R5** 的六类资源读：

============================  ==========================================
资源                          对应环节
============================  ==========================================
``ServiceRequest``            用血申请（含急救标志与适应证码）
``BiologicallyDerivedProduct``  血袋（ISBT 128 编码 / ABO / RhD / 容量）
``BiologicallyDerivedProductDispense``  配血发血（**发血时间是口径仲裁的分界**）
``Procedure``                 临床输血执行（起止时间与执行人）
``Observation``               输中观察
``AdverseEvent``              输血不良反应
============================  ==========================================

**资源怎么归到一袋血**：先找本院扩展里的 ``bag-no``；找不到就顺着
``basedOn`` / ``partOf`` 引用回申请单或血袋。归不上的资源不丢，记一条
``E_FHIR_UNBAGGED`` 挂起等人裁定。

**失败必须可读**：401 / 403 / 404 / 409 / 超时 / 连不上，各有固定错误码，
错误里带**目标类型名 + 值回显**（沿用源产品统一报文编解码层的口径），现场
拿到的是「该找谁、缺什么」，不是一句「导入失败」。

**凭据**从环境变量读（``FHIR_BASE_URL`` / ``FHIR_CLIENT_TOKEN``），源码里不留
硬编码。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Protocol, Sequence

from ..errors import IngestError
from ..models import BagChain, ChainIssue
from .fieldcheck import SourceLayout
from .fieldmap import active_alias_map, record_alias_fold
from .normalize import (
    FHIR_EXTENSION_FIELDS,
    _extension_value,
    merge_flat,
    normalize_adverse_event,
    normalize_bdp,
    normalize_dispense,
    normalize_observation,
    normalize_procedure,
    normalize_service_request,
    recognize_product_code,
)

__all__ = [
    "FhirAdapter",
    "FhirConfig",
    "HttpResponse",
    "HttpTransport",
    "HttpxTransport",
    "MERGE_ORDER",
    "RESOURCE_TYPES",
    "build_chains_from_resources",
    "covered_fields_for",
    "normalizer_for",
    "own_bag_no",
    "referenced_keys",
    "resource_key",
    "source_layout",
    "subject_admission_no",
]

#: 本产品要读的六类资源（按业务顺序：申请 → 血袋 → 发血 → 输血 → 观察 → 不良反应）
RESOURCE_TYPES: tuple[str, ...] = (
    "ServiceRequest",
    "BiologicallyDerivedProduct",
    "BiologicallyDerivedProductDispense",
    "Procedure",
    "Observation",
    "AdverseEvent",
)

#: 各资源类型对应的规范化函数
_NORMALIZERS = {
    "ServiceRequest": normalize_service_request,
    "BiologicallyDerivedProduct": normalize_bdp,
    "BiologicallyDerivedProductDispense": normalize_dispense,
    "Procedure": normalize_procedure,
    "Observation": normalize_observation,
    "AdverseEvent": normalize_adverse_event,
}

#: 归到一袋血时，资源在链上的合并顺序（先到的优先，见 :func:`merge_flat`）
_MERGE_ORDER: tuple[str, ...] = (
    "ServiceRequest",
    "BiologicallyDerivedProduct",
    "BiologicallyDerivedProductDispense",
    "Procedure",
    "AdverseEvent",
)

#: 同一份顺序的公开名（增量拉取层按同一顺序重建袋链）
MERGE_ORDER: tuple[str, ...] = _MERGE_ORDER

#: FHIR 服务器可能返回的 HTTP 状态 → 固定错误码
_STATUS_ERROR_CODES: dict[int, str] = {
    401: "E_FHIR_UNAUTHORIZED",
    403: "E_FHIR_FORBIDDEN",
    404: "E_FHIR_NOT_FOUND",
    409: "E_FHIR_CONFLICT",
}

#: 每类资源能作证的规范字段（判定内核据此判「缺项」）。
#:
#: 服务端没给某一类资源 = 那一环不由 FHIR 作证，判定内核不去挑它的毛病
#: ——FHIR 上没挂 PatientConsent 与「同意栏在但没签」是两回事。
_RESOURCE_COVERED_FIELDS: dict[str, frozenset[str]] = {
    "ServiceRequest": frozenset(
        {
            "request_no",
            "requesting_dept",
            "priority",
            "reason_code",
            "emergency",
            "request_at",
            "consent_signed_at",
            "consent_signed_by",
            "indication_approved_by",
            "indication_approved_at",
            "voided_at",
            "voided_by",
            "void_reason",
            "duplicate_request_no",
        }
    ),
    "BiologicallyDerivedProduct": frozenset(
        {"bag_no", "product_code", "abo", "rhd", "volume_ml"}
    ),
    "BiologicallyDerivedProductDispense": frozenset(
        {"crossmatch_result", "issued_at", "issued_by"}
    ),
    "Procedure": frozenset(
        {"procedure_started_at", "procedure_ended_at", "procedure_performed_by"}
    ),
    "Observation": frozenset(
        {"observation_item", "observation_value", "observation_at", "recorder"}
    ),
    "AdverseEvent": frozenset(
        {
            "adverse_event_at",
            "adverse_event_by",
            "adverse_event_reaction",
            "adverse_event_measures",
            "adverse_event_outcome",
        }
    ),
}


def _covered_fields(by_type: Mapping[str, list[Mapping[str, Any]]]) -> frozenset[str]:
    """这条链上出现过的资源类型，能作证哪些规范字段。"""
    names: set[str] = set()
    for resource_type, items in by_type.items():
        if not items:
            continue
        names |= _RESOURCE_COVERED_FIELDS.get(resource_type, frozenset())
    return frozenset(names)


def source_layout(resources: Sequence[Mapping[str, Any]]) -> SourceLayout:
    """这个 Bundle 的**来源版图**：带了哪些资源、每个字段来自哪个资源、单位写没写。

    血袋容量的单位看 ``collection.quantity``——FHIR 里 Quantity 带不带
    ``unit`` / ``code`` 是院内 profile 说了算的；不写，字段级校验会报
    「单位缺失」，因为 200 到底是 ml 还是别的，看资源本身看不出来。
    """
    by_type: dict[str, list[Mapping[str, Any]]] = {}
    for resource in resources:
        by_type.setdefault(str(resource.get("resourceType") or ""), []).append(
            resource
        )

    present: set[str] = set()
    coordinates: dict[str, str] = {}
    units: dict[str, str] = {}
    for resource_type, items in by_type.items():
        normalizer = _NORMALIZERS.get(resource_type)
        for resource in items:
            resource_id = str(resource.get("id") or "")
            anchor = (
                f"FHIR {resource_type}/{resource_id}"
                if resource_id
                else f"FHIR {resource_type}"
            )
            if normalizer is not None:
                for name in normalizer(resource):
                    coordinates.setdefault(name, anchor)
            if resource_type == "BiologicallyDerivedProduct":
                collection = resource.get("collection")
                quantity = (
                    collection.get("quantity")
                    if isinstance(collection, Mapping)
                    else None
                )
                if isinstance(quantity, Mapping):
                    unit = str(quantity.get("unit") or "").strip()
                    code = quantity.get("code")
                    if not unit and isinstance(code, Mapping):
                        unit = str(code.get("text") or code.get("code") or "").strip()
                    if unit:
                        units.setdefault("volume_ml", unit)
    present |= _covered_fields(by_type)
    return SourceLayout(
        kind="fhir",
        label="正式接口",
        present=frozenset(present),
        coordinates=coordinates,
        units=units,
    )


@dataclass(frozen=True)
class HttpResponse:
    """一次 HTTP 读取的结果（真实实现与测试替身共用这一个形态）。"""

    status_code: int
    payload: Any = None
    text: str = ""


class HttpTransport(Protocol):
    """出站 HTTP 读取。生产用 httpx，测试用替身——协议一致，行为可对照。"""

    def get(
        self,
        url: str,
        *,
        params: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float = 10.0,
    ) -> HttpResponse:
        ...


class HttpxTransport:
    """基于 httpx 的真实出站实现（凭据由调用方放进请求头）。"""

    def __init__(self, client: Any | None = None) -> None:
        self._client = client

    def get(
        self,
        url: str,
        *,
        params: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float = 10.0,
    ) -> HttpResponse:
        import httpx  # 局部导入：只有真正出站时才需要这个依赖

        if self._client is not None:
            response = self._client.get(url, params=params, headers=headers, timeout=timeout)
        else:
            with httpx.Client(timeout=timeout) as client:
                response = client.get(url, params=params, headers=headers, timeout=timeout)
        try:
            payload = response.json()
        except ValueError:
            payload = None
        return HttpResponse(
            status_code=response.status_code, payload=payload, text=response.text
        )


@dataclass(frozen=True)
class FhirConfig:
    """正式接口的连接配置。凭据从环境变量来，不落源码。"""

    base_url: str
    token: str = ""
    timeout: float = 10.0
    page_size: int = 200
    max_pages: int = 20

    def headers(self) -> dict[str, str]:
        headers = {"Accept": "application/fhir+json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        return headers


class FhirAdapter:
    """① 正式接口（FHIR R5）适配器。

    产出**统一袋链**：与只读视图、床旁投递表落下来的结构逐字段相等
    （conformance 测试在 ``tests/test_adapters.py``）。
    """

    kind = "fhir"

    def __init__(
        self,
        config: FhirConfig,
        transport: HttpTransport | None = None,
    ) -> None:
        self.config = config
        self.transport: HttpTransport = transport or HttpxTransport()

    # -- 出站读取 ---------------------------------------------------------

    def _url(self, resource_type: str) -> str:
        base = self.config.base_url.rstrip("/")
        return f"{base}/{resource_type}"

    def _request(self, url: str, params: Mapping[str, str] | None = None) -> Any:
        """发一次 GET，把 HTTP 状态与网络异常翻译成固定错误码。"""
        import httpx

        try:
            response = self.transport.get(
                url,
                params=params,
                headers=self.config.headers(),
                timeout=self.config.timeout,
            )
        except httpx.TimeoutException as exc:
            raise IngestError(
                f"FHIR 服务器超时（{self.config.timeout}s）：{url}",
                code="E_FHIR_TIMEOUT",
                field_path="http.get",
                value=str(url),
                expected=f"{self.config.timeout}s 内返回",
                target_type="fhir_server",
                source=url,
            ) from exc
        except httpx.ConnectError as exc:
            raise IngestError(
                f"FHIR 服务器连不上：{url}",
                code="E_FHIR_UNREACHABLE",
                field_path="http.get",
                value=str(url),
                expected="可连通的院内 FHIR 地址",
                target_type="fhir_server",
                source=url,
            ) from exc
        except httpx.HTTPError as exc:  # 其余传输层故障（DNS、TLS、连接重置）
            raise IngestError(
                f"FHIR 通道故障：{exc}",
                code="E_FHIR_UNREACHABLE",
                field_path="http.get",
                value=str(url),
                expected="可连通的院内 FHIR 地址",
                target_type="fhir_server",
                source=url,
            ) from exc

        status = response.status_code
        if status >= 400:
            code = _STATUS_ERROR_CODES.get(status)
            if code is None:
                code = "E_FHIR_SERVER_ERROR" if status >= 500 else "E_FHIR_UNREACHABLE"
            raise IngestError(
                f"FHIR 服务器返回 {status}",
                code=code,
                field_path="http.status",
                value=status,
                expected="2xx",
                target_type="fhir_server",
                source=url,
            )
        return response.payload

    def search(self, resource_type: str, params: Mapping[str, str] | None = None) -> list[dict]:
        """查一类资源，返回 Bundle 里的条目（跟随 ``next`` 分页）。"""
        return self.fetch_pages(resource_type, params)[0]

    def fetch_pages(
        self, resource_type: str, params: Mapping[str, str] | None = None
    ) -> tuple[list[dict], int]:
        """分页拉取一类资源，返回 ``(资源列表, 页数)``。

        增量拉取层要知道**这次翻了几页**——页数是「拉到了多少」的现场口径，
        排查「只拉到一页是不是被截断了」时要看它。

        **翻页时不再带查询参数**：``next`` 链接自带游标与页码，再叠一层参数
        反而会把链接里的查询串覆盖掉（httpx 收到 ``params`` 就以它为准），
        结果是同一页被反复拉，直到 ``max_pages`` 用完。宁可让链接怎么说就
        怎么走。
        """
        query: Mapping[str, str] | None = {"_count": str(self.config.page_size)}
        query = {**query, **(params or {})}
        url = self._url(resource_type)
        entries: list[dict] = []
        pages = 0
        for _ in range(self.config.max_pages):
            payload = self._request(url, query)
            if not isinstance(payload, Mapping):
                raise IngestError(
                    "FHIR 返回的不是 Bundle",
                    code="E_FHIR_MALFORMED",
                    field_path="http.body",
                    value=str(payload)[:200],
                    expected="FHIR Bundle JSON",
                    target_type=resource_type,
                    source=url,
                )
            pages += 1
            for entry in payload.get("entry") or []:
                if isinstance(entry, Mapping):
                    resource = entry.get("resource")
                    if isinstance(resource, Mapping):
                        entries.append(dict(resource))
            next_url = _next_link(payload)
            if not next_url:
                break
            url = next_url
            query = None
        return entries, pages

    def read_resource(self, resource_type: str, resource_id: str) -> HttpResponse:
        """**读单个资源**，状态码原样带回——**不**把 4xx/5xx 变成异常。

        增量的回执语义就落在这条路上：

        * ``404`` —— 资源已被撤回。链上标「资源缺失」，不静默丢弃；
        * ``409`` —— 袋已被占用。判为**重复发血**并留痕，转输血科人工裁定。

        这两种都是**服务器给出的确定答复**，不是传输故障，因此由调用方按
        状态码分别处理，而不是当成一次普通失败。传输层故障（超时、连不上）
        仍然抛 :class:`~blood_audit.errors.IngestError`，那条路才是「重试」。
        """
        import httpx  # 局部导入：只有真正出站时才需要这个依赖

        base = self.config.base_url.rstrip("/")
        url = f"{base}/{resource_type}/{resource_id}"
        try:
            return self.transport.get(
                url,
                headers=self.config.headers(),
                timeout=self.config.timeout,
            )
        except httpx.TimeoutException as exc:
            raise IngestError(
                f"FHIR 服务器超时（{self.config.timeout}s）：{url}",
                code="E_FHIR_TIMEOUT",
                field_path="http.get",
                value=str(url),
                expected=f"{self.config.timeout}s 内返回",
                target_type="fhir_server",
                source=url,
            ) from exc
        except httpx.HTTPError as exc:
            raise IngestError(
                f"FHIR 通道故障：{exc}",
                code="E_FHIR_UNREACHABLE",
                field_path="http.get",
                value=str(url),
                expected="可连通的院内 FHIR 地址",
                target_type="fhir_server",
                source=url,
            ) from exc

    def fetch(self) -> list[BagChain]:
        """取六类资源，归并成统一袋链。"""
        resources: list[dict] = []
        for resource_type in RESOURCE_TYPES:
            resources.extend(self.search(resource_type))
        return build_chains_from_resources(resources)

    def probe(self) -> bool:
        """探活：查一次申请资源。失败不抛异常，只回 False（哨兵据此标红）。"""
        try:
            self.search("ServiceRequest", {"_count": "1"})
        except IngestError:
            return False
        return True


def _next_link(payload: Mapping[str, Any]) -> str:
    """Bundle 的 ``next`` 分页链接。"""
    for link in payload.get("link") or []:
        if isinstance(link, Mapping) and link.get("relation") == "next":
            return str(link.get("url") or "")
    return ""


# ---------------------------------------------------------------------------
# 公开的归袋助手（增量拉取层按同一套口径归袋，不另写一份）
# ---------------------------------------------------------------------------


def resource_key(resource: Mapping[str, Any]) -> str:
    """资源的引用键（``类型/id``）。幂等台账的主键。"""
    return _resource_key(resource)


def own_bag_no(resource: Mapping[str, Any]) -> str:
    """资源自己声明的袋号（扩展优先，其次袋号标识系统）。"""
    return _own_bag_no(resource)


def referenced_keys(resource: Mapping[str, Any]) -> list[str]:
    """资源引用的上游资源键（``类型/id``）。"""
    return _references(resource)


def subject_admission_no(resource: Mapping[str, Any]) -> str:
    """申请单上的住院号——**只用于算脱敏标识**，算完即丢。"""
    return _subject_admission_no(resource)


def covered_fields_for(by_type: Mapping[str, list[Mapping[str, Any]]]) -> frozenset[str]:
    """这些资源类型能为哪些规范字段作证（缺项判断只对在册字段下结论）。"""
    return _covered_fields(by_type)


def normalizer_for(resource_type: str):
    """这一类资源的规范化函数（认不出来返回 ``None``）。"""
    return _NORMALIZERS.get(resource_type)


# ---------------------------------------------------------------------------
# 资源 → 袋链
# ---------------------------------------------------------------------------


def _extension_value_of(resource: Mapping[str, Any], suffix: str) -> Any:
    """取某个扩展的值（本院 profile 的扩展基地址可变，按 url 后缀匹配）。"""
    for extension in resource.get("extension") or []:
        if not isinstance(extension, Mapping):
            continue
        url = str(extension.get("url") or "")
        if not url:
            continue
        if url.rsplit("/", 1)[-1] == suffix:
            return _extension_value(extension)
    return None


def _identifier_values(resource: Mapping[str, Any]) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for identifier in resource.get("identifier") or []:
        if isinstance(identifier, Mapping) and identifier.get("value"):
            out.append((str(identifier.get("system") or ""), str(identifier["value"])))
    return out


def _reference_id(node: Any) -> str:
    if isinstance(node, Mapping):
        reference = node.get("reference")
        if reference:
            return str(reference)
        identifier = node.get("identifier")
        if isinstance(identifier, Mapping) and identifier.get("value"):
            return str(identifier["value"])
    return ""


def _own_bag_no(resource: Mapping[str, Any]) -> str:
    """资源自己声明的袋号：扩展优先，其次是袋号标识系统的 identifier。"""
    value = _extension_value_of(resource, "bag-no")
    if value:
        return str(value).strip()
    for system, identifier_value in _identifier_values(resource):
        if "bag" in system.lower() or "unit" in system.lower():
            return identifier_value.strip()
    return ""


def _resolve_bag_no(
    resource: Mapping[str, Any],
    index: Mapping[str, Mapping[str, Any]],
    _depth: int = 0,
) -> str:
    """归袋：扩展 → identifier → 顺引用回上游资源（最多回溯三层）。"""
    own = _own_bag_no(resource)
    if own:
        return own
    if _depth >= 3:
        return ""
    for reference in _references(resource):
        target = index.get(reference)
        if target is None:
            continue
        found = _resolve_bag_no(target, index, _depth + 1)
        if found:
            return found
    return ""


def _resource_key(resource: Mapping[str, Any]) -> str:
    """资源的引用键（``类型/id``），FHIR 引用里就是长这样。"""
    resource_type = str(resource.get("resourceType") or "")
    resource_id = str(resource.get("id") or "")
    return f"{resource_type}/{resource_id}" if resource_id else ""


def _references(resource: Mapping[str, Any]) -> list[str]:
    """资源引用的上游资源键。"""
    found: list[str] = []
    for key in ("basedOn", "partOf", "request", "product", "subject"):
        node = resource.get(key)
        candidates = node if isinstance(node, list) else [node]
        for candidate in candidates:
            reference = _reference_id(candidate)
            if reference and reference not in found:
                found.append(reference)
    return found


def _subject_admission_no(resource: Mapping[str, Any]) -> str:
    """申请单上的住院号（只用于算脱敏标识，不进袋链）。"""
    subject = resource.get("subject")
    if isinstance(subject, Mapping):
        for system, value in _identifier_values(subject):
            if "adm" in system.lower() or "住院" in system:
                return value
        for identifier in subject.get("identifier") or []:
            if isinstance(identifier, Mapping) and identifier.get("value"):
                return str(identifier["value"])
    return ""


def build_chains_from_resources(resources: Sequence[Mapping[str, Any]]) -> list[BagChain]:
    """把六类 FHIR 资源归并成统一袋链。

    归并规则与另外两种形态一致：**同一袋号的资源合并成一条链**，字段先到的
    优先；归不上袋号的资源不丢，记一条 ``E_FHIR_UNBAGGED`` 挂起等人裁定。

    **归袋分两趟**（现场真实情况决定的）：

    1. **自己认得袋号的**（血袋资源的 identifier，或任何带 ``bag-no`` 扩展的
       资源）先落袋；顺带把它引用的上游资源（如申请单）也记到同一袋上——
       申请单本身**不知道**袋号（袋号是发血时才编的），它是被血袋引用的。
    2. **剩下的**顺引用链回溯，最多三层；仍归不上的挂起等人裁定。
    """
    index: dict[str, Mapping[str, Any]] = {}
    for resource in resources:
        key = _resource_key(resource)
        if key:
            index[key] = resource

    own_bag: dict[str, str] = {}
    for resource in resources:
        key = _resource_key(resource)
        bag_no = _own_bag_no(resource)
        if key and bag_no:
            own_bag[key] = bag_no

    #: 被引用的上游资源 → 它下游那袋血的袋号（申请单靠这条进链）
    parent_bag: dict[str, str] = {}
    for resource in resources:
        key = _resource_key(resource)
        bag_no = own_bag.get(key)
        if not bag_no:
            continue
        for reference in _references(resource):
            parent_bag.setdefault(reference, bag_no)

    grouped: dict[str, list[Mapping[str, Any]]] = {}
    order: list[str] = []
    unbagged: list[Mapping[str, Any]] = []

    for resource in resources:
        key = _resource_key(resource)
        bag_no = own_bag.get(key, "") or parent_bag.get(key, "")
        if not bag_no:
            bag_no = _resolve_bag_no(resource, index)
        if not bag_no:
            unbagged.append(resource)
            continue
        if bag_no not in grouped:
            grouped[bag_no] = []
            order.append(bag_no)
        grouped[bag_no].append(resource)

    chains: list[BagChain] = []
    alias_map = active_alias_map()
    folds = _extension_folds(resources, alias_map)
    for bag_no in order:
        chain = _chain_for(bag_no, grouped[bag_no])
        record_alias_fold(
            chain,
            folds,
            alias_map=alias_map,
            source_label="正式接口",
        )
        chains.append(chain)

    for resource in unbagged:
        chains.append(
            BagChain(
                bag_no="",
                source_kind="fhir",
                issues=[
                    ChainIssue(
                        code="E_FHIR_UNBAGGED",
                        field_path=f"{resource.get('resourceType')}/{resource.get('id')}",
                        message="这条资源归不到具体袋次，挂起等人裁定",
                        value=str(resource.get("resourceType") or ""),
                        expected="带 bag-no 扩展或可回溯的引用",
                        severity="warn",
                    )
                ],
            )
        )
    return chains


def _extension_folds(
    resources: Sequence[Mapping[str, Any]], alias_map: Any
) -> dict[str, str]:
    """这个 Bundle 用到的扩展后缀 → 规范字段名（折列结果）。

    院内覆盖表（``BLOOD_ALIAS_MAP``）可以改扩展后缀的折法——厂商换了扩展
    url 的最后一段时，改配置即可，不改码。
    """
    used: set[str] = set()
    for resource in resources:
        for extension in resource.get("extension") or []:
            if not isinstance(extension, Mapping):
                continue
            url = str(extension.get("url") or "")
            if url:
                used.add(url.rsplit("/", 1)[-1])
    folds: dict[str, str] = {}
    for suffix in sorted(used):
        canonical = alias_map.canonical(suffix)
        if canonical == suffix:
            canonical = FHIR_EXTENSION_FIELDS.get(suffix, suffix)
        if canonical != suffix:
            folds[suffix] = canonical
    return folds


def _chain_for(bag_no: str, resources: list[Mapping[str, Any]]) -> BagChain:
    by_type: dict[str, list[Mapping[str, Any]]] = {}
    for resource in resources:
        by_type.setdefault(str(resource.get("resourceType") or ""), []).append(resource)

    parts: list[Mapping[str, Any]] = []
    for resource_type in _MERGE_ORDER:
        for resource in by_type.get(resource_type, []):
            normalizer = _NORMALIZERS[resource_type]
            parts.append(normalizer(resource))

    flat = merge_flat(*parts)

    # 申请单上的住院号：只透传，算完脱敏标识就丢
    for resource in by_type.get("ServiceRequest", []):
        admission_no = _subject_admission_no(resource)
        if admission_no:
            flat["admission_no"] = admission_no
            break

    observations: list[Mapping[str, Any]] = []
    for resource in by_type.get("Observation", []):
        observations.append(normalize_observation(resource))

    from .normalize import normalize_chain

    chain = normalize_chain(flat, source_kind="fhir", observations=observations)
    chain.bag_no = bag_no
    chain.fields["bag_no"] = bag_no
    chain.covered_fields = _covered_fields(by_type)

    # 血袋属性与产品编码的可识别性：缺属性 / 认不出编码各记一条，挂起但不丢弃
    for resource in by_type.get("BiologicallyDerivedProduct", []):
        properties = [
            str(prop.get("code", {}).get("text", ""))
            for prop in resource.get("property") or []
            if isinstance(prop, Mapping)
        ]
        has_abo = any(p.upper().startswith("ABO") for p in properties)
        has_rhd = any(p.upper().startswith("RH") for p in properties)
        if not (has_abo and has_rhd):
            chain.add_issue(
                ChainIssue(
                    code="E_FHIR_PROPERTY_MISSING",
                    field_path="BiologicallyDerivedProduct.property",
                    message="血袋资源缺少 ABO / RhD 属性，该袋次不得进入相容性比对",
                    value="|".join(properties),
                    expected="ABO 与 RhD 两个属性",
                    severity="warn",
                )
            )
        product_code = str(chain.fields.get("product_code") or "")
        if product_code and recognize_product_code(product_code) == "unknown":
            chain.add_issue(
                ChainIssue(
                    code="E_ISBT_UNRECOGNIZED",
                    field_path="bag.product_code",
                    message="产品编码不是可识别的 ISBT 128 形态，只提示不判定",
                    value=product_code,
                    expected="ISBT 128（字母 + 7 位数字）或 GTIN-14",
                    severity="warn",
                )
            )
    return chain
