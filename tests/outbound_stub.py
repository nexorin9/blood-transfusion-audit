"""出站链路的本地替身服务器（真实 socket、真实 HTTP）。

出站失败路径不能只在内存里造个假响应来测——那样测的是「分类函数读了一个
字典」，不是「出站真的失败了会怎样」。这个替身起在 ``127.0.0.1`` 的随机
端口上，用真实的 HTTP 报文往返，因此超时、5xx、429、409 这些分支走的是
httpx 的真实处理路径。

路由按**路径里含哪个标记**来分（不是精确匹配）：出站的 URL 后面还会拼
资源路径，所以用标记匹配才能把同一条失败路径套到不同通道上。

=================  ==========================================
``/timeout``       睡 2 秒再回 200（客户端超时设短一点就触发读超时）
``/server-error``  500
``/client-reject`` 400（字段校验失败）
``/duplicate``     409（幂等键重复）
``/rate-limited``  429（限频）
``/channel-removed`` 404（机器人被移出群聊）
其它               200 ``{"id": "EMR-REC-0001"}``
=================  ==========================================
"""

from __future__ import annotations

import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

__all__ = [
    "StubServer",
    "closed_port",
    "recorded_requests",
    "reset_requests",
]

_REQUESTS: list[dict[str, str]] = []
_LOCK = threading.Lock()


def recorded_requests() -> list[dict[str, str]]:
    """替身收到过的请求（按到达顺序）。

    每条记 ``{"path": 路径, "body": 请求体原文}``——请求体也要记：写回
    报文里有没有混进患者标识，只能在**真的发出去的那份报文**上看。
    """
    with _LOCK:
        return list(_REQUESTS)


def reset_requests() -> None:
    """把计数清零（每个用例开始前调一次）。"""
    with _LOCK:
        _REQUESTS.clear()


class _StubHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler 的约定
        self._respond()

    def do_GET(self) -> None:  # noqa: N802
        self._respond()

    def _respond(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        try:
            body_text = raw.decode("utf-8")
        except UnicodeDecodeError:  # pragma: no cover - 兜底
            body_text = ""
        with _LOCK:
            _REQUESTS.append({"path": self.path, "body": body_text})

        path = self.path
        if "/timeout" in path:
            time.sleep(2.0)
            status, payload = 200, {"id": "SLOW-REC"}
        elif "/server-error" in path:
            status, payload = 500, {"error": "internal server error"}
        elif "/client-reject" in path:
            status, payload = 400, {"error": "field 'bag_no' is required"}
        elif "/duplicate" in path:
            status, payload = 409, {"error": "idempotency key already used"}
        elif "/rate-limited" in path:
            status, payload = 429, {"error": "too many requests"}
        elif "/channel-removed" in path:
            status, payload = 404, {"error": "invalid webhook url"}
        else:
            status, payload = 200, {"id": "EMR-REC-0001"}

        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            # 客户端超时后先断开，写回时对端已不在——这是正常现象，不是错误
            pass

    def log_message(self, fmt: str, *args: Any) -> None:
        """别把替身服务器的访问日志刷到测试输出里。"""


class StubServer:
    """本地替身服务器。用法::

        with StubServer() as stub:
            url = stub.base_url
    """

    def __init__(self) -> None:
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _StubHandler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(
            target=self._server.serve_forever, daemon=True, name="outbound-stub"
        )

    def __enter__(self) -> "StubServer":
        self._thread.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self._server.shutdown()
        self._server.server_close()

    @property
    def base_url(self) -> str:
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"


def closed_port() -> int:
    """一个已经没人监听的端口（连上去会被拒绝 → 出站「连不上」）。"""
    sock = socket.socket()
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()
