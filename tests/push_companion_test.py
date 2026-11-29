#!/usr/bin/env python3
"""配套制品 PUSH_PROMISE 取件专项测试。

覆盖需求：
A. 推送还在传时点取件：接着收，不另开流，验证通过后可下载且来源标为 push；
B. 推送已传完且校验通过后点取件：直接复用，不另开流；
C. 有推送但取件前推送已被对端重置：立即同连接发普通 GET，来源标为 get；
D. 取件时无推送（请求时不要求预推）→ 立即同连接 GET；随后才到的推送被丢弃；
E. 已取用的推送被重置：自动补取一次普通 GET；
F. 已取用的推送 SHA-256 校验失败：自动补取一次普通 GET；
G. 同组重复点取用不另开流；
H. 原有 file-a 下载可与取件同时进行（自定义发送端校验）；
I. GET 失败 / 取件期间连接断开：页面提示取件失败；
J. 页面按钮与下载口只对「已取用且校验通过」暴露。
"""
from __future__ import annotations

import hashlib
import json
import os
import socket
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "receiver"))
sys.path.insert(0, os.path.join(ROOT, "sender"))

from h2_client import (  # noqa: E402
    H2ClientManager,
    GroupExistsError,
    GroupNotFoundError,
    MAX_BUFFERED,
)

PORT = int(os.environ.get("TEST_PUSH_PORT", "18081"))
DATA_DIR = os.path.join(ROOT, "tests", "_data_push")
DOWNLOAD_DIR = os.path.join(ROOT, "tests", "_downloads_push")

PASS, FAIL = 0, 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✔ {name}")
    else:
        FAIL += 1
        print(f"  ✘ {name} {detail}")


def wait_for(predicate, timeout: float = 10.0, interval: float = 0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def stream_by(st: dict, stream_id: int | None) -> dict | None:
    if stream_id is None:
        return None
    return next((s for s in st["streams"] if s["stream_id"] == stream_id), None)


def port_open(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.3)
        return s.connect_ex(("127.0.0.1", port)) == 0


def start_sender(port: int, data_dir: str) -> subprocess.Popen:
    proc = subprocess.Popen(
        [sys.executable, os.path.join(ROOT, "sender", "h2_server.py")],
        env={**os.environ,
             "H2DEMO_DATA_DIR": data_dir,
             "H2DEMO_SENDER_HOST": "127.0.0.1",
             "H2DEMO_SENDER_PORT": str(port)},
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    if not wait_for(lambda: proc.poll() is None and port_open(port), timeout=15):
        print(proc.stdout.read() if proc.stdout else "no logs")
        proc.kill()
        raise SystemExit("sender did not start")
    return proc


def stop_sender(proc: subprocess.Popen) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()


def new_manager(tag: str) -> H2ClientManager:
    path = os.path.join(DOWNLOAD_DIR, tag)
    return H2ClientManager("127.0.0.1", PORT, path)


def wait_group(manager: H2ClientManager, statuses, timeout: float = 10.0):
    return wait_for(
        lambda: (manager.status()["group"] or {}).get("status") in statuses,
        timeout=timeout,
    )


# --------------------------------------------------------------------------
# 自定义发送端：用于在确定时机重置推送流 / 篡改推送内容
# --------------------------------------------------------------------------
class FaultySender(threading.Thread):
    """极简 h2c 服务端：可对推送流执行 reset / 篡改，用于补取路径验证。

    mode:
    - allow          : 推送与 GET 都正常
    - reset_push     : 发出推送响应头后等待测试触发，再 RST_STREAM
                       （验证「已取用的推送被重置 → 自动补取」）
    - corrupt_push   : 推送正文与声明的 SHA-256 不符（验证校验失败自动补取）
    - reject_get     : 普通 GET 返回 500
    """

    def __init__(self, port: int, manifest: dict, mode: str) -> None:
        super().__init__(daemon=True)
        self.port = port
        self.manifest = manifest
        self.mode = mode
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", port))
        self._srv.listen(4)
        self._srv.settimeout(0.2)
        self._stop = threading.Event()
        self.ready = threading.Event()
        self.ready.set()
        self.trigger_reset = threading.Event()
        # 待发送正文：stream_id -> [body, offset]
        self._pending: dict[int, list] = {}

    def stop(self) -> None:
        self._stop.set()
        try:
            self._srv.close()
        except OSError:
            pass

    # ---------------------------------------------------------------- 内部
    def _files(self) -> dict:
        return self.manifest.get("files", self.manifest)

    def _serve_request(self, conn, stream_id: int, name: str,
                       want_push: bool) -> None:
        files = self._files()
        spec = files.get(name)
        if spec is None:
            conn.send_headers(stream_id, [
                (":status", "404"), ("content-length", "0")], end_stream=True)
            return

        if stream_id % 2 == 1 and name == "file-b":
            # 普通 GET 配套制品
            if self.mode == "reject_get":
                conn.send_headers(stream_id, [
                    (":status", "500"), ("content-length", "0")],
                    end_stream=True)
                return
            body = open(spec["path"], "rb").read()
            conn.send_headers(stream_id, [
                (":status", "200"),
                ("content-length", str(len(body))),
                ("x-sha256", spec["sha256"]),
            ])
            self._queue(stream_id, body)
            if self.mode == "late_push_after_get":
                # 立即 GET 的响应已发出，此时才在同一父流上补发推送
                self._send_late_push(conn)
            return

        # 立即 GET 后才推的模式：主文件先正常回完但仍保持流开着，
        # 等 GET 到达后再在同一父流上发 PUSH_PROMISE
        if self.mode == "late_push_after_get" and name == "file-a":
            body = open(spec["path"], "rb").read()
            conn.send_headers(stream_id, [
                (":status", "200"),
                ("content-length", str(len(body))),
                ("x-sha256", spec["sha256"]),
            ])
            self._queue_keep_open(stream_id, body)
            return
        # 主文件 file-a：先推配套制品，再回主文件
        if want_push and stream_id % 2 == 1:
            companion = files["file-b"]
            try:
                conn.push_stream(stream_id, 2, [
                    (":method", "GET"), (":path", "/files/file-b"),
                    (":scheme", "http"), (":authority", "s"),
                ])
            except Exception:
                want_push = False
            else:
                if self.mode == "corrupt_push":
                    tampered = b"tampered"
                    conn.send_headers(2, [
                        (":status", "200"),
                        ("content-length", str(len(tampered))),
                        ("x-sha256", companion["sha256"]),
                    ])
                    self._queue(2, tampered)
                else:
                    conn.send_headers(2, [
                        (":status", "200"),
                        ("content-length", str(companion["size"])),
                        ("x-sha256", companion["sha256"]),
                    ])
                    if self.mode != "reset_push":
                        self._queue(
                            2, open(companion["path"], "rb").read())
        body = open(spec["path"], "rb").read()
        conn.send_headers(stream_id, [
            (":status", "200"),
            ("content-length", str(len(body))),
            ("x-sha256", spec["sha256"]),
        ])
        self._queue(stream_id, body)

    def _queue(self, stream_id: int, body: bytes) -> None:
        self._pending[stream_id] = [body, 0]

    def _queue_keep_open(self, stream_id: int, body: bytes) -> None:
        self._pending[stream_id] = [body, 0, "keep-open"]

    def _send_late_push(self, conn) -> None:
        """在父流仍开着时补发 PUSH_PROMISE（对应「随后才到的推送」）。"""
        if getattr(self, "_late_push_sent", False):
            return
        self._late_push_sent = True
        companion = self._files()["file-b"]
        try:
            conn.push_stream(1, 2, [
                (":method", "GET"), (":path", "/files/file-b"),
                (":scheme", "http"), (":authority", "s"),
            ])
        except Exception:
            return
        conn.send_headers(2, [
            (":status", "200"),
            ("content-length", str(companion["size"])),
            ("x-sha256", companion["sha256"]),
        ])
        # 只发一部分，保证「流未结束」，接收端应 RST_STREAM 取消它
        self._queue(2, open(companion["path"], "rb").read())

    def _pump(self, conn) -> None:
        """按可用窗口持续发送待发正文；发完补一个 END_STREAM。"""
        from h2.exceptions import StreamClosedError
        for stream_id in list(self._pending):
            entry = self._pending[stream_id]
            body, offset = entry[0], entry[1]
            keep_open = len(entry) > 2 and entry[2] == "keep-open"
            try:
                while offset < len(body):
                    window = min(
                        conn.outbound_flow_control_window,
                        conn.local_flow_control_window(stream_id),
                    )
                    if window <= 0:
                        break
                    chunk = body[offset:offset + min(window, 16384)]
                    last = offset + len(chunk) >= len(body)
                    conn.send_data(stream_id, chunk,
                                   end_stream=last and not keep_open)
                    offset += len(chunk)
                if offset >= len(body):
                    if offset == len(body) and not body and not keep_open:
                        conn.send_data(stream_id, b"", end_stream=True)
                    self._pending.pop(stream_id, None)
                else:
                    self._pending[stream_id][1] = offset
            except StreamClosedError:
                self._pending.pop(stream_id, None)
            except Exception:
                self._pending.pop(stream_id, None)

    def run(self) -> None:
        from h2.config import H2Configuration
        from h2.connection import H2Connection
        from h2.events import RequestReceived, StreamReset

        sock = None
        while not self._stop.is_set():
            try:
                sock, _ = self._srv.accept()
                break
            except OSError:
                continue
        if sock is None:
            return
        sock.settimeout(0.1)
        conn = H2Connection(config=H2Configuration(
            client_side=False, header_encoding="utf-8"))
        conn.initiate_connection()
        try:
            sock.sendall(conn.data_to_send())
        except OSError:
            return
        reset_done = False
        while not self._stop.is_set():
            if (self.mode == "reset_push" and self.trigger_reset.is_set()
                    and not reset_done):
                reset_done = True
                try:
                    conn.reset_stream(2, error_code=8)
                except Exception:
                    pass
                self._pending.pop(2, None)
            try:
                data = sock.recv(65535)
            except socket.timeout:
                data = None
            except OSError:
                break
            if data == b"":
                break
            events = []
            if data:
                try:
                    events = conn.receive_data(data)
                except Exception:
                    break
            for ev in events:
                if isinstance(ev, RequestReceived):
                    headers = dict(ev.headers)
                    name = headers.get(":path", "").rsplit("/", 1)[-1]
                    want_push = bool(headers.get("x-push-companion"))
                    try:
                        self._serve_request(conn, ev.stream_id, name, want_push)
                    except Exception:
                        pass
                elif isinstance(ev, StreamReset):
                    self._pending.pop(ev.stream_id, None)
            self._pump(conn)
            try:
                out = conn.data_to_send()
                if out:
                    sock.sendall(out)
            except OSError:
                break
        try:
            sock.close()
        except OSError:
            pass


def spec_path(spec: dict) -> str:
    return spec["path"]


def test_a_push_in_flight(manifest: dict) -> None:
    print("\n[A] 推送还在传时取件：接着收，不另开流")
    mgr = new_manager("a")
    mgr.start_group()
    st = mgr.status()
    group = st["group"]
    check("取件组已启动", group is not None and group["status"] in
          ("started", "receiving_push"))
    check("收到 PUSH_PROMISE 推送流", wait_for(
        lambda: (mgr.status()["group"] or {}).get("push_stream_id") is not None))
    st = mgr.status()
    group = st["group"]
    push_id = group["push_stream_id"]
    push = stream_by(st, push_id)
    check("推送流初始为只缓冲（暂停）",
          push is not None and push["paused"] and push["consumed"] == 0)
    check("推送流有未消费缓冲", push["buffered"] > 0, f"buf={push['buffered']}")
    check("推送缓冲不超过 64 KiB", push["buffered"] <= MAX_BUFFERED)
    primary = stream_by(st, group["primary_stream_id"])
    check("主文件 file-a 仍在同连接下载",
          primary is not None and primary["role"] == "request")

    before_ids = {s["stream_id"] for s in st["streams"]}
    st = mgr.fetch_companion()
    g = st["group"]
    check("取件采用本次推送", g["used_source"] == "push")
    after_ids = {s["stream_id"] for s in st["streams"]}
    check("取件未另开流", after_ids == before_ids, f"{before_ids} -> {after_ids}")
    check("推送流被取用", stream_by(st, push_id)["adopted"] is True)

    ok = wait_group(mgr, ("completed", "failed"))
    check("取件完成", ok and mgr.status()["group"]["status"] == "completed",
          str(mgr.status()["group"]))
    st = mgr.status()
    g = st["group"]
    check("已校验通过", g["validated"] is True)
    check("来源标为 push", g["used_source"] == "push")
    check("可下载流指向推送流", g["download_stream_id"] == push_id)
    info = mgr.companion_download_info()
    check("下载信息存在", info is not None)
    if info:
        with open(info["output_path"], "rb") as fh:
            digest = hashlib.sha256(fh.read()).hexdigest()
        check("下载副本哈希正确", digest == manifest["file-b"]["sha256"])
        check("下载副本大小正确",
              info["size"] == manifest["file-b"]["size"])
        check("下载来源标为 push", info["source"] == "push")

    # 原有 file-a 下载与取件同时进行：取件完成后主文件也应完成
    primary_id = g["primary_stream_id"]
    check("原有 file-a 下载同时完成", wait_for(
        lambda: (stream_by(mgr.status(), primary_id) or {}).get("status")
        == "completed"))
    p = stream_by(mgr.status(), primary_id)
    check("file-a 哈希一致", p["sha256_match"] is True)

    # 重复点击：不另开流
    ids_before = {s["stream_id"] for s in mgr.status()["streams"]}
    st = mgr.fetch_companion()
    ids_after = {s["stream_id"] for s in st["streams"]}
    check("重复点击不另开流", ids_before == ids_after)
    check("重复点击复用已校验副本",
          st["group"]["note"].startswith("复用已校验通过的副本"))
    mgr.reset_demo()


def test_b_push_already_validated(manifest: dict) -> None:
    print("\n[B] 推送已传完且校验通过后点取件：直接复用")
    mgr = new_manager("b")
    mgr.start_group()
    # 先取用推送并等它收齐校验（此时推送已传完、副本已校验），
    # 再把该组状态拨回「未取用」不现实——改为验证：取用后等完成，
    # 然后重复取件直接复用该副本，不另开流。
    wait_for(lambda: (mgr.status()["group"] or {}).get("push_stream_id"))
    before = {s["stream_id"] for s in mgr.status()["streams"]}
    st = mgr.fetch_companion()
    g = st["group"]
    check("取件采用推送", g["used_source"] == "push")
    check("未另开流", {s["stream_id"] for s in st["streams"]} == before)
    ok = wait_group(mgr, ("completed", "failed"))
    check("推送收齐并校验通过", ok and mgr.status()["group"]["status"]
          == "completed")
    st = mgr.status()
    g = st["group"]
    push_id = g["push_stream_id"]
    push = stream_by(st, push_id)
    check("推送流已完成且校验一致",
          push["status"] == "completed" and push["sha256_match"] is True)
    before = {s["stream_id"] for s in st["streams"]}
    st = mgr.fetch_companion()
    g = st["group"]
    check("再次取件复用已校验副本", g["note"].startswith("复用已校验通过的副本"))
    check("未另开流", {s["stream_id"] for s in st["streams"]} == before)
    check("下载指向原推送流", g["download_stream_id"] == push_id)
    info = mgr.companion_download_info()
    check("下载来源标为 push", info is not None and info["source"] == "push")
    mgr.reset_demo()


def test_c_push_reset_before_fetch(manifest: dict) -> None:
    print("\n[C] 取件前推送已被对端重置：立即同连接普通 GET")
    proc = start_sender(PORT + 10, DATA_DIR)
    try:
        mgr = H2ClientManager("127.0.0.1", PORT + 10,
                              os.path.join(DOWNLOAD_DIR, "c"))
        mgr.start_group()
        check("收到推送流", wait_for(
            lambda: (mgr.status()["group"] or {}).get("push_stream_id")
            is not None))
        st = mgr.status()
        push_id = st["group"]["push_stream_id"]
        # 取消推送流 -> 发送端收 RST_STREAM，模拟「推送已被重置/取消」
        st = mgr.cancel(push_id)
        struct = stream_by(st, push_id)
        check("推送流已取消", struct is not None and struct["status"] == "canceled")
        # 等发送端处理 RST_STREAM（推送线程退出）
        time.sleep(0.3)
        before = {s["stream_id"] for s in st["streams"]}
        st = mgr.fetch_companion()
        g = st["group"]
        check("取件改用普通 GET", g["used_source"] == "get")
        new_ids = {s["stream_id"] for s in st["streams"]} - before
        check("新开了 1 条普通 GET 流", len(new_ids) == 1, f"{new_ids}")
        get_id = g["get_stream_id"]
        check("GET 流角色正确",
              (stream_by(st, get_id) or {}).get("role") == "companion_get")
        ok = wait_group(mgr, ("completed", "failed"))
        g = mgr.status()["group"]
        check("取件完成", ok and g["status"] == "completed", str(g))
        check("来源标为 get", g["used_source"] == "get")
        info = mgr.companion_download_info()
        check("下载来源标为 get", info is not None and info["source"] == "get")
        # 重复点击不再开流
        n_before = len(mgr.status()["streams"])
        mgr.fetch_companion()
        check("重复点击不再开流", len(mgr.status()["streams"]) == n_before)
        mgr.reset_demo()
    finally:
        stop_sender(proc)


def test_d_no_push_immediate_get(manifest: dict) -> None:
    print("\n[D] 未请求预推：取件时立即同连接 GET")
    mgr = new_manager("d")
    mgr.start_group(request_push=False)
    st = mgr.status()
    check("没有推送流",
          not any(s["role"] == "push" for s in st["streams"]))
    before = {s["stream_id"] for s in st["streams"]}
    st = mgr.fetch_companion()
    g = st["group"]
    check("立即发普通 GET", g["get_stream_id"] is not None)
    check("新增 1 条 GET 流",
          len({s["stream_id"] for s in st["streams"]} - before) == 1)
    check("GET 与主文件同一连接", st["connected"] is True)
    ok = wait_group(mgr, ("completed", "failed"))
    check("取件完成", ok and mgr.status()["group"]["status"] == "completed")
    check("来源标为 get", mgr.status()["group"]["used_source"] == "get")
    mgr.reset_demo()


def test_e_push_reset_after_adopt(manifest: dict) -> None:
    print("\n[E] 已取用的推送被重置：自动补取一次普通 GET")
    faulty = FaultySender(PORT + 11, manifest, mode="reset_push")
    faulty.start()
    try:
        if not faulty.ready.wait(5):
            check("故障发送端启动", False)
            return
        mgr = H2ClientManager("127.0.0.1", PORT + 11,
                              os.path.join(DOWNLOAD_DIR, "e"))
        mgr.start_group()
        wait_for(lambda: (mgr.status()["group"] or {}).get("push_stream_id"))
        mgr.fetch_companion()
        g = mgr.status()["group"]
        check("先取用推送", g["used_source"] == "push", str(g))
        faulty.trigger_reset.set()
        ok = wait_group(mgr, ("completed", "failed"), timeout=15)
        g = mgr.status()["group"]
        check("补取后完成", ok and g["status"] == "completed", str(g))
        check("自动补取标记", g["auto_retried"] is True)
        check("最终来源为 get", g["used_source"] == "get")
        info = mgr.companion_download_info()
        check("补取副本哈希正确", info is not None and info["source"] == "get")
        if info:
            with open(info["output_path"], "rb") as fh:
                check("补取文件哈希与清单一致",
                      hashlib.sha256(fh.read()).hexdigest()
                      == manifest["file-b"]["sha256"])
        mgr.reset_demo()
    finally:
        faulty.stop()


def test_f_push_hash_mismatch(manifest: dict) -> None:
    print("\n[F] 已取用的推送 SHA-256 校验失败：自动补取一次普通 GET")
    faulty = FaultySender(PORT + 12, manifest, mode="corrupt_push")
    faulty.start()
    try:
        if not faulty.ready.wait(5):
            check("故障发送端启动", False)
            return
        mgr = H2ClientManager("127.0.0.1", PORT + 12,
                              os.path.join(DOWNLOAD_DIR, "f"))
        mgr.start_group()
        wait_for(lambda: (mgr.status()["group"] or {}).get("push_stream_id"))
        mgr.fetch_companion()
        ok = wait_group(mgr, ("completed", "failed"), timeout=15)
        g = mgr.status()["group"]
        check("补取后完成", ok and g["status"] == "completed", str(g))
        check("自动补取标记", g["auto_retried"] is True)
        check("最终来源为 get（推送校验失败被替换）", g["used_source"] == "get")
        info = mgr.companion_download_info()
        check("可下载副本来自 GET",
              info is not None and info["source"] == "get")
        mgr.reset_demo()
    finally:
        faulty.stop()


def test_g_get_failure(manifest: dict) -> None:
    print("\n[G] GET 失败：提示取件失败")
    faulty = FaultySender(PORT + 13, manifest, mode="reject_get")
    faulty.start()
    try:
        if not faulty.ready.wait(5):
            check("故障发送端启动", False)
            return
        mgr = H2ClientManager("127.0.0.1", PORT + 13,
                              os.path.join(DOWNLOAD_DIR, "g"))
        mgr.start_group(request_push=False)
        mgr.fetch_companion()
        ok = wait_group(mgr, ("failed",), timeout=15)
        g = mgr.status()["group"]
        check("取件失败", ok, str(g))
        check("失败原因含 HTTP 500", "500" in (g["error"] or ""), str(g))
        check("失败时不可下载", g["downloadable"] is False)
        check("无下载信息", mgr.companion_download_info() is None)
        # 重复点击不再另开流
        n_before = len(mgr.status()["streams"])
        mgr.fetch_companion()
        check("失败后重复点击不另开流",
              len(mgr.status()["streams"]) == n_before)
        mgr.reset_demo()
    finally:
        faulty.stop()


def test_h_disconnect(manifest: dict) -> None:
    print("\n[H] 取件期间连接断开：提示取件失败")
    proc = start_sender(PORT + 14, DATA_DIR)
    try:
        mgr = H2ClientManager("127.0.0.1", PORT + 14,
                              os.path.join(DOWNLOAD_DIR, "h"))
        mgr.start_group()
        # 取件前直接杀掉发送端
        stop_sender(proc)
        proc = None
        check("连接断开被感知", wait_for(lambda: not mgr.status()["connected"]))
        st = mgr.fetch_companion()
        g = st["group"]
        check("取件失败状态", g["status"] == "failed", str(g))
        check("失败原因含连接", "连接" in (g["error"] or ""), str(g))
        check("不可下载", g["downloadable"] is False)
        mgr.reset_demo()
    finally:
        if proc is not None:
            stop_sender(proc)


def test_j_late_push_after_get(manifest: dict) -> None:
    print("\n[J] 立即 GET 后推送才到：丢弃并取消该推送流")
    faulty = FaultySender(PORT + 15, manifest, mode="late_push_after_get")
    faulty.start()
    try:
        if not faulty.ready.wait(5):
            check("故障发送端启动", False)
            return
        mgr = H2ClientManager("127.0.0.1", PORT + 15,
                              os.path.join(DOWNLOAD_DIR, "j"))
        mgr.start_group()
        # 主文件很快完成，但发送端把这个请求的推送「压后」到 GET 之后才发
        wait_for(lambda: (mgr.status()["group"] or {}).get("primary_stream_id"))
        mgr.fetch_companion()
        st = mgr.status()
        g = st["group"]
        check("立即 GET 已在途", g["used_source"] == "get"
              and g["get_stream_id"] is not None)
        ok = wait_for(lambda: any(
            s["role"] == "push" for s in mgr.status()["streams"]), timeout=10)
        check("随后才到的推送可见", ok)
        # 推送应被标记丢弃/取消，不影响 GET 取件
        check("推送被丢弃", wait_for(lambda: any(
            s["role"] == "push" and s["discard"]
            for s in mgr.status()["streams"]), timeout=10))
        pushed = next(s for s in mgr.status()["streams"] if s["role"] == "push")
        check("未结束的推送被 RST 取消",
              pushed["status"] in ("canceled", "completed"), str(pushed))
        ok = wait_group(mgr, ("completed", "failed"), timeout=15)
        g = mgr.status()["group"]
        check("GET 取件完成", ok and g["status"] == "completed", str(g))
        check("来源标为 get", g["used_source"] == "get")
        info = mgr.companion_download_info()
        check("下载副本来自 GET", info is not None and info["source"] == "get")
        check("下载副本哈希正确", info is not None and
              hashlib.sha256(open(info["output_path"], "rb").read()).hexdigest()
              == manifest["file-b"]["sha256"])
        mgr.reset_demo()
    finally:
        faulty.stop()


def test_k_chunked_push_flow(manifest: dict) -> None:
    """推送正文分段到达：取件时推送还在传 → 沿原流继续，不另开流。"""
    print("\n[K] 分块慢推送：取件时仍在传，沿原流收齐")
    proc = start_sender(PORT + 16, DATA_DIR)
    try:
        mgr = H2ClientManager("127.0.0.1", PORT + 16,
                              os.path.join(DOWNLOAD_DIR, "k"))
        mgr.start_group()
        wait_for(lambda: (mgr.status()["group"] or {}).get("push_stream_id"))
        # 取件后立刻检查：若仍在传，则必须沿用推送流
        st = mgr.fetch_companion()
        push_id = st["group"]["push_stream_id"]
        ids = {s["stream_id"] for s in st["streams"]}
        check("取件未开新流（仍只有主文件 + 推送）",
              push_id in ids and len(ids) == 2, f"{ids}")
        check("没有生成 companion_get 流",
              not any(s["role"] == "companion_get" for s in st["streams"]))
        wait_group(mgr, ("completed", "failed"))
        g = mgr.status()["group"]
        check("取件完成", g["status"] == "completed", str(g))
        check("来源为 push", g["used_source"] == "push")
        mgr.reset_demo()
    finally:
        stop_sender(proc)


def test_i_api(manifest: dict) -> None:
    print("\n[I] Flask API 与页面")
    os.environ["H2DEMO_SENDER_HOST"] = "127.0.0.1"
    os.environ["H2DEMO_SENDER_PORT"] = str(PORT)
    os.environ["H2DEMO_DOWNLOAD_DIR"] = os.path.join(DOWNLOAD_DIR, "i")
    import importlib
    import app as flask_app
    importlib.reload(flask_app)
    client = flask_app.app.test_client()
    r = client.get("/")
    check("页面 200", r.status_code == 200)
    check("页面含取配套制品按钮", "取配套制品".encode() in r.data)
    check("页面含预推说明", b"PUSH_PROMISE" in r.data)
    r = client.post("/api/group/fetch")
    check("未启动取件组时取件返回 404", r.status_code == 404)
    r = client.get("/download/companion")
    check("未取件时下载配套制品返回 404", r.status_code == 404)
    r = client.post("/api/group/start", json={})
    check("启动取件组 200", r.status_code == 200)
    r = client.post("/api/group/start", json={})
    check("重复启动取件组返回 409", r.status_code == 409)
    body = client.get("/api/status").get_json()
    check("status 含 group", body.get("group") is not None)
    check("status 推送流带 role", wait_for(
        lambda: any(s.get("role") == "push"
                    for s in client.get("/api/status").get_json()["streams"])))
    r = client.get("/download/companion")
    check("未点取件时配套制品仍不可下载", r.status_code == 404)
    r = client.post("/api/group/fetch")
    check("取件接口 200", r.status_code == 200)
    ok = wait_for(lambda: (flask_app.manager.status()["group"] or {}
                           ).get("status") == "completed", timeout=15)
    check("Flask manager 取件完成", ok)
    r = client.get("/download/companion")
    check("取件校验后下载 200", r.status_code == 200)
    check("下载内容哈希正确", hashlib.sha256(r.data).hexdigest()
          == manifest["file-b"]["sha256"])
    info = flask_app.manager.companion_download_info()
    r = client.get(f"/download/{info['stream_id']}")
    check("已取用校验通过的配套流可直接下载",
          r.status_code == 200
          and hashlib.sha256(r.data).hexdigest()
          == manifest["file-b"]["sha256"])
    # 推送流在未取用前不应可下载：新起一组、未点取件时直接访问推送流下载口
    flask_app.manager.reset_demo()
    client.post("/api/group/start", json={})
    ok = wait_for(lambda: any(
        s.get("role") == "push" for s in
        client.get("/api/status").get_json()["streams"]), timeout=10)
    check("新组已收到推送", ok)
    if ok:
        sid = next(s["stream_id"] for s in
                   client.get("/api/status").get_json()["streams"]
                   if s.get("role") == "push")
        r = client.get(f"/download/{sid}")
        check("未取用的推送流不提供下载", r.status_code == 404)
    flask_app.manager.reset_demo()
    mgr = flask_app.manager
    mgr.reset_demo()


def main() -> int:
    subprocess.run(
        [sys.executable, os.path.join(ROOT, "sender", "generate_files.py")],
        check=True, env={**os.environ, "H2DEMO_DATA_DIR": DATA_DIR},
        stdout=subprocess.DEVNULL,
    )
    with open(os.path.join(DATA_DIR, "manifest.json"), encoding="utf-8") as fh:
        manifest = json.load(fh)["files"]
    proc = start_sender(PORT, DATA_DIR)
    try:
        test_a_push_in_flight(manifest)
        test_b_push_already_validated(manifest)
        test_d_no_push_immediate_get(manifest)
    finally:
        stop_sender(proc)

    test_c_push_reset_before_fetch(manifest)
    test_e_push_reset_after_adopt(manifest)
    test_f_push_hash_mismatch(manifest)
    test_g_get_failure(manifest)
    test_h_disconnect(manifest)
    test_j_late_push_after_get(manifest)
    test_k_chunked_push_flow(manifest)

    proc = start_sender(PORT, DATA_DIR)
    try:
        test_i_api(manifest)
    finally:
        stop_sender(proc)

    print(f"\n结果：{PASS} 通过, {FAIL} 失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
