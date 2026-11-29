#!/usr/bin/env python3
"""HTTP/2 明文(h2c)接收端：单连接多流的流控 + PUSH_PROMISE 配套制品演示客户端。

核心规则：
- 整个演示复用一条 TCP/h2 连接，所有文件下载都在该连接上以不同流并发；
- 接收端每条流最多暂存 64 KiB「未消费正文」。未消费即未向对端
  acknowledge_received_data，对端受流级窗口约束不会多发；
- 一路流从暂停状态开始：DATA 只进缓冲、不写盘、不回 WINDOW_UPDATE，
  流窗口耗尽后发送端在该流上阻塞，但连接与其它流不受影响；
- 「继续」沿原流消费缓冲并补齐后续 DATA，最终做整文件 SHA-256 校验；
- 「取消」对该流发 RST_STREAM，释放缓冲与文件句柄，连接仍可开新流下载。

配套制品取件（file-a -> file-b，一次只跑一组）：
- 启动取件组时在同一连接请求 file-a，并请发送端用 PUSH_PROMISE 预推 file-b，
  推送流初始为「只缓冲不消费」，因此点取用时它通常还在传输；
- 点「取配套制品」：本次推送还在传就接着收；已有校验通过的副本就直接用；
  两者都没有时立即在同一连接发普通 GET，并丢弃/取消随后才到的推送；
- 已取用的推送被重置或 SHA-256 校验失败时，自动补发一次普通 GET；
- 同组重复点取用不另开流；只有「已取用且校验通过」的副本才提供下载，
  并标明来自 PUSH_PROMISE 还是普通 GET；
- 原有 file-a 下载与取件可同时进行；GET 失败或取件期间连接断开时提示取件失败。
"""
from __future__ import annotations

import hashlib
import logging
import os
import socket
import threading
import time
from dataclasses import dataclass, field

from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.errors import ErrorCodes
from h2.events import (
    ConnectionTerminated,
    DataReceived,
    PushedStreamReceived,
    ResponseReceived,
    StreamEnded,
    StreamReset,
    WindowUpdated,
)
from h2.exceptions import StreamClosedError
from h2.settings import SettingCodes

LOG = logging.getLogger("receiver")

# 每路流允许暂存的未消费正文上限
MAX_BUFFERED = 64 * 1024
# 连接级接收窗口：多路共享，须大于单流上限，单流的 64KiB 约束由流窗口保证
CONNECTION_WINDOW = 1024 * 1024
# 演示用的两份文件
DEMO_FILES = ("file-a", "file-b")
PRIMARY_FILE = "file-a"
COMPANION_FILE = "file-b"


class GroupExistsError(RuntimeError):
    """一次只跑一组：已有未复位的取件组。"""


class GroupNotFoundError(KeyError):
    """尚未启动取件组。"""


@dataclass
class StreamState:
    stream_id: int
    file_name: str
    # 运行态：收到的 DATA 立即消费（写盘 + 回 WINDOW_UPDATE）
    paused: bool = False
    # request=页面普通请求；push=对端 PUSH_PROMISE；companion_get=配套制品普通 GET
    role: str = "request"
    # 配套制品的最终来源：push | get
    source: str | None = None
    group_id: int | None = None
    # 该推送/GET 是否已被取件动作采用
    adopted: bool = False
    # 取件时已决定改用普通 GET：丢弃该推送（未结束则 RST_STREAM）
    discard: bool = False
    # 未消费正文：暂停期间到达、尚未 acknowledge 的 DATA
    buffered: bytearray = field(default_factory=bytearray)
    consumed: int = 0
    total: int | None = None
    expected_sha256: str | None = None
    status: str = "open"          # open | completed | canceled | failed
    sha256_match: bool | None = None
    output_path: str | None = None
    error: str | None = None
    ended: bool = False           # 对端已发 END_STREAM（暂停态下数据可能仍在缓冲）
    _fh: object = None
    _hasher: object = None

    def snapshot(self, receiver_window: int) -> dict:
        return {
            "stream_id": self.stream_id,
            "file_name": self.file_name,
            "paused": self.paused,
            "role": self.role,
            "source": self.source,
            "group_id": self.group_id,
            "adopted": self.adopted,
            "discard": self.discard,
            "status": self.status,
            "consumed": self.consumed,
            "buffered": len(self.buffered),
            "max_buffered": MAX_BUFFERED,
            "total": self.total,
            "expected_sha256": self.expected_sha256,
            "sha256_match": self.sha256_match,
            "output_path": self.output_path,
            "error": self.error,
            "receiver_window_remaining": receiver_window,
        }


@dataclass
class CompanionGroup:
    """一次「file-a + 预推 file-b」取件组。"""

    group_id: int
    companion_file: str
    primary_stream_id: int | None = None
    status: str = "started"        # started | receiving_push | fetching_get | completed | failed
    used_source: str | None = None  # push | get
    push_stream_id: int | None = None
    get_stream_id: int | None = None
    # 已取用且校验通过，才允许下载
    validated: bool = False
    # 普通 GET 是否已经发起过（用于「自动补取一次」的限制）
    get_attempted: bool = False
    auto_retried: bool = False
    # 用户是否已点过「取配套制品」（用于判断「取件期间连接断开」）
    fetch_started: bool = False
    # 正在接收的推送已经进入校验失败/被重置的补取流程（迟到的完成事件不再采用）
    push_retried: bool = False
    note: str | None = None
    error: str | None = None


class H2ClientManager:
    """单条 h2 连接的管理器；线程模型：1 个读帧线程 + Flask 工作线程调用动作。"""

    def __init__(self, host: str, port: int, download_dir: str) -> None:
        self._host = host
        self._port = port
        self._download_dir = download_dir
        os.makedirs(download_dir, exist_ok=True)
        self._lock = threading.RLock()
        self._wakeup = threading.Event()
        self._conn: H2Connection | None = None
        self._sock: socket.socket | None = None
        self._reader: threading.Thread | None = None
        self._streams: dict[int, StreamState] = {}
        self._next_stream_id = 1
        self._connected = False
        self._connect_error: str | None = None
        self._log: list[str] = []
        self._demo_started = False
        # 一次只跑一组
        self._group: CompanionGroup | None = None
        self._next_group_id = 1

    # ------------------------------------------------------------------ 日志
    def _note(self, msg: str) -> None:
        line = f"{time.strftime('%H:%M:%S')} {msg}"
        LOG.info(msg)
        with self._lock:
            self._log.append(line)
            del self._log[:-200]

    def logs(self) -> list[str]:
        with self._lock:
            return list(self._log)

    # ------------------------------------------------------------------ 连接
    def _ensure_connection(self) -> None:
        """调用方须持锁。建立 TCP + h2 连接，流窗口 64 KiB、连接窗口 1 MiB。"""
        if self._connected and self._sock is not None:
            return
        self._connect_error = None
        try:
            sock = socket.create_connection((self._host, self._port), timeout=5)
            sock.settimeout(None)
        except OSError as exc:
            self._connect_error = f"连接发送端 {self._host}:{self._port} 失败: {exc}"
            raise
        config = H2Configuration(
            client_side=True,
            header_encoding="utf-8",
            validate_outbound_headers=False,
            normalize_outbound_headers=True,
        )
        conn = H2Connection(config=config)
        conn.initiate_connection()
        # 让后续新建流的初始流窗口恰为 64 KiB（设置只影响之后打开的流），
        # 这样每路流最多暂存 64 KiB 未消费正文，由流级流控硬性保证
        conn.update_settings({SettingCodes.INITIAL_WINDOW_SIZE: MAX_BUFFERED})
        # 连接级窗口抬高到 1 MiB：多路共享，避免与单流 64 KiB 上限互相挤占
        conn.increment_flow_control_window(CONNECTION_WINDOW - 65535, None)
        sock.sendall(conn.data_to_send())

        self._sock = sock
        self._conn = conn
        self._connected = True
        self._next_stream_id = 1
        self._reader = threading.Thread(
            target=self._read_loop, name="h2-reader", daemon=True
        )
        self._reader.start()
        self._note(f"已建立到 {self._host}:{self._port} 的单条 h2 连接，"
                   f"初始流窗口={MAX_BUFFERED}，连接窗口={CONNECTION_WINDOW}")

    def _flush_locked(self) -> None:
        data = self._conn.data_to_send()
        if data:
            self._sock.sendall(data)

    # ------------------------------------------------------------------ 开流
    def _open_stream_locked(
        self,
        file_name: str,
        paused: bool,
        *,
        role: str = "request",
        source: str | None = None,
        group_id: int | None = None,
        push_companion: str | None = None,
    ) -> int:
        stream_id = self._next_stream_id
        self._next_stream_id += 2
        state = StreamState(
            stream_id=stream_id,
            file_name=file_name,
            paused=paused,
            role=role,
            source=source,
            group_id=group_id,
        )
        if not paused:
            # 运行态：立即打开落盘文件句柄并开始增量哈希
            state.output_path = os.path.join(
                self._download_dir, f"stream-{stream_id}-{file_name}"
            )
            state._fh = open(state.output_path, "wb")
            state._hasher = hashlib.sha256()
        self._streams[stream_id] = state
        headers = [
            (":method", "GET"),
            (":path", f"/files/{file_name}"),
            (":scheme", "http"),
            (":authority", f"{self._host}:{self._port}"),
        ]
        if push_companion:
            # 请发送端在同一连接上为本流预推配套制品
            headers.append(("x-push-companion", push_companion))
        self._conn.send_headers(stream_id, headers, end_stream=True)
        self._flush_locked()
        self._note(f"流 {stream_id} 请求 {file_name}（"
                   f"{'暂停启动' if paused else '自动消费'}，role={role}"
                   + (f"，请求预推 {push_companion}" if push_companion else "")
                   + "）")
        return stream_id

    def start_demo(self) -> dict:
        """在同一条连接上开两路：file-a 自动消费，file-b 暂停启动。"""
        with self._lock:
            if self._demo_started:
                return self.status()
            self._ensure_connection()
            self._open_stream_locked(DEMO_FILES[0], paused=False)
            self._open_stream_locked(DEMO_FILES[1], paused=True)
            self._demo_started = True
            return self.status()

    def start_group(self, primary_file: str = PRIMARY_FILE,
                    companion_file: str = COMPANION_FILE,
                    request_push: bool = True) -> dict:
        """启动唯一一组取件：请求 file-a，并请发送端 PUSH_PROMISE 预推 file-b。"""
        with self._lock:
            if self._group is not None:
                raise GroupExistsError("一次只跑一组，请先复位当前取件组")
            if primary_file not in DEMO_FILES or companion_file not in DEMO_FILES:
                raise ValueError(f"未知文件 {primary_file}/{companion_file}")
            self._ensure_connection()
            group = CompanionGroup(
                group_id=self._next_group_id,
                companion_file=companion_file,
            )
            self._next_group_id += 1
            self._group = group
            group.primary_stream_id = self._open_stream_locked(
                primary_file,
                paused=False,
                role="request",
                group_id=group.group_id,
                push_companion=companion_file if request_push else None,
            )
            self._note(f"取件组 {group.group_id} 启动：流 {group.primary_stream_id} "
                       f"下载 {primary_file}，"
                       + (f"预推配套制品 {companion_file}" if request_push
                          else "未请求预推"))
            return self.status()

    def open_stream(self, file_name: str) -> dict:
        """取消后验证连接仍可用：在同一连接上再开一路新流。"""
        with self._lock:
            if file_name not in DEMO_FILES:
                raise ValueError(f"未知文件 {file_name}")
            self._ensure_connection()
            stream_id = self._open_stream_locked(file_name, paused=False)
            state = self._streams[stream_id]
            return state.snapshot(
                self._stream_inbound_window_locked(state)
            )

    # ------------------------------------------------------------------ 取件
    def fetch_companion(self) -> dict:
        """点「取配套制品」：按推送在传 / 已有校验副本 / 立即 GET 的优先级取件。"""
        with self._lock:
            group = self._group
            if group is None:
                raise GroupNotFoundError("请先启动取件组")
            state = self._current_companion_state_locked(group)

            # 1) 已有校验通过的副本：直接用，不再开流
            if group.validated:
                group.note = f"复用已校验通过的副本（来源 {group.used_source}），未另开流"
                self._note(f"取件组 {group.group_id}：{group.note}")
                return self.status()

            if not self._connected or self._conn is None:
                # 连接已断开：不另建连接，明确提示取件失败
                group.fetch_started = True
                self._set_group_failed_locked(
                    group, "取件失败：h2 连接已断开"
                )
                return self.status()

            group.fetch_started = True
            # 2) 本次推送已被取用且仍在传：接着收，不另开流
            if (state is not None and state.adopted and state.status == "open"
                    and state.role == "push" and not state.discard):
                group.status = "receiving_push"
                group.note = "本次推送仍在传输，继续接收该推送"
                self._resume_for_fetch_locked(state)
                self._note(f"取件组 {group.group_id}：{group.note}"
                           f"（流 {state.stream_id}）")
                return self.status()
            # 3) 推送已在缓冲且尚未取用：立即取用并接着收
            if (state is not None and state.role == "push"
                    and state.status == "open" and not state.discard
                    and not state.adopted):
                self._adopt_push_locked(group, state)
                return self.status()

            # 3b) 本次推送已传完且校验通过：直接取用这个副本，不另开流
            if (state is not None and state.role == "push"
                    and state.status == "completed" and state.sha256_match
                    and not state.discard and not state.adopted):
                state.adopted = True
                state.source = "push"
                group.push_stream_id = state.stream_id
                group.used_source = "push"
                group.validated = True
                group.status = "completed"
                group.error = None
                group.note = "复用本次推送已校验通过的副本（来源 PUSH_PROMISE），未另开流"
                self._note(f"取件组 {group.group_id}：{group.note}")
                return self.status()

            # 4) 已有普通 GET 在途/已发起：同组不再另开流
            if group.get_attempted:
                if group.status == "failed":
                    group.note = "该组取件已失败，同组重复点击不再另开流"
                else:
                    group.note = "普通 GET 已发起，同组重复点击不再另开流"
                self._note(f"取件组 {group.group_id}：{group.note}")
                return self.status()

            # 5) 两者都没有：立即在同一连接发普通 GET
            self._note(f"取件组 {group.group_id}：无在传推送、无已校验副本，"
                       f"立即在同一连接发普通 GET")
            self._start_companion_get_locked(
                group, reason="fetch", auto_retry=False
            )
            return self.status()

    def _current_companion_state_locked(
        self, group: CompanionGroup
    ) -> StreamState | None:
        """返回该组当前与配套制品相关的流（优先仍在传/已用推送，其次 GET）。"""
        candidates: list[StreamState] = []
        if group.push_stream_id is not None:
            state = self._streams.get(group.push_stream_id)
            if state is not None:
                candidates.append(state)
        if group.get_stream_id is not None:
            state = self._streams.get(group.get_stream_id)
            if state is not None:
                candidates.append(state)
        for state in candidates:
            if state.status == "open":
                return state
        return candidates[-1] if candidates else None

    def _adopt_push_locked(self, group: CompanionGroup,
                           state: StreamState) -> None:
        """取用本次推送：转为运行态、消费缓冲并继续收剩余 DATA。"""
        state.adopted = True
        state.source = "push"
        group.push_stream_id = state.stream_id
        group.used_source = "push"
        group.status = "receiving_push"
        group.note = "本次推送仍在传输，已取用该推送继续接收"
        state.paused = False
        self._ensure_output_locked(state)
        self._note(f"取件组 {group.group_id}：取用流 {state.stream_id} 的推送，"
                   f"先消费缓冲 {len(state.buffered)} 字节，不另开流")
        self._consume_buffer_locked(state)
        if state.ended and state.status == "open":
            self._finalize_locked(state)
        else:
            self._note(f"取件组 {group.group_id}：沿推送流继续接收剩余 DATA")
        return

    def _resume_for_fetch_locked(self, state: StreamState) -> None:
        state.paused = False
        self._ensure_output_locked(state)
        self._consume_buffer_locked(state)
        if state.ended and state.status == "open":
            self._finalize_locked(state)

    def _ensure_output_locked(self, state: StreamState) -> None:
        if state._fh is not None:
            return
        state.output_path = os.path.join(
            self._download_dir, f"stream-{state.stream_id}-{state.file_name}"
        )
        state._fh = open(state.output_path, "wb")
        state._hasher = hashlib.sha256()

    def _start_companion_get_locked(
        self, group: CompanionGroup, reason: str, auto_retry: bool,
        note: str | None = None,
    ) -> None:
        """在同一连接上为配套制品发普通 GET。

        一旦发起，本次取件组后续才到的推送都会被丢弃（未结束则 RST_STREAM）。
        """
        if group.get_attempted and not auto_retry:
            return
        if not self._connected or self._conn is None:
            # 不因取件而重连：连接已断开就直接判失败
            self._set_group_failed_locked(group, "取件失败：h2 连接已断开")
            return
        group.get_attempted = True
        if auto_retry:
            group.auto_retried = True
        stream_id = self._open_stream_locked(
            group.companion_file,
            paused=False,
            role="companion_get",
            source="get",
            group_id=group.group_id,
        )
        group.get_stream_id = stream_id
        group.status = "fetching_get"
        group.used_source = "get"
        if note is None:
            note = ("推送被重置，已自动改走普通 GET 补取"
                    if reason == "push_reset" else
                    "推送 SHA-256 校验失败，已自动改走普通 GET 补取"
                    if reason == "push_hash_mismatch" else
                    "无在传推送、无已校验副本，已立即发普通 GET")
        group.note = note
        self._note(f"取件组 {group.group_id}：流 {stream_id} 发起普通 GET，"
                   f"{note}；随后才到的推送将丢弃")

    def _set_group_failed_locked(self, group: CompanionGroup,
                                 message: str) -> None:
        if group.validated:
            return
        group.status = "failed"
        group.error = message
        group.note = "取件失败"
        self._note(f"取件组 {group.group_id} 取件失败：{message}")

    def _discard_late_push_locked(self, group: CompanionGroup,
                                  state: StreamState) -> None:
        """取件已改走普通 GET 后才到的推送：丢弃，流未结束就取消它。"""
        state.discard = True
        state.paused = False
        state.buffered.clear()
        if state.status == "open" and self._conn is not None:
            try:
                self._conn.reset_stream(
                    state.stream_id, error_code=ErrorCodes.CANCEL
                )
                self._flush_locked()
                self._note(f"取件组 {group.group_id}：丢弃随后到达的推送流 "
                           f"{state.stream_id}，已发 RST_STREAM")
            except (StreamClosedError, KeyError, OSError):
                self._note(f"取件组 {group.group_id}：随后到达的推送流 "
                           f"{state.stream_id} 无法取消，丢弃其数据")
        state.status = "canceled"
        state.error = "取件已改走普通 GET，本次推送被丢弃"

    # ------------------------------------------------------------------ 动作
    def resume(self, stream_id: int) -> dict:
        """继续一路暂停的流：先消费已缓冲数据，再沿原流接收剩余部分。"""
        with self._lock:
            state = self._streams.get(stream_id)
            if state is None:
                raise KeyError(stream_id)
            if not state.paused:
                return self.status()
            state.paused = False
            self._ensure_output_locked(state)
            self._note(f"流 {stream_id} 继续：先消费缓冲 {len(state.buffered)} 字节")
            self._consume_buffer_locked(state)
            # 暂停期间对端可能已经发完 END_STREAM，直接收尾
            if state.ended and state.status == "open":
                self._finalize_locked(state)
            return self.status()

    def cancel(self, stream_id: int) -> dict:
        """取消一路流：RST_STREAM + 释放缓冲和文件句柄，连接保持。

        对端的 PUSH_PROMISE 流也支持取消（页面上的推送流不提供取消按钮，
        但接口与测试需要用它模拟「推送被重置」）。
        """
        with self._lock:
            state = self._streams.get(stream_id)
            if state is None:
                raise KeyError(stream_id)
            if state.status != "open":
                # 已完成或已取消的流不能再取消
                return self.status()
            group = self._group
            try:
                self._conn.reset_stream(stream_id, error_code=ErrorCodes.CANCEL)
                self._flush_locked()
            except (StreamClosedError, KeyError):
                pass
            self._release_stream_locked(state, canceled=True)
            self._note(f"流 {stream_id} 已取消：RST_STREAM 已发送，缓冲/句柄已释放，"
                       f"连接保持可用")
            # 用户手动取消配套制品相关流时，取件组随之失败
            if (group is not None and not group.validated
                    and stream_id == group.get_stream_id):
                self._set_group_failed_locked(group, "配套制品的普通 GET 被手动取消")
            return self.status()

    def reset_demo(self) -> dict:
        """彻底复位：关连接、释放所有流，下一次启动会新建连接并重开取件组。"""
        with self._lock:
            self._teardown_locked()
            self._streams.clear()
            self._demo_started = False
            self._group = None
            self._note("演示已复位")
            return self.status()

    def _release_stream_locked(self, state: StreamState, canceled: bool) -> None:
        if state._fh is not None:
            state._fh.close()
            state._fh = None
        buffered_len = len(state.buffered)
        state.buffered.clear()
        state._hasher = None
        if canceled:
            state.status = "canceled"
        self._note(f"流 {state.stream_id} 释放 {buffered_len} 字节缓冲"
                   + ("及文件句柄" if canceled else ""))

    def _teardown_locked(self) -> None:
        for state in self._streams.values():
            if state._fh is not None:
                state._fh.close()
                state._fh = None
        self._connected = False
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
        self._sock = None
        self._conn = None
        self._wakeup.set()

    def _fail_group_on_disconnect_locked(self, reason: str) -> None:
        """取件期间连接断开：未取到已校验副本的组标记为取件失败。

        取件动作尚未开始时（只是启动了取件组），连接断开不算取件失败，
        页面只显示连接错误；点取件时会立即提示取件失败。
        """
        group = self._group
        if group is None or group.validated:
            return
        if group.fetch_started or group.get_attempted:
            if group.status in ("started", "receiving_push", "fetching_get"):
                self._set_group_failed_locked(
                    group, f"取件期间连接断开：{reason}"
                )

    # ------------------------------------------------------------------ 消费
    def _consume_buffer_locked(self, state: StreamState) -> None:
        """把缓冲 DATA 落盘、更新哈希，并按消费量回 WINDOW_UPDATE。

        调 h2 的 acknowledge_received_data 会同时补充连接级与流级接收窗口。
        """
        if not state.buffered:
            return
        payload = bytes(state.buffered)
        state.buffered.clear()
        state._fh.write(payload)
        state._fh.flush()
        state._hasher.update(payload)
        state.consumed += len(payload)
        self._conn.acknowledge_received_data(len(payload), state.stream_id)
        self._flush_locked()
        self._note(f"流 {state.stream_id} 消费 {len(payload)} 字节，"
                   f"累计 {state.consumed}，窗口已归还")

    def _finalize_locked(self, state: StreamState) -> None:
        """流正常结束后的收尾：关句柄、整文件 SHA-256 比对。

        END_STREAM 可能表示「文件已传完」，也可能是对端发来的空响应（如 404）。
        内容长度不符时判为失败，交给取件组走补取/失败流程。
        """
        if state._fh is not None:
            state._fh.close()
            state._fh = None
        digest = state._hasher.hexdigest() if state._hasher else ""
        state._hasher = None
        length_mismatch = (
            state.total is not None and state.consumed != state.total
        )
        state.sha256_match = (
            state.expected_sha256 is not None
            and digest == state.expected_sha256
            and not length_mismatch
        )
        if state.status == "failed":
            # 响应头已判失败（如非 200），保留原错误
            pass
        elif length_mismatch:
            state.status = "failed"
            state.error = (f"内容长度不符：收到 {state.consumed} 字节，"
                           f"期望 {state.total}")
        else:
            state.status = "completed"
        self._note(
            f"流 {state.stream_id} 完成：消费 {state.consumed} 字节，"
            f"SHA-256 {'一致' if state.sha256_match else '不一致'} "
            f"({digest[:16]}…)"
        )
        self._on_stream_finalized_locked(state)

    def _on_stream_finalized_locked(self, state: StreamState) -> None:
        """校验完成后推进取件组状态（推送/GET 的成败与自动补取）。"""
        group = self._group
        if group is None or state.role not in ("push", "companion_get"):
            return
        if state.group_id is not None and state.group_id != group.group_id:
            return
        if group.validated:
            # 该组已经有「已取用且校验通过」的副本，后续迟到的完成事件不覆盖来源
            return

        if state.sha256_match:
            if state.role == "push" and not state.adopted:
                # 未被取用的推送完成了，只作为候选副本，不推进取件流程
                return
            if state.role == "push" and group.push_retried:
                # 该推送已判失败并改走 GET，迟到的完成事件不再采用
                return
            if state.role == "companion_get":
                group.get_stream_id = state.stream_id
            else:
                group.push_stream_id = state.stream_id
            group.validated = True
            group.used_source = "push" if state.role == "push" else "get"
            group.status = "completed"
            group.error = None
            group.note = (f"配套制品已取用并通过校验（来源 "
                          f"{'PUSH_PROMISE' if group.used_source == 'push' else '普通 GET'}）")
            self._note(f"取件组 {group.group_id} 取件完成：{group.note}")
            return

        # 校验失败或没有 SHA 信息
        if state.role == "push":
            if not state.adopted:
                # 未被取用的推送校验失败：不影响取件流程
                return
            if group.push_retried:
                # 该推送已判失败并改走 GET，迟到的完成事件不再采用
                return
            # 已取用的推送校验失败：自动补发一次普通 GET
            if not group.auto_retried and group.get_stream_id is None:
                group.push_retried = True
                self._note(f"取件组 {group.group_id}：已取用推送 "
                           f"{state.stream_id} 校验失败，自动补取")
                self._start_companion_get_locked(
                    group, reason="push_hash_mismatch", auto_retry=True
                )
            else:
                self._set_group_failed_locked(
                    group, "推送 SHA-256 校验失败，且已无法再次补取"
                )
        else:
            self._set_group_failed_locked(group, "普通 GET 下载的配套制品校验失败")

    def _on_companion_get_failed_locked(self, state: StreamState,
                                        message: str) -> None:
        group = self._group
        if group is None or state.role != "companion_get":
            return
        if state.group_id is not None and state.group_id != group.group_id:
            return
        if group.validated:
            return
        self._set_group_failed_locked(group, message)

    # ------------------------------------------------------------------ 读循环
    def _read_loop(self) -> None:
        while True:
            with self._lock:
                sock = self._sock
                conn = self._conn
            if sock is None:
                return
            try:
                data = sock.recv(65535)
            except OSError as exc:
                with self._lock:
                    self._connect_error = f"socket 读取失败: {exc}"
                    self._fail_group_on_disconnect_locked(str(exc))
                    self._teardown_locked()
                return
            if not data:
                with self._lock:
                    self._connect_error = "对端关闭了连接"
                    self._fail_group_on_disconnect_locked("对端关闭了连接")
                    self._teardown_locked()
                return
            with self._lock:
                if self._conn is None:
                    return
                try:
                    events = self._conn.receive_data(data)
                except Exception as exc:
                    self._connect_error = f"h2 解析失败: {exc}"
                    self._fail_group_on_disconnect_locked(str(exc))
                    self._teardown_locked()
                    return
                for event in events:
                    try:
                        self._handle_event_locked(event)
                    except Exception:
                        LOG.exception("event handling failed: %s", event)
                try:
                    self._flush_locked()
                except OSError as exc:
                    self._connect_error = f"socket 写入失败: {exc}"
                    self._fail_group_on_disconnect_locked(str(exc))
                    self._teardown_locked()
                    return

    # ------------------------------------------------------------------ 事件
    def _handle_event_locked(self, event) -> None:
        if isinstance(event, ResponseReceived):
            self._on_response_locked(event)
        elif isinstance(event, PushedStreamReceived):
            self._on_push_promise_locked(event)
        elif isinstance(event, DataReceived):
            self._on_data_locked(event)
        elif isinstance(event, StreamEnded):
            self._on_stream_ended_locked(event)
        elif isinstance(event, StreamReset):
            self._on_stream_reset_locked(event)
        elif isinstance(event, WindowUpdated):
            # 窗口变化仅用于唤醒可能的等待者；本客户端的发送动作都在锁内完成
            self._wakeup.set()
            self._wakeup.clear()
        elif isinstance(event, ConnectionTerminated):
            self._connect_error = (
                f"对端终止连接 (error_code={event.error_code})"
            )
            self._fail_group_on_disconnect_locked(self._connect_error)
            self._teardown_locked()

    def _on_response_locked(self, event: ResponseReceived) -> None:
        headers = {k: v for k, v in event.headers}
        state = self._streams.get(event.stream_id)
        if state is None:
            return
        status = headers.get(":status")
        state.total = int(headers.get("content-length", "0")) or None
        state.expected_sha256 = headers.get("x-sha256")
        if status != "200":
            state.status = "failed"
            state.error = f"发送端返回 HTTP {status}"
            # 非 200 不会有正文；关闭可能已打开的落盘句柄、清空缓冲
            self._release_stream_locked(state, canceled=False)
            self._note(f"流 {event.stream_id} 收到响应头 :status={status} "
                       f"大小={state.total}")
            if state.role == "companion_get":
                self._on_companion_get_failed_locked(
                    state, f"普通 GET 返回 HTTP {status}"
                )
            elif state.role == "push" and state.adopted:
                self._on_stream_finalized_locked(state)
            return
        self._note(f"流 {event.stream_id} 收到响应头 :status={status} "
                   f"大小={state.total} role={state.role}")
        if state.role == "push":
            group = self._group
            if group is not None and state.group_id == group.group_id:
                if not state.discard:
                    group.push_stream_id = state.stream_id
                if (group.get_attempted and not group.validated
                        and not state.discard):
                    # 发起 GET 之后才到齐的推送：丢弃，不参与取件
                    self._note(f"取件组 {group.group_id}：推送流 "
                               f"{state.stream_id} 的响应头在普通 GET 之后到达")
                    self._discard_late_push_locked(group, state)
        elif state.role == "companion_get":
            group = self._group
            if group is not None and state.group_id == group.group_id:
                group.get_stream_id = state.stream_id
                if not group.validated:
                    group.status = "fetching_get"
                    group.used_source = "get"

    def _on_push_promise_locked(self, event: PushedStreamReceived) -> None:
        promised = event.pushed_stream_id
        headers = {k: v for k, v in (event.headers or [])}
        path = headers.get(":path", "")
        file_name = path.rsplit("/", 1)[-1] if path else COMPANION_FILE
        group = self._group
        same_group = (
            group is not None
            and event.parent_stream_id == group.primary_stream_id
        )
        state = StreamState(
            stream_id=promised,
            file_name=file_name,
            # 推送先进入「只缓冲不消费」，取件时通常仍在传输
            paused=True,
            role="push",
            source="push",
            group_id=group.group_id if same_group else None,
        )
        self._streams[promised] = state
        if group is not None and same_group:
            group.push_stream_id = promised
            if not group.validated:
                if group.status == "started":
                    group.status = "receiving_push"
                    group.note = "已收到配套制品推送，正在后台缓冲"
                self._note(f"取件组 {group.group_id}：收到 PUSH_PROMISE "
                           f"file={file_name}，推送流 {promised} 先缓冲")
            if group.validated or (group.get_attempted and not group.validated):
                # 已取到并校验通过，或取件已改用普通 GET：本次推送直接丢弃/取消
                self._discard_late_push_locked(group, state)
                return
        else:
            self._note(f"收到无关的 PUSH_PROMISE：流 {promised} "
                       f"file={file_name}（父流 {event.parent_stream_id}），"
                       f"直接取消以免占用连接窗口")
            try:
                if self._conn is not None:
                    self._conn.reset_stream(
                        promised, error_code=ErrorCodes.CANCEL
                    )
                    self._flush_locked()
            except (StreamClosedError, KeyError):
                pass
            state.status = "canceled"
            state.discard = True

    def _on_data_locked(self, event: DataReceived) -> None:
        state = self._streams.get(event.stream_id)
        if state is None:
            return
        if state.status in ("canceled", "completed", "failed"):
            # 已结束/丢弃的流：若 h2 内部流仍开着，归还连接级窗口
            self._ack_if_open_locked(event)
            return
        if state.discard:
            self._ack_if_open_locked(event)
            return
        if state.paused:
            # 暂停：只暂存，不 ack，对端的流窗口随之收缩
            state.buffered.extend(event.data)
            if len(state.buffered) > MAX_BUFFERED:
                # h2 流窗口本身会卡住对端，这里是兜底保护
                state.error = "缓冲超过 64 KiB 上限"
                LOG.error("stream %s buffer overflow", state.stream_id)
            return
        state._fh.write(event.data)
        state._fh.flush()
        state._hasher.update(event.data)
        state.consumed += len(event.data)
        self._conn.acknowledge_received_data(
            event.flow_controlled_length, event.stream_id
        )

    def _ack_if_open_locked(self, event: DataReceived) -> None:
        if self._conn is None:
            return
        h2_stream = self._conn.streams.get(event.stream_id)
        if h2_stream is not None and h2_stream.open:
            self._conn.acknowledge_received_data(
                event.flow_controlled_length, event.stream_id
            )

    def _on_stream_ended_locked(self, event: StreamEnded) -> None:
        state = self._streams.get(event.stream_id)
        if state is None or state.status == "canceled":
            return
        state.ended = True
        if state.discard:
            return
        if state.paused:
            # 边暂停边收到了 END_STREAM：数据仍躺在缓冲里，等取件时消费
            self._note(f"流 {event.stream_id} 数据已到齐（暂停态），"
                       f"缓冲 {len(state.buffered)} 字节等待取用")
            return
        if state.status == "failed":
            # 响应头已判失败（如非 200），错误已记录并已通知取件组
            return
        self._finalize_locked(state)

    def _on_stream_reset_locked(self, event: StreamReset) -> None:
        state = self._streams.get(event.stream_id)
        if state is None:
            return
        if not event.remote_reset:
            return
        if state.status == "canceled" or state.discard:
            return
        if state.status == "completed":
            # 已完成（含已校验通过）的副本不受迟到的 RST 影响
            return
        group = self._group
        was_open = state.status == "open"
        self._release_stream_locked(state, canceled=True)
        state.error = f"对端重置流 (error_code={event.error_code})"
        if state.role == "push":
            if not state.adopted:
                self._note(f"推送流 {state.stream_id} 在取用前被重置")
                if group is not None and not group.validated:
                    self._note(f"取件组 {group.group_id}：本次推送已不可用，"
                               f"取件时将立即改走普通 GET")
                return
            # 已取用的推送被重置：自动补取一次普通 GET
            if (group is not None and not group.validated
                    and not group.auto_retried and group.get_stream_id is None):
                group.push_retried = True
                self._note(f"取件组 {group.group_id}：已取用的推送流 "
                           f"{state.stream_id} 被重置，自动补取")
                self._start_companion_get_locked(
                    group, reason="push_reset", auto_retry=True
                )
            elif group is not None and not group.validated:
                self._set_group_failed_locked(
                    group, "已取用的推送被重置，且无法再次自动补取"
                )
        elif state.role == "companion_get":
            if was_open and group is not None and not group.validated:
                self._set_group_failed_locked(
                    group, "配套制品的普通 GET 被对端重置"
                )
        else:
            self._note(f"流 {state.stream_id} 被对端重置，连接保持可用")

    # ------------------------------------------------------------------ 窗口
    def _stream_inbound_window_locked(self, state: StreamState) -> int:
        """本端作为接收方，该流还能接收多少 DATA（真正的流控余量）。

        注意 h2 的 local_flow_control_window() 是「出站」窗口（本端发送用），
        接收余量要读流对象上的 inbound_flow_control_window。
        """
        if self._conn is None or state.status in ("canceled", "completed"):
            return 0
        h2_stream = self._conn.streams.get(state.stream_id)
        if h2_stream is None:
            return 0
        return h2_stream.inbound_flow_control_window

    # ------------------------------------------------------------------ 状态
    def companion_download_info(self) -> dict | None:
        """已取用且校验通过的配套制品才返回可下载信息。"""
        with self._lock:
            group = self._group
            if group is None or not group.validated:
                return None
            stream_id = (group.push_stream_id if group.used_source == "push"
                         else group.get_stream_id)
            if stream_id is None:
                return None
            state = self._streams.get(stream_id)
            if (state is None or state.status != "completed"
                    or not state.sha256_match or not state.output_path):
                return None
            return {
                "group_id": group.group_id,
                "stream_id": stream_id,
                "file_name": state.file_name,
                "source": group.used_source,
                "output_path": state.output_path,
                "sha256": state.expected_sha256,
                "size": state.consumed,
            }

    def _group_snapshot_locked(self) -> dict | None:
        group = self._group
        if group is None:
            return None
        download = self.companion_download_info()
        return {
            "group_id": group.group_id,
            "companion_file": group.companion_file,
            "status": group.status,
            "note": group.note,
            "error": group.error,
            "used_source": group.used_source,
            "validated": group.validated,
            "get_attempted": group.get_attempted,
            "auto_retried": group.auto_retried,
            "primary_stream_id": group.primary_stream_id,
            "push_stream_id": group.push_stream_id,
            "get_stream_id": group.get_stream_id,
            "downloadable": download is not None,
            "download_stream_id": download["stream_id"] if download else None,
        }

    def status(self) -> dict:
        with self._lock:
            streams = []
            for state in self._streams.values():
                window = self._stream_inbound_window_locked(state)
                streams.append(state.snapshot(window))
            return {
                "connected": self._connected,
                "connect_error": self._connect_error,
                "demo_started": self._demo_started,
                "max_buffered_per_stream": MAX_BUFFERED,
                "connection_inbound_window": (
                    self._conn.inbound_flow_control_window
                    if self._conn is not None else None
                ),
                "group": self._group_snapshot_locked(),
                "streams": streams,
                "logs": list(self._log),
            }
