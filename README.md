# HTTP/2 单连接多路复用流控联调

内网制品站场景的可运行演示：**一条 HTTP/2（明文 h2c）连接并发传输多份文件**，
收发两端均基于 Python [`h2`](https://python-hyper.org/projects/h2/) 库手写，
联调页用 Flask 实现，支持 `docker compose` 一键启动。

## 演示的核心行为

1. 内置两份均 **大于 64 KiB** 的文件（`file-a` 120,000 字节、`file-b` 200,000 字节，
   构建时由 `sender/generate_files.py` 确定性生成并附 SHA-256 清单）。
2. 接收端在**同一条 TCP/h2 连接**上开两路流下载：
   - 流 1（file-a）：自动消费，DATA 到达即写盘并回 `WINDOW_UPDATE`；
   - 流 3（file-b）：**从暂停状态开始**，DATA 只进内存缓冲，不写盘、不回窗口。
3. 接收端**每路最多暂存 64 KiB 未消费正文**——通过把流的初始接收窗口
   （`SETTINGS_INITIAL_WINDOW_SIZE`）设为 65536，由 h2 流控硬性保证，
   暂停流收满 64 KiB 后流窗口耗尽为 0，发送端在该流上阻塞。
4. 停读一路期间，**运维仍可在同一条连接上把另一份文件完整下载**
   （连接级窗口独立于流窗口，多路互不阻塞）。
5. 发送端按 **连接级窗口与流级窗口的最小值**限量读文件、发 DATA，
   绝不窗口外预读；窗口不足时线程挂起等 `WINDOW_UPDATE`。
6. 「继续」沿**原流**消费缓冲、收齐剩余 DATA，做整文件 SHA-256 校验；
   「取消」对该流发 `RST_STREAM`，释放缓冲与文件句柄，**连接保持可用**，
   可立即在同一连接上开新流下载。
7. 页面实时显示每路流的**已消费字节、待消费（缓冲）字节、接收窗口余量和
   SHA-256 校验结果**，并提供已完成文件的下载入口。
8. 运维从联调页取 file-a 时，发送端在**同一条连接**上用 `PUSH_PROMISE`
   预推配套制品 file-b（详见下文「配套制品 PUSH_PROMISE 预推」）。

## 目录结构

```
.
├── docker-compose.yml        # sender + receiver 两个服务
├── sender/
│   ├── Dockerfile
│   ├── requirements.txt      # h2
│   ├── generate_files.py     # 生成两份 >64KiB 文件 + manifest.json
│   └── h2_server.py          # h2c 发送端：连接/流双窗口限量发送
├── receiver/
│   ├── Dockerfile
│   ├── requirements.txt      # flask + h2
│   ├── h2_client.py          # h2c 接收端：单连接多流、64KiB/流缓冲、暂停/继续/取消
│   ├── app.py                # Flask 联调页与 JSON API
│   └── templates/index.html  # 状态面板（自动 1s 轮询）
└── tests/
    ├── e2e_test.py           # 36 项端到端断言
    ├── push_companion_test.py # 92 项 PUSH_PROMISE 取件/补取/丢弃断言
    └── frame_stress_test.py  # 帧级单连接验证 + 4 路并发/取消压力测试
```

## 用 docker compose 启动

```bash
docker compose up --build
# 打开 http://localhost:5000
```

- `sender` 监听容器内 8080（h2c，不对宿主机暴露）；
- `receiver` 监听 5000 并映射到宿主机，页面与 API 都在这里。

页面操作顺序建议：

0. 点 **启动取件组（file-a + 预推 file-b）**，再点 **取配套制品**，
   观察推送流在传时被直接取用、来源标为 PUSH_PROMISE；复位后再次启动，
   若推送尚未到达就点取件，则会立即同连接发普通 GET，晚到的推送被丢弃；
1. 点 **启动演示（同一连接开两路）**；
2. 观察流 3 缓冲撑到 65,536、流接收窗口余量变 0，而流 1 已完成、哈希一致；
3. 点流 3 的 **继续（沿原流收齐）**，文件收齐后 SHA-256 显示一致，可下载；
4. 复位后再启动，点流 3 的 **取消（RST_STREAM）**，再用顶部
   **同连接新开 file-a/file-b 流**，验证连接未断、新流可完整下载。

## 本机不使用 Docker 运行

需要 Python 3.11+，并安装 `h2`、`flask`：

```bash
pip install -r sender/requirements.txt -r receiver/requirements.txt

# 终端 1：发送端
export H2DEMO_DATA_DIR=/tmp/h2demo-data H2DEMO_SENDER_HOST=127.0.0.1 H2DEMO_SENDER_PORT=8080
python sender/generate_files.py
python sender/h2_server.py

# 终端 2：接收端 + 页面
export H2DEMO_SENDER_HOST=127.0.0.1 H2DEMO_SENDER_PORT=8080 \
       H2DEMO_DOWNLOAD_DIR=/tmp/h2demo-downloads
python receiver/app.py
# 打开 http://localhost:5000
```

## 运行测试

```bash
# 端到端（自动起停发送端，含 Flask API 冒烟，36 项断言）
python tests/e2e_test.py

# 配套制品 PUSH_PROMISE 取件专项（92 项断言，含补取/丢弃/失败路径）
python tests/push_companion_test.py

# 帧级抓包 + 4 路并发取消压力测试
python tests/frame_stress_test.py
```

或 `bash tests/run_all.sh` 一次跑全部。

## HTTP API 速览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/api/start` | 单连接开两路（file-a 自动 / file-b 暂停） |
| `POST` | `/api/resume/<stream_id>` | 继续暂停流，沿原流收齐并校验 |
| `POST` | `/api/cancel/<stream_id>` | RST_STREAM 取消，释放缓冲/句柄，连接保持 |
| `POST` | `/api/open` | body `{"file_name":"file-a"}`，同连接新开一路 |
| `POST` | `/api/group/start` | 一次只跑一组：请求 file-a，并请发送端 `PUSH_PROMISE` 预推 file-b |
| `POST` | `/api/group/fetch` | 取配套制品：推送在传就接着收 / 复用已校验副本 / 否则立即同连接 GET |
| `POST` | `/api/reset` | 关闭连接、清空所有流与取件组，下次启动重新建连 |
| `GET` | `/api/status` | 全部流的消费/缓冲/窗口/哈希状态、取件组状态与事件日志 |
| `GET` | `/download/<stream_id>` | 下载该流落盘的完整文件 |
| `GET` | `/download/companion` | 仅当配套制品已取用且校验通过时可下载（`Content-Disposition` 标明来源） |

## 配套制品 PUSH_PROMISE 预推

运维从联调页下载 file-a 时，发送端在**同一条 HTTP/2 连接**上通过
`PUSH_PROMISE` 提前推送配套制品 file-b（推送流使用偶数号，发送端在响应
file-a 之前先发 `PUSH_PROMISE`，随后两个流并发传输）。

| 场景 | 行为 |
| --- | --- |
| 点「取配套制品」时本次推送仍在传 | 取用该推送流：先把 64 KiB 缓冲消费落盘，再沿原流收齐；**不另开流** |
| 已有校验通过的副本（推送或 GET） | 直接复用，**不另开流** |
| 推送还没到、也不存在已校验副本 | 立即在**同一连接**发普通 GET，并丢弃随后才到的本次推送（未结束则 `RST_STREAM`） |
| 已取用的推送被重置 | 自动补发一次普通 GET |
| 已取用的推送 SHA-256 校验失败 | 自动补发一次普通 GET |
| 同组重复点取用 | 不再开新流，沿用当前副本/在途 GET |
| 普通 GET 失败（非 200 / 被重置） | 组状态置为 `failed`，页面提示取件失败 |
| 取件期间连接断开 | 组状态置为 `failed`，页面提示取件失败 |
| 原有 file-a 下载 | 与取件并发进行，互不影响 |

- 推送流同样受「每流 64 KiB 未消费缓冲」约束：未取用前只进缓冲、不回窗口，
  因此它稳定地停在 64 KiB，取件时再按流控窗口继续拉取。
- 页面与 `/api/status` 会标出每个流的 `role`（`push` / `companion_get` /
  `request`）与 `source`（`push` / `get`）；下载入口只对「已取用且校验通过」
  的配套制品开放，并注明来源是 PUSH_PROMISE 还是普通 GET。

## 关键设计说明

- **每流 64 KiB 上限怎么保证**：接收端在 h2 握手时下发
  `SETTINGS_INITIAL_WINDOW_SIZE = 65536`（仅对之后新建的流生效），
  暂停期间不调用 `acknowledge_received_data`，对端的可发送配额随 DATA 递减到 0。
- **连接窗口为何是 1 MiB**：连接级接收窗口为多路共享，必须大于单流上限，
  否则两路会互相挤占配额；单路 64 KiB 的约束仍完全由流窗口保证。
- **发送端双窗口取 min**：每轮先读
  `outbound_flow_control_window`（连接级）与 `local_flow_control_window(id)`（流级），
  按二者最小值决定本次 `read()` 与 `send_data()` 的块大小，窗口为 0 时
  释放锁、等待 `WindowUpdated` 事件唤醒。
- **窗口读数口径**：接收端页面的「流接收窗口余量」读取 h2 流对象的
  `inbound_flow_control_window`（接收视角）；注意 h2 的
  `local_flow_control_window()` 是发送视角的出站窗口，二者含义不同。
- **取消的释放语义**：发送端收到 `RST_STREAM` 后停止该流线程、关闭文件句柄；
  接收端清空 `bytearray` 缓冲、关闭落盘句柄，连接与其余流不受影响。
