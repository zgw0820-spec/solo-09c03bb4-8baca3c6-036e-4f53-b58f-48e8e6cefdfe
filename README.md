# MPTCP 双专线发送端演练（FastAPI）

网管核对“双专线传制品、断一路后哪些字节换路补发”的演练页。应用级模拟
MPTCP 发送端的两级确认与换路补发，**不是内核 MPTCP**，但完整呈现题目要求
的确认、窗口、回收与补发语义。

## 一、模型与两级确认

| 层级 | 确认 | 作用 |
|------|------|------|
| 子流级 | 各子流自己的 **TCP ACK**（累积，独立 TCP 序号空间） | 只释放**该子流自己**的发送窗口，推进 `snd_una` |
| 连接级 | **DATA_ACK**（累积，按数据序号 DSN） | 表示对端在 MPTCP 层收齐数据 |

**正文（payload）字节回收条件（两级都满足）**：
某 DSN 区间收到覆盖它的 DATA_ACK，并且**所有发过该字节、当前在线**的子流
都已在 TCP 层确认过，才能从 32 KiB 正文缓存中回收。只有 DATA_ACK、或只有
TCP ACK，都不会回收。

**断流补发**：断开某路时，把该路“已发送但尚未获 DATA_ACK”的 DSN 区间
交给另一路补发——

- 数据序号 **DSN 沿用原值**（对端按 DSN 去重/重组）；
- TCP 序号与发送窗口**用补发路自己的**；
- 补发复用原 payload 字节（引用计数，不复制数据），缓存余量不被额外占用；
- 补发路窗口不足时先进入补发队列，待其 TCP ACK 腾出窗口后自动发出。

## 二、发送记录管理（长程演练优化）

长时间演练下段表会无限增长，导致每个 TCP ACK 都要重扫全部历史段、
网页也要重绘整张段表。发送记录改为**三段式存储**，每条子流每个代次独立：

| 存储 | 内容 | 生命周期 |
|------|------|----------|
| `unacked` 队列（`deque`） | 已发送、未获本路 TCP ACK 的段 | 常驻内存，数量只受本路发送窗口约束，天然有界 |
| `recent_acked` 队列 | 最近确认的 50 段（单页大小 `PAGE_CAP`） | 常驻内存，`maxlen=50` 自动淘汰 |
| 本地归档（JSONL，每代一个文件） | 更早的已确认段，按发送次序顺序追加 | 落盘，分页时只读所需行，不装载完整段表 |

要点：

- **常驻内存段数只随“未获 TCP ACK 的段数 + 单页大小（50）”增长**，
  与历史总发送量无关；
- **TCP ACK 只从 `unacked` 队首顺序弹出**被累积确认覆盖的段
  （段按 TCP 序号次序入队），不再扫描任何已确认历史段；
- 两级确认、窗口、缓存回收、断线补发等语义与旧版完全一致；
- 每个段在本代内有单调发送次序编号 `seq`，分页基于 `seq`，
  **新发送只追加、不挤动历史页**；ACK 只更新段的确认标记；
- 断开期间该路段表与归档**仍可翻查**；重连清空该路旧段表（归档销毁）；
  重置清空两路。分页游标携带 `epoch`（单调纪元）+ `incarnation`（代次），
  重连/重置后旧游标返回 **409** 提示失效，前端自动回第 1 页。

## 三、目录结构

```
app/
  engine.py            # MPTCP 发送端模拟引擎（两级确认/窗口/补发/回收/三段式段存储）
  main.py              # FastAPI 路由（默认全量 + compact 紧凑 + 分段翻页）
  static/index.html    # 单页演练界面（增量更新，不重绘整表）
tests/test_drill.py    # 原有 7 个端到端测试（两级确认/补发/回收，默认全量 API）
tests/test_segments.py # 13 个新功能测试（紧凑响应/分页/归档/有界常驻/失效游标）
scripts/demo_http.py   # 仅用标准库、对真实 HTTP 服务跑的两级确认演练
scripts/demo_longrun.py# 长程演练：紧凑体积稳态、翻页、ACK 标记、重连/重置游标
data/archive/          # 运行期段归档 JSONL（已 gitignore，compose 挂载命名卷）
Dockerfile
docker-compose.yml
requirements.txt
run.sh                 # 无 Docker 时的本地启动脚本
```

## 四、启动

### Docker Compose（推荐交付方式）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
# 段归档写入命名卷 mptcp-archive（容器内 /srv/data），可用 MPTCP_ARCHIVE_DIR 覆盖
```

### 本地直接运行（无 Docker 环境）

```bash
./run.sh                 # 自动建 .venv、装依赖、起 uvicorn
# 或手动：
python3 -m venv .venv
.venv/bin/python /tmp/get-pip.py    # 若系统 venv 缺 ensurepip
.venv/bin/pip install -r requirements.txt
.venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 五、HTTP 接口

| 方法 | 路径 | 说明 |
|------|------|------|
| GET  | `/api/state` | 全量状态（默认带完整段表，与旧版一致） |
| GET  | `/api/state?compact=1&page=1&page_size=50` | 紧凑响应：每路只带一页段（≤50）+ 段存储摘要，**不含完整段表** |
| GET  | `/api/subflow/{A\|B}/segments?page=&page_size=&incarnation=&epoch=` | 按发送次序分页翻查本代全部记录（含归档）；游标过期返回 409 |
| POST | `/api/write` | `{"size": 2048}` 分段写入制品，自动调度发送（支持 `?compact=1`） |
| POST | `/api/subflow/{A\|B}/disconnect` | 断开一路，在途未确认区间移交补发（记录保留可查） |
| POST | `/api/subflow/{A\|B}/reconnect` | 重连，新代次/新 ISS/窗口重置，清空该路旧段表 |
| POST | `/api/subflow/{A\|B}/tcp-ack` | `{"ack_no": n}` 子流级累积 TCP ACK |
| POST | `/api/data-ack` | `{"ack_dsn": n}` 连接级累积 DATA_ACK |
| POST | `/api/reset` | 重置演练（清空两路段表与归档，所有旧游标失效） |

- 所有操作类接口都支持 `compact` / `page` / `page_size` 查询参数；
- `page_size` 服务端强制 `1..50`，越界由参数校验拦截（422）；页码越界返回 400；
- **默认（不带 `compact`）响应仍返回完整段表**，向后兼容。

## 六、页面展示内容

- 连接级：`write_nxt`、`DATA_ACK`、`reclaim_base`、缓存已用/余量（32 KiB）、
  待发区间、补发队列；
- 每路子流：在线状态/代次/纪元、累计 TCP ACK 字节、累计发送、代发补发字节、
  `snd_una`/`send_nxt`、窗口占用与余量、本路在途 DSN 区间、
  段存储摘要（总段数/未确认/常驻已确认/归档数）；
- 段表按页展示（每页 50 段，上一页/下一页），面板骨架只建一次、
  统计与事件就地更新，段表以 `seq` 为键增量 diff——ACK 只改确认标记、
  新发送只追加，不重绘整张表；游标失效时黄色提示并自动回第 1 页；
- 事件流：写入、发送、补发、TCP ACK、DATA_ACK、回收、断流、重连全程留痕。

## 七、测试

```bash
.venv/bin/python tests/test_drill.py          # 原有 7 个端到端测试
.venv/bin/python tests/test_segments.py       # 新增 13 个段存储/分页/游标测试
.venv/bin/python -I scripts/demo_http.py      # 对已启动服务跑两级确认演练
.venv/bin/python -I scripts/demo_longrun.py   # 对已启动服务跑长程演练与翻页
```

关键参数（`app/engine.py`）：正文缓存上限 `BUFFER_LIMIT=32 KiB`、
段大小 `DEFAULT_MSS=2048`、每路窗口 `DEFAULT_WIN=8 KiB`、初始 DSN `4000`、
A/B 两路 TCP 初始序号 `1000/2000`、单页上限 `PAGE_CAP=50`、
归档目录由环境变量 `MPTCP_ARCHIVE_DIR` 决定（默认 `data/archive`）。
