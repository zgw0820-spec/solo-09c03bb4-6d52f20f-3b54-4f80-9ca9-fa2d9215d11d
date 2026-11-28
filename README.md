# 块写入主备双路径（FastAPI + 共享盘模拟器）

按块号读写 4 KiB 数据，写入携带请求号（`request_id`）。主路超时切备路，
两路都超时返回「结果未明」，同一块仍可继续写；后接单的同块写入一旦落盘，
迟到的旧写不能覆盖它。重送沿用原接单顺序：已落盘返回原回执，从未落盘且被
新写取代报「已取代」，同号异内容报「冲突」。

## 结构

```
compose
├── api       :8080   对外读写接口 + 主备路由 + 接单日志/回执
├── primary   :8201   写盘路径模拟器（写延迟 / 回执延迟 / 读延迟 / 下线）
├── replica   :8202   同上
└── blockdata 卷      三个服务共享：模拟器共用同一块盘，api 在同盘持久化接单日志和回执
```

代码：`app/api.py`（对外接口与路由）、`app/simulator.py`（路径模拟器）、
`app/storage.py`（共享盘上的接单、提交、回执语义）、`app/fsutil.py`
（fsync + 原子替换、flock 跨进程锁）。

## 语义要点

1. **接单顺序在尝试路径之前分配。** 服务第一次见到某 `request_id` 时，
   在 `state/seq.json` 分配一个单调递增的 `accept_seq` 并写接单日志；
   之后所有重送都复用它。因此「谁后接单」与「哪条路先完成」完全解耦。
2. **落盘时按顺序裁决。** 模拟器在每块锁内比较本次写的 `accept_seq`
   与块元数据中当前属主的 `accept_seq`：更大则落盘并成为新属主；相等且
   同一请求则幂等确认；更小则拒绝，返回 `409 superseded`。迟到的旧写在
   盘这一层就无法覆盖新写，不依赖服务端时序。
3. **回执是落盘后的持久凭证。** 提交临界区内、块元数据持久化之后写
   `state/receipts/<hash>.json`，先写者胜、之后永不改写。它带上原始的
   `accept_seq`、内容 SHA-256、`committed_at`、`committed_by`。HTTP 回执
   超时丢失后，重送仍能拿到逐字节相同的原回执。
4. **两路都超时 = 结果未明**（HTTP 504，`status: "unknown"`）。写可能稍后
   落盘；此时同块可立即接新写。新写落盘后，迟到旧写在盘上被拒，重送旧请求
   得到「已取代」。
5. **两路都不可达**（连接失败 / 503，请求根本没送达）报 503
   `status: "unavailable"`，可安全重试。

## 启动

```bash
docker compose up --build
```

服务自检（三个进程共享一个临时目录，和 Compose 同一拓扑）：

```bash
bash scripts/selfcheck.sh
# 已有栈时：bash scripts/selfcheck.sh external   (或设 API/PRIMARY/REPLICA 环境变量)
```

单元/端到端测试（真实 uvicorn 模拟器进程 + 进程内 api）：

```bash
python3 -m pip install -r requirements-dev.txt
python3 -m pytest tests -q
```

## 延迟注入（模拟器管理接口）

```bash
# 主路写盘慢 2.5 s（请求到达后、写盘前等待；超时后请求仍会落盘）
curl -s -X POST localhost:8201/admin/delay \
  -H 'content-type: application/json' \
  -d '{"write_delay_ms": 2500}'

# 备路回执慢 2.5 s（已经落盘，但 HTTP 响应迟到；可制造回执丢失）
curl -s -X POST localhost:8202/admin/delay \
  -H 'content-type: application/json' -d '{"ack_delay_ms": 2500}'

# 主路读慢 2.5 s，观察读切换
curl -s -X POST localhost:8201/admin/delay -H 'content-type: application/json' \
  -d '{"read_delay_ms": 2500}'

# 整体下线某条路 / 复位
curl -s -X POST localhost:8201/admin/delay -H 'content-type: application/json' -d '{"down": true}'
curl -s -X POST localhost:8201/admin/reset
```

`write_delay_ms` 与 `ack_delay_ms` 互相独立：前者在碰盘前等待（制造迟到写），
后者在提交与回执都已持久化后等待（制造「写成功但回执超时」）。
也可用环境变量 `WRITE_DELAY_MS` / `ACK_DELAY_MS` / `READ_DELAY_MS` /
`SIM_DOWN=1` 在启动时设定。

服务端超时预算可运行时调整：

```bash
curl -s -X POST localhost:8080/admin/timeouts -H 'content-type: application/json' \
  -d '{"primary_timeout_ms": 300, "replica_timeout_ms": 300}'
```

## API 调用示例

数据为 4 KiB 整块，base64 编码。生成测试块：

```bash
DATA=$(python3 - <<'EOF'
import base64
print(base64.b64encode(b"block-42" * 512).decode())   # 4096 字节
EOF
)
```

### 写（带请求号）

```bash
curl -s -X PUT localhost:8080/blocks/42 \
  -H 'content-type: application/json' \
  -d "{\"request_id\":\"w-001\",\"data_b64\":\"$DATA\"}"
```

成功（主路）：

```json
{
  "status": "committed",
  "block_no": 42,
  "request_id": "w-001",
  "accept_seq": 1,
  "route": "primary",
  "replayed": false,
  "already_landed": false,
  "receipt": {
    "receipt_version": 1,
    "request_id": "w-001",
    "block_no": 42,
    "accept_seq": 1,
    "content_sha256": "…",
    "size": 4096,
    "committed_at": "2026-11-28T…",
    "committed_by": "primary"
  },
  "attempts": [{"route": "primary", "outcome": "committed", "elapsed_ms": 3.1}]
}
```

主路超时切备路时 `route` 为 `replica`，`attempts` 里能看到
`primary: timeout`、`replica: committed`。

### 读回

```bash
curl -s localhost:8080/blocks/42
```

返回 `data_b64`、`sha256`、`size`、`request_id`、`accept_seq`、
`committed_by`、`read_route`，以及响应头 `X-Read-Route` /
`X-Content-Sha256` / `X-Accept-Seq`。请求主路超时会自动切备路；两路都不可达
返回 503，两路都无此块返回 404。

### 两路都超时（结果未明）

```bash
# 先让两条路都变慢、并缩短服务超时
curl -s -X POST localhost:8201/admin/delay -H 'content-type: application/json' -d '{"write_delay_ms":1500}'
curl -s -X POST localhost:8202/admin/delay -H 'content-type: application/json' -d '{"write_delay_ms":1500}'
curl -s -X POST localhost:8080/admin/timeouts -H 'content-type: application/json' -d '{"primary_timeout_ms":300,"replica_timeout_ms":300}'

curl -s -i -X PUT localhost:8080/blocks/43 -H 'content-type: application/json' \
  -d "{\"request_id\":\"w-old\",\"data_b64\":\"$DATA\"}"
# HTTP/1.1 504
# {"status":"unknown","accept_seq":2,"message":"the write may still land later; …"}
```

同一块立即可以接新写（新写后接单，序号更大）：

```bash
DATA2=$(python3 -c "import base64;print(base64.b64encode((b'block-43-new'*342)[:4096]).decode())")
curl -s -X PUT localhost:8080/blocks/43 -H 'content-type: application/json' \
  -d "{\"request_id\":\"w-new\",\"data_b64\":\"$DATA2\"}"
```

等迟到旧写落盘尝试发生后，块内容仍是 `w-new`；重送旧请求：

```bash
curl -s -i -X PUT localhost:8080/blocks/43 -H 'content-type: application/json' \
  -d "{\"request_id\":\"w-old\",\"data_b64\":\"$DATA\"}"
# HTTP/1.1 409
# {"status":"superseded","superseded_by":{"request_id":"w-new","accept_seq":3,…}}
```

### 已落盘重送 → 原回执

```bash
# 假设 w-001 已落盘；同样请求号、同样内容重送
curl -s -X PUT localhost:8080/blocks/42 -H 'content-type: application/json' \
  -d "{\"request_id\":\"w-001\",\"data_b64\":\"$DATA\"}"
# status=committed, replayed=true, receipt 与首次逐字节相同（含 committed_at）
```

### 回执超时但已落盘

```bash
curl -s -X POST localhost:8201/admin/delay -H 'content-type: application/json' -d '{"ack_delay_ms":2500}'
curl -s -X POST localhost:8202/admin/delay -H 'content-type: application/json' -d '{"ack_delay_ms":2500}'
curl -s -X PUT localhost:8080/blocks/44 -H 'content-type: application/json' \
  -d "{\"request_id\":\"w-ack\",\"data_b64\":\"$DATA\"}"
# 504 unknown —— 但两条路的提交其实都已持久化
curl -s localhost:8080/requests/w-ack      # status=committed, 原回执
curl -s -X PUT localhost:8080/blocks/44 -H 'content-type: application/json' \
  -d "{\"request_id\":\"w-ack\",\"data_b64\":\"$DATA\"}"   # 200, replayed=true
```

### 同号异内容 → 冲突

```bash
curl -s -i -X PUT localhost:8080/blocks/42 -H 'content-type: application/json' \
  -d "{\"request_id\":\"w-001\",\"data_b64\":\"$DATA2\"}"
# HTTP/1.1 409
# {"status":"conflict","error":"request_id_conflict",…}
```

### 查询某请求的持久结局

```bash
curl -s localhost:8080/requests/w-old
# {"status":"superseded"} / {"status":"committed","receipt":{…}} /
# {"status":"pending"} / {"status":"unknown"} / {"status":"unavailable"}
```

`status` 为 `pending` 时完整重送（同号同内容）会以原 `accept_seq` 再试路径；
若在此期间该块已被后接单的写入占据，则返回 409 `superseded`。

## 自测结果（本机实测，2026-11-28）

环境无 Docker，因此用与 Compose 等价的三进程拓扑（两个独立 uvicorn
模拟器进程共享同一目录 + 服务进程）实测。

`python3 -m pytest tests -q`：**14 passed**（约 27 s），覆盖：

- 写 4 KiB + 读回、校验 SHA/大小/`accept_seq`、非 4 KiB 拒绝（422 且不建日志）、
  不存在块读 404；
- 主路写超时 → 备路成功；迟到的主路写不改变内容；主路读慢 → 备路读；
- 两路 503 → `unavailable`，恢复后同号重送可成功；
- 两路超时 → 504 `unknown`；期间新写（更大序号）落盘；迟到旧写被盘拒绝；
  旧请求重送 409 `superseded` 并指明新写；新请求重送返回原回执；
- 直接调用主路模拟器发迟到旧写 → 409 `superseded`（盘层自守，不依赖服务顺序）；
- 单路回执延迟 → 仍由备路成功，之后重送回执逐字节一致；
- 两路回执都超时 → 504 `unknown`，重送/`/requests` 均恢复为 committed 原回执；
- 同号异内容 409 `conflict`、同号异块 409 `conflict`、同号同内容重送原回执；
- 后接单写胜出与重送顺序无关；两路读出的字节与 SHA 一致。

`bash scripts/selfcheck.sh`（独立的三进程实栈）全部检查通过：上面每一类的
实测输出都打印为 `[PASS]`，包括
`{"primary":"timeout","replica":"committed"}` 换路、迟到旧写被 409 拒绝、
回执超时后原回执恢复、冲突判定。

## 已知限制 / 未完成项

- **未在本机跑 Docker Compose**：环境没有 docker 命令，`docker-compose.yml`
  仅做了 YAML 结构校验；等价的本地三进程拓扑已完整实测。镜像基于
  `python:3.11-slim`，依赖见 `requirements.txt`。
- 接单日志与回执与块盘共用同一卷（这是「共享一块盘」的直译），服务与模拟器
  都为同盘写者；若换成远程存储需把 `state/` 换成服务专有持久层。
- 失败/超时请求的 `pending` 记录不会自动过期清理，`attempts` 只保留最近
  50 条；目前靠重送或 `/requests` 查询收敛，无后台 GC。
- 两路超时后**不会**自动重试原请求（避免与新写竞争时误判）；需调用方用同号
  重送，语义按上述规则收敛。
- 读只有「主路→备路」顺序，无读修复/校验对比两路副本；因为两路共享同一盘，
  读到的本来就应是同一份数据。
- 单请求串行使用主备两路，无并发抖动/重试预算；超时值需调用方按部署调整。
- 无鉴权、无 TLS、无请求体大小上限之外的限流;面向受控环境的最小实现。
