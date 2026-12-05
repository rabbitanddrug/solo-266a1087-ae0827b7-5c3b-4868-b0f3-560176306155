# API 参考与示例

控制面默认地址：`http://127.0.0.1:8000`（Compose 映射；本地裸进程同）。
交互式文档：<http://127.0.0.1:8000/docs>（FastAPI Swagger）。

所有写接口均为 `POST`；除 `/api/gate` 外无需请求体。响应均为 JSON。

---

## 1. 健康与总览

### `GET /health`

```bash
curl -s http://127.0.0.1:8000/health
# {"ok":true,"service":"gsb-control","time":1796396588.8,"paused":false}
```

### `GET /`

返回服务名、版本与全部端点清单。

### `GET /api/status` —— 转发器总状态

返回闸门状态、入口、`idle_timeout`、两路线路状态与累计计数：

```json
{
  "paused": false,
  "gate": "open",
  "ingest": {"host": "0.0.0.0", "port": 5000, "proto": "udp"},
  "idle_timeout": 5.0,
  "rebalance_interval": 0.25,
  "egress": {"round_max": 100, "yield_interval": 0.0, "idle_interval": 0.02,
             "rounds_with_sends": 41, "total_attempts": 205,
             "last_round_attempts": 5, "cursor": 1},
  "links": [
    {"id": "A", "up": true, "udp_host": "uplink-a", "udp_port": 9001,
     "receiver_http_url": "http://uplink-a:8081", "sent": 19,
     "send_errors": 0, "down_for": null, "up_for": null},
    {"id": "B", "up": true, "udp_host": "uplink-b", "udp_port": 9002,
     "receiver_http_url": "http://uplink-b:8082", "sent": 26,
     "send_errors": 0, "down_for": null, "up_for": null}
  ],
  "flow_count": 7,
  "stats": {"ingested": 45, "sent": 45, "send_errors": 0,
            "dropped_queue_full": 0, "flows_created": 7,
            "flows_migrated": 5, "flows_rerouted": 5,
            "egress_rounds": 41, "egress_attempts": 205}
}
```

## 2. 闸门：暂停 / 放行出包

暂停后，入站报文仍按流进入各自队列（积包），中央调度器不向任何线路发送；
放行后每条流按入队顺序排空。

```bash
curl -X POST http://127.0.0.1:8000/api/gate/pause
# {"ok":true,"paused":true,"message":"egress paused; packets accumulate in per-flow queues"}

curl -X POST http://127.0.0.1:8000/api/gate/resume
# {"ok":true,"paused":false,"message":"egress resumed; queued packets drain FIFO per flow"}

# 等价的开关式写法
curl -X POST http://127.0.0.1:8000/api/gate \
  -H 'Content-Type: application/json' -d '{"paused": true}'
```

## 2b. 中央出包调度器：单轮出包上限（查询 / 热更新）

转发器用**唯一的中央出包调度器**轮询所有流：每条流在一个轮次中至多被服务一次，
轮询游标每轮前移一格，因此热流持续进包时其他就绪流（含短流）也按轮轮到；
同一流严格 FIFO、每个报文至多尝试一次（失败也不重发）。

- `EGRESS_ROUND_MAX`（默认 100）：**单轮出包上限**。一轮内所有流的“发送尝试”
  按合计计数（发送失败也消耗一次尝试），达到上限后调度器立即让出事件循环，
  控制面的暂停/切线请求因此最多等一轮即可生效，不会被大批积包饿死。
- `EGRESS_YIELD_INTERVAL`（默认 0）：有发送的轮次之后让出事件循环的秒数；
  `0` 表示只让出一次控制权（`await asyncio.sleep(0)`），不额外睡眠。
- `EGRESS_IDLE_INTERVAL`（默认 0.02）：暂停/双断/无就绪报文时的巡检睡眠秒数。

### `GET /api/egress`

```bash
curl -s http://127.0.0.1:8000/api/egress
# {"ok": true, "egress": {
#   "round_max": 100, "yield_interval": 0.0, "idle_interval": 0.02,
#   "rounds_with_sends": 41, "total_attempts": 205,
#   "last_round_attempts": 5, "cursor": 1}}
```

### `POST /api/egress`

请求体字段均可省略（留空保持不变）。`round_max` 必须 `>=1`、两个 interval
必须 `>=0`，否则返回 `422`。

```bash
# 大批积包放行前调小单轮上限，让出循环更频繁，暂停/切线更跟手
curl -X POST http://127.0.0.1:8000/api/egress \
  -H 'Content-Type: application/json' \
  -d '{"round_max": 20, "yield_interval": 0.005}'
```

`GET /api/status` 的 `egress` 节点与 `stats.egress_rounds/egress_attempts`
返回同一组参数与累计计数。

## 3. 线路模拟：断开 / 恢复

`{link_id}` 为 `A` 或 `B`。

### `POST /api/links/A/down`

模拟 A 路上联断开。**只迁移当前活跃在 A 上的流**到另一路可用线路（目标轮选）；
响应给出每条受影响流的迁移明细与迁移后完整状态：

```json
{
  "link": "A", "up": false,
  "migrated_count": 2,
  "migrated": [
    {"flow": "127.0.0.1:51765", "from": "A", "to": "B",
     "backlog": 8, "queue_size": 7, "action": "migrated"},
    {"flow": "127.0.0.1:49122", "from": "A", "to": "B",
     "backlog": 0, "queue_size": 0, "action": "migrated"}
  ],
  "status": { "...": "同 /api/status" }
}
```

若两路同时不可用，受影响流的 `action` 为 `waiting_for_link`，报文保留在流处理管线，
任一路恢复后继续发送。

### `POST /api/links/A/up`

模拟 A 路恢复。**不立即回迁**：已分配流继续走当前线路；只有当某流
`backlog == 0` 且持续空闲达到 `IDLE_TIMEOUT`（Compose 默认 5s，本地实测栈设 2s）
后，后台巡检才把它重新选回建流时轮选确定的归属线路。
若某流当前活跃线路仍处于 down（双断场景），恢复时会立即改走刚恢复的线路（防卡死）。

```bash
curl -X POST http://127.0.0.1:8000/api/links/A/up
# {"link":"A","up":true,"unstuck_count":0,"unstuck":[],"status":{...}}
```

未知线路返回 `404 {"detail":"unknown link: C (want A/B)"}`。

## 4. 流表与发送轨迹

### `GET /api/flows`

```json
{
  "count": 2,
  "flows": [
    {
      "key": "127.0.0.1:51765",
      "source": {"ip": "127.0.0.1", "port": 51765},
      "home_link": "A",          // 建流时轮选确定的归属线路
      "active_link": "B",        // 当前实际发送线路（故障迁移后可为备用线）
      "queue_size": 0,
      "backlog": 0,              // 已入队但未完成发送尝试的报文数
      "ingested": 9, "sent": 9, "send_errors": 0,
      "migrations": 2,
      "created_ago": 12.3,
      "idle_for": 4.8,           // backlog 清空后已空闲秒数；有积压时为 null
      "last_link": "A",
      "last_sent_ago": 0.21
    }
  ]
}
```

### `GET /api/flows/{flow_key}`

`flow_key` 即 `源IP:源端口`，路径中含冒号，例如：

```bash
curl -s "http://127.0.0.1:8000/api/flows/127.0.0.1:51765" | jq
```

### `GET /api/trace?flow=<key>&limit=500`

转发侧**发送轨迹**（每包一条，用于交叉核对“每包只发一次、流内序号单调”）：

```json
{"count": 1, "events": [
  {"idx": 31, "ts": 1796396900.12, "enqueued_mono": 1234.5, "sent_mono": 1234.51,
   "flow_key": "127.0.0.1:51765", "flow_seq": 8, "global_seq": 44,
   "link": "A", "bytes": 71, "ok": true, "error": null,
   "source": "127.0.0.1:51765"}
]}
```

## 5. 两路 UDP 接收端的实收顺序（核心接口）

### `GET /api/received`

控制面并发查询 `uplink-a:8081/received` 与 `uplink-b:8082/received` 并聚合：

```bash
curl -s http://127.0.0.1:8000/api/received | jq '.links.A.order[-5:]'
```

返回结构（每路按接收端到达索引升序，即**实收顺序**）：

```json
{
  "generated_at": 1796396910.0,
  "links": {
    "A": {
      "ok": true,
      "receiver_url": "http://uplink-a:8081",
      "link": "A", "udp_port": 9001, "count": 19, "returned": 19,
      "order": [
        {"index": 1, "ts": 1796396890.1, "mono": 100.2,
         "source": "172.18.0.3:54321", "bytes": 58,
         "raw": "{\"flow\":\"BASE-F1\",\"seq\":0,\"label\":\"BASE-F1-0\"}",
         "flow": "BASE-F1", "seq": 0, "label": "BASE-F1-0"}
      ]
    },
    "B": {"ok": true, "...": "..."}
  }
}
```

- `order[i].index` 是该接收端本地的到达序号；`flow/seq/label` 由 JSON 载荷解析，
  非 JSON 载荷保留在 `raw`。
- 某路接收端不可达时，该节点为 `{"ok": false, "error": "...", "order": [], "count": 0}`，
  另一路照常返回，接口整体仍为 `200`。
- 接收端自身也暴露同样的 `GET /received`（`http://127.0.0.1:8081/received`、
  `:8082/received`）与 `GET /health`。

### `POST /api/receivers/reset`

清空两路接收端记录（分阶段实测前使用），返回两路 reset 结果。

### `POST /api/forward/reset`

清空转发器全部流表、per-flow 队列、轨迹与计数，线路复位为 up、闸门复位为放行，
调度器游标归零、单轮上限等参数恢复为环境变量初值（不影响接收端记录，需配合
`/api/receivers/reset` 使用）。**被清掉的积包不再被任何对象引用，调度器之后
不可能再发出它们（不补发）。**

---

## 6. 端到端操作示例（curl + 客户端）

```bash
API=http://127.0.0.1:8000

# 1) 启动栈后，先清场
curl -X POST $API/api/forward/reset
curl -X POST $API/api/receivers/reset

# 2) 起两条设备流（两个独立源端口 => 两条流，轮选 A/B）
python3 scripts/telemetry_client.py --flows 2 --per-flow 10

# 3) 查看两路实收顺序
curl -s $API/api/received | jq '.links | {A: .A.order[].label, B: .B.order[].label}'

# 4) 积包切换演练：暂停 -> 打流 -> 断 A -> 放行
curl -X POST $API/api/gate/pause
python3 scripts/telemetry_client.py --flows 1 --per-flow 8 --prefix ACC
curl -X POST $API/api/links/A/down
curl -X POST $API/api/gate/resume
sleep 1
curl -s $API/api/received | jq '.links.B.order[].label'   # ACC-* 应全部有序出现在 B

# 5) 恢复 A，等待空闲超时回切（Compose 默认 5s）
curl -X POST $API/api/links/A/up
sleep 7
curl -s $API/api/flows | jq '.flows[] | {key, home_link, active_link}'
```

一键示例脚本（覆盖全部接口）：`bash scripts/api_examples.sh`。
自动化实测（44 项断言）：`python3 scripts/e2e_test.py`。
出包调度器专项演示（单轮上限、积包期间再次暂停、热流下短流公平，14 项核对）：
`python3 scripts/egress_demo.py`。
