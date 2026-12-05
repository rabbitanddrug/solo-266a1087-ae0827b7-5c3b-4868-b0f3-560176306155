# 验证记录（2026-12-05）

## 环境

- 主机：Linux 6.8（Ubuntu 24.04 系），Python 3.11.2，无 root / 无 sudo。
- 沙箱内**没有 Docker 守护进程**（无 `docker`/`podman`/`dockerd`，无
  `/run/docker.sock`），因此无法在本环境实际执行 `docker compose up --build`。
- 系统 Python 无 pip/venv（`python3.11-venv` 不可用）。用 `get-pip.py` 把 pip 与
  全部依赖装到独立目录 `/tmp/gsblib`（`--target`，不污染系统 site-packages），
  再以 `PYTHONPATH=/tmp/gsblib` 运行；本地三进程栈通过包装器 `/tmp/gsb-python`
  注入该 PYTHONPATH。依赖版本与 `requirements*.txt` 一致：
  fastapi 0.115.6、uvicorn 0.34.0、pydantic 2.x、pytest 8.3.4、httpx 0.28.1、
  另装 pyflakes、pyyaml 用于静态检查。
- 实测仍用项目**同一份应用代码、同一组 uvicorn 入口与等价拓扑**，以三个独立
  进程运行（`scripts/local_stack.sh`）：
  - `app.receiver:app` 链路 A：UDP `0.0.0.0:9001` + HTTP `127.0.0.1:8081`
  - `app.receiver:app` 链路 B：UDP `0.0.0.0:9002` + HTTP `127.0.0.1:8082`
  - `app.control:app`：HTTP `127.0.0.1:8000` + UDP 入口 `0.0.0.0:5000`，
    `IDLE_TIMEOUT=2`、`REBALANCE_INTERVAL=0.2`、`EGRESS_ROUND_MAX=20`、
    `EGRESS_YIELD_INTERVAL=0`、`EGRESS_IDLE_INTERVAL=0.02`
    （与 Compose 仅超时/上限默认值不同，参数本身同源同语义）。

## 1. 本轮改动要点（对应需求）

1. **中央出包调度器替代每流 worker**（`app/forwarder.py`）：唯一常驻任务
   `_egress_loop` 调用同步、无 `await`、有界的 `_run_egress_round`，单消费者
   读取所有 per-flow FIFO 队列——天然保证同流严格 FIFO、每包至多尝试一次。
2. **可配置单轮出包上限**：新增 `EGRESS_ROUND_MAX`（默认 100，Compose 透传）。
   一轮内所有流的“发送尝试”按合计计数（**发送失败也消耗一次尝试**），达限或
   流表扫描完即结束本轮并 `sleep` 让出事件循环；控制 API 最多等一轮即被处理。
   新增 `GET/POST /api/egress` 查询/热更新（`round_max>=1`、间隔 `>=0`，非法 422）。
3. **流间公平**：每轮从轮转游标起点**单遍**扫描，每条流一轮至多取 1 包，
   轮末游标前移一格——热流持续进包时其他就绪流（含短流）按轮稳定轮到。
   （开发中曾出现“一轮内多遍扫描导致同流一轮被服务多次、短流被一轮排空”的
   缺陷，细粒度采样复现后改为单遍扫描 + 轮末游标前移，已修复并加测试固化。）
4. **暂停语义不变且入站照常**：暂停只让调度器在轮入口返回，UDP 回调照常收包入队；
   闸门打开且有可用上联才发送。
5. **切线后按当前线路选路**：报文在实际发送前才 `_resolve_send_link()`，
   暂停期间切线的待发报文全部按新线路走；沿用原空闲回切。
6. **重置不补发**：`reset_runtime()` 清空流表与队列，被清积包不再被引用，
   调度器之后不可能发出；调度游标/参数同步复位。

## 2. 静态与配置核对

| 检查 | 命令 | 结果 |
| --- | --- | --- |
| Python 编译 | `python -m py_compile app/*.py scripts/*.py tests/*.py` | 通过 |
| 未用导入/明显问题 | `pyflakes app/ scripts/ tests/` | clean |
| Shell 语法 | `bash -n scripts/local_stack.sh scripts/api_examples.sh` | 通过 |
| Compose 编排 | `yaml.safe_load(docker-compose.yml)` | 解析通过，4 服务，forwarder 含三个 `EGRESS_*` 变量 |

> 本环境无 Compose 二进制与 daemon，未做 `docker compose config`/`up`；
> 镜像构建与 `compose up` 在有 Docker 的主机按 README 即可复现。

## 3. 单元 / API 测试：12 项全部通过

命令：`PYTHONPATH=/tmp/gsblib:. python -m pytest tests/ -q`

```
12 passed in 1.18s
```

新增/强化的用例：

- `test_egress_round_cap_bounds_attempts_and_yields_to_control`：4 流各积 5 包、
  `round_max=3`，断言每轮跨流尝试合计恰为 3、每条流每轮至多 1 包；排空期间
  `pause()` 后下一轮立即 0 尝试；最终 20 包每包一次、各流 FIFO。
- `test_hot_flow_does_not_starve_other_ready_flows`：热流 8 包 + 短流 1 包，
  首轮两流各发 1 包（短流不被饿死），随后热流 FIFO 排空、短流仅一次。
- `test_reset_discards_backlog_and_never_sends_it`：暂停积 6 包后 reset，
  再让调度器跑若干轮，发送侧 0 尝试、报文绝不补发。
- `test_configure_egress_validates_and_updates_live`：热更新生效，`round_max=0`、
  负间隔抛 `ValueError`。
- `test_api.py` 增加 `/api/egress` GET/POST、`/api/status.egress` 与 422 断言。

## 4. 端到端实测：e2e 44 项断言连续两次全过

命令（栈运行中）：`/tmp/gsb-python scripts/e2e_test.py`

```
E2E 结果: PASS=44  FAIL=0   （连续两次一致；去色输出见 e2e-test-output.txt）
```

在原 39 项（轮选、积包切换 A→B 与反向 B→A、空闲回切、跨流交错、每包一次、
两路实收对账）基础上新增：

- 调度器参数接口可用、单轮上限为正整数、`round_max=0` 返回 422；
- 第 7 节“运行态重置”：RST 流暂停积 6 包零实收 → `POST /api/forward/reset`
  → 流表为空、计数归零 → 放行后这 6 包仍零实收（不补发）。

## 5. 出包调度器专项演示：14 项核对连续五次全过

命令：`/tmp/gsb-python scripts/egress_demo.py`（默认热流 200 包、演示上限 5）

```
EGRESS 演示结果: PASS=14  FAIL=0   （连续五次运行一致）
```

覆盖（对应“积包期间再次暂停及短流出包”）：

- 热更新 `round_max=5`；暂停积 200 包零实收；
- 放行后等两个有发送轮次再暂停：**在大批积包排空之前即冻结**，冻结后
  `sent` 与轮次都不再增长（控制 API 未被饿死），并按实际轮次核对
  `每轮尝试 <= round_max`；
- 暂停期间再进 5 包：照常入队、不发出；再放行后 205 包严格 `0..204`、每包一次；
- B 段把轮间 yield 调到 0.2s：热流再积 200 包、短流仅 3 包，采样抓到短流
  排空过程中“两流都在被轮转服务、热流仍有大量积压”，短流先于热流完成且
  `0,1,2` 有序每包一次；热流最终 405 包全序、每包一次；演示后恢复原参数。

## 6. 针对性手测

- **切线选路**：暂停积 6 包（home=A）→ `POST /links/A/down` 迁到 B → 放行，
  6 包全部在 B 按 `0..5` 有序实收、每包一次；A 恢复并空闲回切后，第 7 包经 A 实收。
- **失败即一次尝试、不重发**（FakeSender，B 路强制 `sendto` 失败）：
  报文 `send_errors=1`、`backlog` 归 0、累计 `egress_attempts` 增加，
  等待后该流 trace 仍只有 1 条（无重试/无复制）。
- `bash scripts/api_examples.sh` 全 curl 流程（含 `/api/egress` 与 422 演示、
  内嵌 egress_demo）退出 0。
- `local_stack.sh start/status/stop` 生命周期正常，端口与进程干净回收。

## 7. 未执行 / 受限项

1. **未在本沙箱运行 `docker compose up --build`**：环境无 Docker/Podman 守护
   进程且无 root。Compose 文件经 YAML 解析与字段核对；镜像内运行的就是已实测的
   同一套代码与入口（依赖版本与本地隔离环境一致）。在有 Docker 的主机执行
   `docker compose up --build` 即可复现。
2. 未做真实网络故障（iptables/丢包/延迟）注入；“断链”是控制面模拟
   （线路状态 + 路由切换，不再向该线路发送）。UDP 本身不保证可靠传输；
   本方案在回环/容器网络零丢包条件下做到不重发、不复制、流内有序。
3. 未做高并发/长稳压测与队列满丢弃的压力测试（队列上限默认 10000，
   满时计入 `dropped_queue_full` 并记日志，不阻塞事件循环）。
4. API 未加鉴权（定位为厂区内网本地管理接口）；跨网段暴露应在前置网关
   加认证/TLS。
