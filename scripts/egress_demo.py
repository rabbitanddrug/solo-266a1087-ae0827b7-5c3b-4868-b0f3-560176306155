#!/usr/bin/env python3
"""GSB 中央出包调度器演示脚本（仅标准库）。

演示两条本轮新增语义：

  A. 积包放行后的排空过程中**再次暂停**能及时生效——单轮发送尝试合计达到
     ``EGRESS_ROUND_MAX`` 后调度器必让出事件循环，控制 API 不会被大批积包饿死；
     暂停期间 UDP 照常收包入队，再次放行后剩余报文继续按 FIFO 发出，每包一次。
  B. **热流持续进包时，其他就绪流（含短流）也要轮到发送**——调度器每条流每轮
     至多取一个报文并轮转游标，短流不会被热流饿死。

用法（先启动栈：docker compose up --build 或 scripts/local_stack.sh start）：

    python3 scripts/egress_demo.py --api-base http://127.0.0.1:8000 \\
        --ingest-host 127.0.0.1 --ingest-port 5000

退出码 0 表示全部核对通过。
"""

from __future__ import annotations

import argparse
import json
import socket
import time
import urllib.request
from typing import Any


# --------------------------------------------------------------------------- #
# HTTP / UDP 辅助（与 e2e_test.py 同款的极简实现）
# --------------------------------------------------------------------------- #

def http_request(method: str, url: str, body: dict[str, Any] | None = None,
                 timeout: float = 10.0) -> Any:
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
        return json.loads(resp.read().decode("utf-8"))


def wait_for(description: str, predicate, timeout: float = 20.0, interval: float = 0.1):
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except Exception as exc:  # noqa: BLE001
            last_error = exc
        time.sleep(interval)
    raise AssertionError(f"等待超时: {description} (last_error={last_error!r})")


class FlowSource:
    """一个设备流：独立源端口 UDP socket，发带 flow/seq/label 的 JSON。"""

    def __init__(self, name: str, host: str, port: int, bind_host: str = "127.0.0.1"):
        self.name = name
        self.ingest = (host, port)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((bind_host, 0))
        # 回环直连时服务端 flow key 与客户端 socket 同名；NAT 场景可改用 /api/flows 差集
        self.key = "%s:%d" % self.sock.getsockname()

    def send(self, seq: int) -> None:
        payload = json.dumps({
            "flow": self.name, "seq": seq, "label": f"{self.name}-{seq}",
            "ts": time.time(),
        }).encode("utf-8")
        self.sock.sendto(payload, self.ingest)

    def close(self) -> None:
        self.sock.close()


def flow_records(api: str, flow_name: str) -> list[dict[str, Any]]:
    snap = http_request("GET", f"{api}/api/received", timeout=5)
    out: list[dict[str, Any]] = []
    for node in snap["links"].values():
        if not node.get("ok"):
            raise RuntimeError(f"receiver unavailable: {node.get('error')}")
        out.extend(rec for rec in node["order"] if rec.get("flow") == flow_name)
    return out


def wait_received(api: str, flow_name: str, count: int, timeout: float = 20.0):
    return wait_for(
        f"{flow_name} 实收 {count} 包",
        lambda: (r := flow_records(api, flow_name)) and len(r) >= count and r,
        timeout=timeout,
    )


def flow_map(api: str) -> dict[str, dict[str, Any]]:
    return {f["key"]: f for f in http_request("GET", f"{api}/api/flows")["flows"]}


def discover_key(api: str, before: set[str], timeout: float = 10.0) -> str:
    """通过流表差集发现新流在转发器侧的真实 key（兼容 Docker NAT 拓扑）。"""
    def _pred() -> str | None:
        new = set(flow_map(api)) - before
        return next(iter(new)) if len(new) == 1 else None
    return wait_for("发现新流服务端 key", _pred, timeout=timeout)


def wait_flow_field(api: str, key: str, field: str, expected: Any, timeout: float = 15.0) -> dict[str, Any]:
    def _pred() -> dict[str, Any] | None:
        flow = flow_map(api).get(key)
        return flow if flow is not None and flow.get(field) == expected else None
    return wait_for(f"flow {key} {field}=={expected}", _pred, timeout=timeout)


def rounds_with_sends(api: str) -> int:
    return int(http_request("GET", f"{api}/api/egress")["egress"]["rounds_with_sends"])


class Checker:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0
        self.failures: list[tuple[str, str]] = []

    def check(self, name: str, cond: bool, detail: str = "") -> bool:
        if cond:
            self.passed += 1
            print(f"  \033[32m[PASS]\033[0m {name}")
        else:
            self.failed += 1
            self.failures.append((name, detail))
            print(f"  \033[31m[FAIL]\033[0m {name} | {detail}")
        return bool(cond)

    def info(self, msg: str) -> None:
        print(f"  \033[36m[INFO]\033[0m {msg}")

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===")


def main() -> int:
    p = argparse.ArgumentParser(description="GSB 出包调度器演示：再次暂停 + 短流公平")
    p.add_argument("--api-base", default="http://127.0.0.1:8000")
    p.add_argument("--ingest-host", default="127.0.0.1")
    p.add_argument("--ingest-port", type=int, default=5000)
    p.add_argument("--bind-host", default="127.0.0.1")
    p.add_argument("--hot", type=int, default=200, help="热流积包数（默认 200）")
    p.add_argument("--cap", type=int, default=5, help="演示用单轮出包上限（默认 5）")
    args = p.parse_args()

    api = args.api_base.rstrip("/")
    chk = Checker()
    sources: list[FlowSource] = []

    try:
        wait_for("控制面 /health",
                 lambda: http_request("GET", f"{api}/health", timeout=3).get("ok") is True,
                 timeout=30)
        wait_for("两路接收端可达",
                 lambda: all(n.get("ok") for n in
                             http_request("GET", f"{api}/api/received", timeout=5)["links"].values()),
                 timeout=20)

        # ---- 0. 清场并把单轮上限调小，让“达限让出循环”可观察 ------------------
        chk.section("0. 清场并热更新单轮出包上限（EGRESS_ROUND_MAX -> %d）" % args.cap)
        http_request("POST", f"{api}/api/forward/reset")
        http_request("POST", f"{api}/api/receivers/reset")
        original = http_request("GET", f"{api}/api/egress")["egress"]
        chk.info(f"原始调度参数: round_max={original['round_max']} "
                 f"yield={original['yield_interval']}s idle={original['idle_interval']}s")
        egr = http_request("POST", f"{api}/api/egress",
                           {"round_max": args.cap, "yield_interval": 0.02})["egress"]
        chk.check("单轮出包上限热更新生效", egr["round_max"] == args.cap, str(egr))

        # ---- A. 大批积包 → 放行 → 排空期间再次暂停 → 再放行 -------------------
        chk.section("A. 积包放行后再次暂停：暂停仍收包入队，再放行后 FIFO、每包一次")
        http_request("POST", f"{api}/api/gate/pause")
        hot = FlowSource("HOT", args.ingest_host, args.ingest_port, args.bind_host)
        sources.append(hot)
        before_keys = set(flow_map(api))
        for seq in range(args.hot):
            hot.send(seq)
        hot_key = discover_key(api, before_keys)
        wait_flow_field(api, hot_key, "backlog", args.hot)
        time.sleep(0.3)
        chk.check("暂停期间 HOT 零实收（积包中）", len(flow_records(api, "HOT")) == 0)

        # 确定性时序：单轮上限 cap 很小、积包 hot 很大、每轮后 yield 20ms。
        # resume 后等调度器真正跑过若干“有发送的轮次”（积包仍远未排空），再发
        # pause；pause 在轮间让出点必然被处理。冻结是否合规按实际轮次差值核算。
        rounds_before = rounds_with_sends(api)
        http_request("POST", f"{api}/api/gate/resume")
        wait_for("已产生 2 个有发送的轮次",
                 lambda: rounds_with_sends(api) >= rounds_before + 2, timeout=10)
        http_request("POST", f"{api}/api/gate/pause")
        rounds_at_freeze = rounds_with_sends(api)
        elapsed_rounds = rounds_at_freeze - rounds_before
        # 等待两个巡检周期，确认暂停后 sent/轮次都不再增长（控制 API 即时生效）
        time.sleep(0.3)
        sent_at_freeze = flow_map(api)[hot_key]["sent"]
        time.sleep(0.3)
        frozen_sent = flow_map(api)[hot_key]["sent"]
        rounds_after_wait = rounds_with_sends(api)
        chk.check("再次暂停在大批积包排空之前生效，且出包立即冻结（控制 API 未被饿死）",
                  frozen_sent == sent_at_freeze and 0 < frozen_sent < args.hot
                  and rounds_after_wait == rounds_at_freeze,
                  f"frozen_sent={frozen_sent}, hot={args.hot}, "
                  f"rounds {rounds_at_freeze}->{rounds_after_wait}")
        # 单轮上限约束：暂停前共 elapsed_rounds 个有发送轮次，每轮尝试不得超过 cap
        last_round = http_request("GET", f"{api}/api/egress")["egress"]["last_round_attempts"]
        chk.check("每轮发送尝试合计不超过单轮上限 %d（%d 轮共发 %d 个）"
                  % (args.cap, elapsed_rounds, frozen_sent),
                  last_round <= args.cap and frozen_sent <= elapsed_rounds * args.cap,
                  f"last_round_attempts={last_round}, frozen_sent={frozen_sent}, "
                  f"elapsed_rounds={elapsed_rounds}, cap={args.cap}")
        chk.info(f"再次暂停时已发 {frozen_sent}/{args.hot}（暂停后保持冻结），"
                 f"经历 {elapsed_rounds} 轮，上一轮尝试={last_round}")

        # 暂停状态下再进 5 个新包：必须照常收包入队、不得发出
        for seq in range(args.hot, args.hot + 5):
            hot.send(seq)
        wait_flow_field(api, hot_key, "backlog", args.hot + 5 - frozen_sent)
        time.sleep(0.3)
        during_pause = flow_map(api)[hot_key]["sent"]
        chk.check("暂停期间新报文照常收包入队但不发出",
                  during_pause == frozen_sent,
                  f"sent={during_pause} expect={frozen_sent}")

        http_request("POST", f"{api}/api/gate/resume")
        wait_flow_field(api, hot_key, "sent", args.hot + 5, timeout=25)
        time.sleep(0.3)
        recs = flow_records(api, "HOT")
        seqs = [r["seq"] for r in recs]
        chk.check("HOT 全部 %d 包实收且严格按入队顺序 0..%d"
                  % (args.hot + 5, args.hot + 4),
                  seqs == list(range(args.hot + 5)), str(seqs[:8]) + " ...")
        chk.check("HOT 每包恰好一次（无重发/无复制）", len(recs) == args.hot + 5 and len(set(seqs)) == len(seqs),
                  f"records={len(recs)} unique={len(set(seqs))}")
        st = http_request("GET", f"{api}/api/status")
        chk.check("转发侧无发送错误、无队列丢弃",
                  st["stats"]["send_errors"] == 0 and st["stats"]["dropped_queue_full"] == 0,
                  str(st["stats"]))
        chk.info(f"调度器累计轮次={st['egress']['rounds_with_sends']} "
                 f"累计尝试={st['egress']['total_attempts']} 上一轮尝试={st['egress']['last_round_attempts']}")

        # ---- B. 热流持续进包时，短流也要轮到 --------------------------------
        chk.section("B. 热流持续进包下的流间公平：短流 SHORT 不被饿死")
        # 关键顺序：先 pause 冻结出包，再调大轮间 yield（200ms）。若反过来，
        # 重配生效前的调度窗口可能用旧的小 yield 快速排空短流，导致采不到中间态。
        http_request("POST", f"{api}/api/gate/pause")
        http_request("POST", f"{api}/api/egress",
                     {"round_max": args.cap, "yield_interval": 0.2})
        for seq in range(args.hot + 5, args.hot + 5 + args.hot):
            hot.send(seq)  # 热流再积一大批
        before_short = set(flow_map(api))
        short = FlowSource("SHORT", args.ingest_host, args.ingest_port, args.bind_host)
        sources.append(short)
        for seq in range(3):
            short.send(seq)  # 短流仅 3 包
        short_key = discover_key(api, before_short)
        wait_flow_field(api, short_key, "backlog", 3)
        time.sleep(0.3)  # 跨过若干巡检周期，确认暂停期间确实零发送
        chk.check("暂停期间 SHORT 零实收", len(flow_records(api, "SHORT")) == 0)

        hot_total_enqueued = args.hot * 2 + 5
        http_request("POST", f"{api}/api/gate/resume")
        # 每轮 yield 200ms、短流每轮至多发 1 包，其 3 包排空至少跨越 ~600ms。
        # 轮询等待“短流已开始出包但尚未排空”的确定性窗口（窗口宽约 400ms，
        # 远大于一次 /api/flows 往返），此刻热流同轮也已发出且仍有大量积压。
        sampled: dict[str, Any] | None = None
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            flows = flow_map(api)
            short_mid, hot_mid = flows[short_key], flows[hot_key]
            if 1 <= short_mid["sent"] <= 2 and short_mid["backlog"] >= 1:
                sampled = {"short": short_mid, "hot": hot_mid}
                break
            if short_mid["sent"] >= 3:
                sampled = {"short": short_mid, "hot": hot_mid}  # 理论上 200ms 窗口内不会到这
                break
            time.sleep(0.02)
        chk.check("短流排空过程中热流仍有积压、且两条流都在被轮转服务（不被饿死）",
                  sampled is not None
                  and 1 <= sampled["short"]["sent"] <= 2 and sampled["short"]["backlog"] >= 1
                  and sampled["hot"]["sent"] > 0 and sampled["hot"]["backlog"] > 0
                  and sampled["hot"]["sent"] < hot_total_enqueued,
                  None if sampled is None else
                  f"short_sent={sampled['short']['sent']}/3 backlog={sampled['short']['backlog']}, "
                  f"hot_sent={sampled['hot']['sent']}/{hot_total_enqueued} "
                  f"hot_backlog={sampled['hot']['backlog']}")

        # 转发器侧权威计数：短流 3 包最终全部发出
        wait_flow_field(api, short_key, "sent", 3, timeout=20)
        short_state = flow_map(api)[short_key]
        chk.check("短流 3 包全部排空", short_state["backlog"] == 0 and short_state["sent"] == 3,
                  str(short_state))
        # 等接收端传播后核对短流实收顺序
        short_recs = wait_received(api, "SHORT", 3, timeout=10)
        chk.check("SHORT 流内 0,1,2 有序且每包一次",
                  [r["seq"] for r in short_recs] == [0, 1, 2]
                  and len({r["index"] for r in short_recs}) == 3,
                  str([(r["seq"], r["index"]) for r in short_recs]))

        # 公平性采样完成：恢复较小的轮间 yield，避免大批热流按 200ms/轮缓慢排空
        http_request("POST", f"{api}/api/egress",
                     {"round_max": args.cap, "yield_interval": 0.02})
        # 等热流排空后做最终对账
        wait_flow_field(api, hot_key, "sent", hot_total_enqueued, timeout=25)
        time.sleep(0.3)
        final_hot = flow_records(api, "HOT")
        chk.check("HOT 最终全部 %d 包有序、每包一次" % hot_total_enqueued,
                  [r["seq"] for r in final_hot] == list(range(hot_total_enqueued))
                  and len(final_hot) == hot_total_enqueued,
                  f"got={len(final_hot)}")

        # ---- C. 恢复原始调度参数 ---------------------------------------------
        chk.section("C. 恢复调度参数")
        restored = http_request("POST", f"{api}/api/egress", {
            "round_max": original["round_max"],
            "yield_interval": original["yield_interval"],
            "idle_interval": original["idle_interval"],
        })["egress"]
        chk.check("调度参数恢复为演示前取值",
                  restored["round_max"] == original["round_max"]
                  and restored["yield_interval"] == original["yield_interval"]
                  and restored["idle_interval"] == original["idle_interval"],
                  str(restored))

    except AssertionError as exc:
        chk.check("场景执行（等待条件）", False, str(exc))
    except Exception as exc:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        chk.check("场景执行（未预期异常）", False, repr(exc))
    finally:
        for src in sources:
            src.close()

    print("\n" + "=" * 64)
    print(f"EGRESS 演示结果: PASS={chk.passed}  FAIL={chk.failed}")
    if chk.failures:
        for name, detail in chk.failures:
            print(f"  - {name} :: {detail}")
    print("=" * 64)
    return 1 if chk.failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
