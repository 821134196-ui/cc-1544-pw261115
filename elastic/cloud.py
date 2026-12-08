"""模拟云平台：节点生命周期、冷启动超时、释放确认延迟。

故障注入：
  cold_start_base / cold_start_jitter —— 冷启动耗时分布（超时的根因）
  cold_start_timeout —— 超过该 tick 数仍未 READY，控制器判超时并发起释放
  timeout_every_k —— 每第 k 次扩容受理注入一次冷启动（ordinal 命中即生效）
  release_base / release_jitter —— 释放确认回执延迟（可能跨过下一轮扩容）
"""
import random

from .model import Node, NodeState, Receipt, ReceiptType
from .network import Network


class Cloud:
    def __init__(self, rng: random.Random, net: Network,
                 cold_start_base: int = 3, cold_start_jitter: int = 1,
                 cold_start_timeout: int = 4, timeout_every_k: int | None = None,
                 release_base: int = 3, release_jitter: int = 2):
        self.rng = rng
        self.net = net
        self.cold_start_base = cold_start_base
        self.cold_start_jitter = cold_start_jitter
        self.cold_start_timeout = cold_start_timeout
        self.timeout_every_k = timeout_every_k
        self.release_base = release_base
        self.release_jitter = release_jitter

        self.nodes: dict[int, Node] = {}
        self._ready_at: dict[int, list[int]] = {}   # tick -> 预计就绪节点
        self._release_at: dict[int, list[int]] = {}  # tick -> 预计确认节点
        self._next_id = 1
        self.provision_count = 0
        self.timeouts = 0
        self.releases = 0

    # ---- 控制器调用的 API ----
    def provision(self, tick: int) -> Node:
        node_id = self._next_id
        self._next_id += 1
        self.provision_count += 1
        node = Node(node_id=node_id, requested_tick=tick,
                    ordinal=self.provision_count)
        self.nodes[node_id] = node
        cold = self.cold_start_base + self.rng.randint(0, self.cold_start_jitter)
        # 确定性故障注入：命中 ordinal 的扩容强制长冷启动，必然超过控制器超时阈值
        if self.timeout_every_k and self.provision_count % self.timeout_every_k == 0:
            cold = max(cold, self.cold_start_timeout + 2)
        self._ready_at.setdefault(tick + cold, []).append(node_id)
        return node

    def release(self, node_id: int, tick: int, reason: str = "scale") -> None:
        node = self.nodes[node_id]
        if node.state == NodeState.REQUESTED:
            # 就绪前释放：撤销冷启动，节点直接进入 RELEASING 且不再可服务
            node.aborted = True
            if reason == "timeout":
                self.timeouts += 1
            self.net.purge(node_id)
            for t, ids in list(self._ready_at.items()):
                if node_id in ids:
                    ids.remove(node_id)
        node.state = NodeState.RELEASING
        node.release_tick = tick
        self.releases += 1
        wait = self.release_base + self.rng.randint(0, self.release_jitter)
        self._release_at.setdefault(tick + wait, []).append(node_id)

    # ---- 仿真驱动 ----
    def tick(self, tick: int) -> None:
        for node_id in self._ready_at.pop(tick, []):
            node = self.nodes[node_id]
            if node.state == NodeState.REQUESTED:
                node.state = NodeState.ACTIVE
                node.ready_tick = tick
                self.net.send(Receipt(ReceiptType.READY, node_id,
                                      {"ready_tick": tick}), tick)
        for node_id in self._release_at.pop(tick, []):
            node = self.nodes[node_id]
            node.state = NodeState.TERMINATED
            node.terminated_tick = tick
            self.net.send(Receipt(ReceiptType.RELEASED, node_id,
                                  {"terminated_tick": tick}), tick)

    def in_state(self, *states: NodeState) -> list[Node]:
        return [n for n in self.nodes.values() if n.state in states]

    def is_dispatchable(self, node_id: int) -> bool:
        return self.nodes[node_id].state == NodeState.ACTIVE
