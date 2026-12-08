"""不可靠消息层：延迟抖动 + 同一 tick 内随机重排。

模拟节点回执乱序：READY 与 RELEASED 走同一条通道，
投递时刻抖动后，先发生的事件可能后被控制器看到。
"""
import random

from .model import Receipt


class Network:
    def __init__(self, rng: random.Random, base_delay: int = 1,
                 jitter: int = 0, reorder: bool = True):
        self.rng = rng
        self.base_delay = base_delay
        self.jitter = jitter
        self.reorder = reorder
        self._queues: dict[int, list[Receipt]] = {}

    def send(self, msg: Receipt, now: int) -> None:
        delay = self.base_delay
        if self.jitter:
            delay += self.rng.randint(0, self.jitter)
        msg.created_tick = now
        msg.deliver_tick = now + delay
        self._queues.setdefault(msg.deliver_tick, []).append(msg)

    def drain(self, tick: int) -> list[Receipt]:
        """取出并（按种子随机）打乱本 tick 投递的全部消息。"""
        msgs = self._queues.pop(tick, [])
        if self.reorder and len(msgs) > 1:
            self.rng.shuffle(msgs)
        return msgs

    def purge(self, node_id: int) -> int:
        """释放被受理后，撤回该节点尚在途中的消息（取消冷启动回执）。"""
        removed = 0
        for t in list(self._queues):
            keep = [m for m in self._queues[t] if m.node_id != node_id]
            removed += len(self._queues[t]) - len(keep)
            if keep:
                self._queues[t] = keep
            else:
                del self._queues[t]
        return removed
