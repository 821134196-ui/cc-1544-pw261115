"""按时间片计费的计费器，账单时钟可偏移。

规则：每个 slice_length tick 为一个时间片，节点在该时间片边界
仍未终止（REQUESTED/ACTIVE/RELEASING）即收一整片费用；
冷启动中的容量和等待释放确认的容量都照样收费。

clock_skew：账单上盖的时钟相对仿真时钟偏移的 tick 数，
控制器只能看到偏移后的账单，用于检验预算判断的偏差。
"""
from dataclasses import dataclass

from .cloud import Cloud
from .model import NodeState, Receipt, ReceiptType
from .network import Network


@dataclass
class SliceCharge:
    slice_index: int
    node_id: int
    state_at_boundary: NodeState
    amount: float


class Biller:
    def __init__(self, net: Network, cloud: Cloud, slice_length: int = 5,
                 unit_price: float = 1.0, clock_skew: int = 0,
                 statement_every: int = 4):
        self.net = net
        self.cloud = cloud
        self.slice_length = slice_length
        self.unit_price = unit_price
        self.clock_skew = clock_skew
        self.statement_every = statement_every
        self.charges: list[SliceCharge] = []
        self._last_statement_slice = -1

    def tick(self, tick: int) -> None:
        # tick 为 slice_length 整数倍时结算刚结束的时间片
        if tick > 0 and tick % self.slice_length == 0:
            idx = tick // self.slice_length - 1
            for node in self.cloud.nodes.values():
                # 已终止且终止时刻不晚于本边界：不收费
                if node.state == NodeState.TERMINATED and node.terminated_tick <= tick:
                    continue
                self.charges.append(SliceCharge(
                    slice_index=idx, node_id=node.node_id,
                    state_at_boundary=node.state, amount=self.unit_price))
            if idx - self._last_statement_slice >= self.statement_every:
                self._last_statement_slice = idx
                cumulative = self.cumulative_cost()
                # 账单盖上偏移后的时钟
                stamped_tick = tick + self.clock_skew
                self.net.send(Receipt(
                    ReceiptType.STATEMENT, None,
                    {"slice_index": idx, "stamped_tick": stamped_tick,
                     "true_tick": tick, "cumulative": cumulative}), tick)

    def cumulative_cost(self) -> float:
        return sum(c.amount for c in self.charges)

    def cost_of(self, node_id: int) -> float:
        return sum(c.amount for c in self.charges if c.node_id == node_id)

    def overlap_charges(self) -> list[SliceCharge]:
        """节点处于 RELEASING 期间仍被收取的时间片：释放确认滞后的代价。"""
        return [c for c in self.charges if c.state_at_boundary == NodeState.RELEASING]
