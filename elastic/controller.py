"""弹性控制器（按积压驱动）。

容量视图严格区分三类：
  provisioning —— 已发起扩容、READY 未到：不可服务，但占配额/在计费
  active       —— 收到 READY：唯一可派发任务的容量
  releasing    —— 已发起释放、RELEASED 未到：不可派新任务，仍按时间片计费

关键纪律：只有 active 计入可服务容量；provisioning/releasing 都不是活跃实例。
另提供 NaiveController 作为反面实现，它把不可用容量也算作活跃容量，
实验中用于核对“不可用容量是否被误算进活跃实例”。
"""
from dataclasses import dataclass, field
from enum import Enum

from .model import Receipt, ReceiptType


class Policy(Enum):
    HEADROOM = "headroom"   # 为已发起的释放留余量：照常扩容，配额上预留 releasing
    DEFER = "defer"         # 暂缓同规格扩容：有释放在途时本轮不扩容


class ViewState(Enum):
    PROVISIONING = "PROVISIONING"
    ACTIVE = "ACTIVE"
    RELEASING = "RELEASING"


@dataclass
class Decision:
    tick: int
    provision: int = 0
    release_ids: list[int] = field(default_factory=list)
    timeouts: list[int] = field(default_factory=list)
    backlog: int = 0
    active: int = 0
    provisioning: int = 0
    releasing: int = 0
    counted_as_active: int = 0      # 控制器本 tick 认定的“可服务容量”
    deferred: bool = False
    budget_blocked: int = 0         # 因预算/配额被拦下的扩容数量


class Controller:
    def __init__(self, policy: Policy, max_concurrent: int = 10,
                 cold_start_timeout: int = 4, slice_length: int = 5,
                 unit_price: float = 1.0, budget_cap: float | None = None):
        self.policy = policy
        self.max_concurrent = max_concurrent
        self.cold_start_timeout = cold_start_timeout
        self.slice_length = slice_length
        self.unit_price = unit_price
        self.budget_cap = budget_cap

        self.view: dict[int, ViewState] = {}
        self.requested_tick: dict[int, int] = {}
        self.decisions: list[Decision] = []
        self.provision_events: list[tuple[int, int]] = []
        self.release_events: list[tuple[int, int]] = []
        self.timeout_events: list[tuple[int, int]] = []
        self.defer_events: list[int] = []

        # 预算：本地估算与账单对账
        self.local_slices = 0.0
        self.last_statement: float | None = None
        self.statement_errors: list[tuple[int, float, float]] = []  # tick, 估算, 账单
        self.budget_blocks = 0

    # ---- 消息处理 ----
    def handle(self, msg: Receipt) -> None:
        if msg.rtype == ReceiptType.READY:
            # 乱序下可能先收到 RELEASED：READY 到达时节点已不在视图中，丢弃
            if msg.node_id in self.view:
                self.view[msg.node_id] = ViewState.ACTIVE
        elif msg.rtype == ReceiptType.RELEASED:
            self.view.pop(msg.node_id, None)
            self.requested_tick.pop(msg.node_id, None)
        elif msg.rtype == ReceiptType.STATEMENT:
            true_cum = msg.payload["cumulative"]
            self.statement_errors.append(
                (msg.deliver_tick, self.local_slices * self.unit_price, true_cum))
            self.last_statement = true_cum

    def on_slice_boundary(self, tick: int) -> None:
        """本地用自己的时钟估算累计时间片费用（视图内每个节点一片）。"""
        if tick > 0 and tick % self.slice_length == 0:
            self.local_slices += float(len(self.view))

    @property
    def active_ids(self) -> list[int]:
        return [i for i, s in self.view.items() if s == ViewState.ACTIVE]

    @property
    def provisioning_ids(self) -> list[int]:
        return [i for i, s in self.view.items() if s == ViewState.PROVISIONING]

    @property
    def releasing_ids(self) -> list[int]:
        return [i for i, s in self.view.items() if s == ViewState.RELEASING]

    def _working_budget_left(self) -> float:
        if self.budget_cap is None:
            return float("inf")
        spent = self.last_statement
        if spent is None:
            spent = self.local_slices * self.unit_price
        return self.budget_cap - spent

    def _apply_budget_gate(self, want: int, tick: int,
                           release_ids: list[int]) -> tuple[int, int]:
        """返回 (放行扩容数, 拦截数)。预计下一时间片触顶时释放在手容量。"""
        if self.budget_cap is None:
            return want, 0
        projected = (self.local_slices + len(self.view)) * self.unit_price
        if projected >= self.budget_cap:
            for nid in list(self.view):
                if self.view[nid] != ViewState.RELEASING:
                    self.view[nid] = ViewState.RELEASING
                    release_ids.append(nid)
                    self.release_events.append((tick, nid))
            self.budget_blocks += want
            return 0, want
        budget_left = self._working_budget_left()
        affordable = int(budget_left // self.unit_price) if budget_left > 0 else 0
        if want > affordable:
            blocked = want - affordable
            self.budget_blocks += blocked
            return affordable, blocked
        return want, 0

    # ---- 每轮决策 ----
    def decide(self, tick: int, backlog: int) -> Decision:
        d = Decision(tick=tick, backlog=backlog)

        # 1) 冷启动超时：provisioning 超过时限仍无 READY，立即发起释放
        for nid in list(self.provisioning_ids):
            if tick - self.requested_tick[nid] >= self.cold_start_timeout:
                self.view[nid] = ViewState.RELEASING
                d.timeouts.append(nid)
                self.timeout_events.append((tick, nid))

        active = self.active_ids
        provisioning = self.provisioning_ids
        releasing = self.releasing_ids
        d.active, d.provisioning, d.releasing = len(active), len(provisioning), len(releasing)

        # 2) 可服务容量只数 active；provisioning 是“在路上的容量”，releasing 不可再用
        d.counted_as_active = len(active)
        desired = backlog  # 同构实例：每积压一个任务需要一个实例

        # 3) 缩容：active 超出积压需求的部分释放（优先释放最新节点，模拟 churn）
        excess = len(active) - desired
        if excess > 0:
            # id 越大越新，先释放新的
            d.release_ids = sorted(active, reverse=True)[:excess]
            for nid in d.release_ids:
                self.view[nid] = ViewState.RELEASING
                self.release_events.append((tick, nid))

        # 4) 扩容
        deficit = desired - len(active) - len(provisioning)
        if deficit > 0:
            # 配额：releasing 在确认前仍占并发槽位，两种策略都按保守口径计数
            footprint_left = (self.max_concurrent
                              - len(active) - len(provisioning) - len(releasing))
            want = min(deficit, max(0, footprint_left))

            if self.policy == Policy.DEFER and len(releasing) > 0:
                # 暂缓同规格扩容：有同规格释放在途，本轮不扩
                want = 0
                d.deferred = True
                self.defer_events.append(tick)

            # 预算闸门
            want, blocked = self._apply_budget_gate(want, tick, d.release_ids)
            d.budget_blocked = blocked
            d.provision = want
        self.decisions.append(d)
        return d

    def note_provisioned(self, node_id: int, tick: int) -> None:
        self.view[node_id] = ViewState.PROVISIONING
        self.requested_tick[node_id] = tick
        self.provision_events.append((tick, node_id))


class NaiveController(Controller):
    """反面实现：把 provisioning（冷启动中）和 releasing（释放中）都当成活跃容量。

    视图状态本身仍然正确（收据处理没问题），错误出在容量算术上，
    因此在故障窗口内会系统性少扩容。
    """

    def decide(self, tick: int, backlog: int) -> Decision:
        d = Decision(tick=tick, backlog=backlog)
        for nid in list(self.provisioning_ids):
            if tick - self.requested_tick[nid] >= self.cold_start_timeout:
                self.view[nid] = ViewState.RELEASING
                d.timeouts.append(nid)
                self.timeout_events.append((tick, nid))

        active, provisioning, releasing = self.active_ids, self.provisioning_ids, self.releasing_ids
        d.active, d.provisioning, d.releasing = len(active), len(provisioning), len(releasing)
        # BUG：不可用容量被算进活跃实例
        d.counted_as_active = len(active) + len(provisioning) + len(releasing)

        excess = d.counted_as_active - backlog
        if excess > 0 and active:
            d.release_ids = sorted(active, reverse=True)[:min(excess, len(active))]
            for nid in d.release_ids:
                self.view[nid] = ViewState.RELEASING
                self.release_events.append((tick, nid))

        deficit = backlog - d.counted_as_active
        if deficit > 0:
            footprint_left = (self.max_concurrent
                              - len(active) - len(provisioning) - len(releasing))
            want = min(deficit, max(0, footprint_left))
            want, blocked = self._apply_budget_gate(want, tick, d.release_ids)
            d.budget_blocked = blocked
            d.provision = want
        self.decisions.append(d)
        return d
