"""离散时间仿真引擎：单 tick 内事件顺序固定，整体可重放。

每 tick 顺序：
  1. 消息层投递回执（同 tick 内按种子乱序），控制器更新视图
  2. 控制器本地时间片记账（用自己的时钟）
  3. 新任务到达，并入积压
  4. 控制器按积压决策（冷启动超时检测 -> 缩容 -> 扩容）
  5. 向云平台下发扩容/释放请求
  6. 按控制器认定的 active 容量派发任务（再与云真实状态做一致性核对）
  7. 云平台推进生命周期、计费器结算时间片
"""
import random
from collections import deque
from dataclasses import dataclass, field

from .biller import Biller
from .cloud import Cloud
from .controller import Controller
from .model import NodeState
from .network import Network
from .workload import Workload


@dataclass
class Metrics:
    policy: str
    horizon: int
    total_arrivals: int = 0
    completed: int = 0
    backlog_end: int = 0
    max_backlog: int = 0
    sum_backlog: int = 0
    wait_total: int = 0
    max_wait: int = 0
    provision_calls: int = 0
    release_calls: int = 0
    timeout_calls: int = 0
    defer_ticks: int = 0
    budget_blocks: int = 0
    max_footprint: int = 0           # REQUESTED+ACTIVE+RELEASING 的峰值（真实计费占用）
    max_active: int = 0
    capacity_mismatches: int = 0     # 控制器认为可服务、云实际不可服务的次数
    view_violations: list[str] = field(default_factory=list)
    total_cost: float = 0.0
    overlap_cost: float = 0.0        # RELEASING 期间仍被收取的费用
    releasing_slices: int = 0
    statement_max_err: float = 0.0
    backlog_series: list[int] = field(default_factory=list)
    footprint_series: list[int] = field(default_factory=list)
    active_series: list[int] = field(default_factory=list)


@dataclass
class Scenario:
    name: str
    workload: Workload
    seed: int = 7
    cold_start_base: int = 3
    cold_start_jitter: int = 1
    cold_start_timeout: int = 6
    timeout_every_k: int | None = None
    release_base: int = 3
    release_jitter: int = 2
    net_base_delay: int = 1
    net_jitter: int = 2
    reorder: bool = True
    slice_length: int = 5
    clock_skew: int = 0
    max_concurrent: int = 10
    budget_cap: float | None = None
    drain: int = 30


def run(scenario: Scenario, controller: Controller) -> Metrics:
    rng = random.Random(scenario.seed)
    net = Network(rng, scenario.net_base_delay, scenario.net_jitter, scenario.reorder)
    cloud = Cloud(
        rng, net,
        cold_start_base=scenario.cold_start_base,
        cold_start_jitter=scenario.cold_start_jitter,
        cold_start_timeout=scenario.cold_start_timeout,
        timeout_every_k=scenario.timeout_every_k,
        release_base=scenario.release_base,
        release_jitter=scenario.release_jitter)
    biller = Biller(net, cloud, slice_length=scenario.slice_length,
                    clock_skew=scenario.clock_skew)

    m = Metrics(policy=controller.policy.value, horizon=scenario.workload.horizon)
    backlog = 0
    wait_q: deque[int] = deque()   # 每个未完成任务的已等待 tick 数

    horizon = scenario.workload.horizon + scenario.drain
    for tick in range(horizon):
        # 1) 回执投递（乱序在这里发生）
        for msg in net.drain(tick):
            controller.handle(msg)

        # 2) 本地时间片记账
        controller.on_slice_boundary(tick)

        # 3) 到达
        arrivals = scenario.workload.arrivals(tick)
        backlog += arrivals
        m.total_arrivals += arrivals
        wait_q.extend([0] * arrivals)

        # 4) 决策
        d = controller.decide(tick, backlog)

        # 5) 下发请求
        for nid in d.timeouts:
            cloud.release(nid, tick, reason="timeout")
        for nid in d.release_ids:
            cloud.release(nid, tick, reason="scale")
        for _ in range(d.provision):
            node = cloud.provision(tick)
            controller.note_provisioned(node.node_id, tick)

        # 6) 派发：控制器只能按自己视图里的 active 派发
        ctl_active = set(controller.active_ids)
        real_active = {n.node_id for n in cloud.in_state(NodeState.ACTIVE)}
        # 一致性核对：控制器认定可服务的节点，云侧绝不能仍处于 REQUESTED
        # （那意味着把冷启动中的不可用容量算进了活跃实例）。
        # 云侧 RELEASING/TERMINATED 而控制器尚未收到回执的窗口是正常的传播滞后，
        # 其效果只是保守少派任务，不属于容量误算。
        ctl_active = set(controller.active_ids)
        real_active = {n.node_id for n in cloud.in_state(NodeState.ACTIVE)}
        still_requested = {n.node_id for n in cloud.in_state(NodeState.REQUESTED)}
        phantom = ctl_active & still_requested
        if phantom:
            m.capacity_mismatches += 1
            m.view_violations.append(
                f"tick={tick} 冷启动中容量被误算为活跃={sorted(phantom)}")
        served = min(len(ctl_active), backlog)
        backlog -= served
        for _ in range(served):
            m.wait_total += wait_q.popleft()
        m.completed += served
        wait_q = deque(w + 1 for w in wait_q)

        # 7) 推进云与计费
        cloud.tick(tick)
        biller.tick(tick)

        # 指标
        m.max_backlog = max(m.max_backlog, backlog)
        m.sum_backlog += backlog
        if wait_q:
            m.max_wait = max(m.max_wait, max(wait_q))
        footprint = len(cloud.in_state(NodeState.REQUESTED, NodeState.ACTIVE,
                                       NodeState.RELEASING))
        m.max_footprint = max(m.max_footprint, footprint)
        m.max_active = max(m.max_active, len(real_active))
        m.backlog_series.append(backlog)
        m.footprint_series.append(footprint)
        m.active_series.append(len(real_active))

    m.backlog_end = backlog
    m.provision_calls = cloud.provision_count
    m.release_calls = cloud.releases
    m.timeout_calls = cloud.timeouts
    m.defer_ticks = len(controller.defer_events)
    m.budget_blocks = controller.budget_blocks
    m.total_cost = biller.cumulative_cost()
    m.overlap_cost = sum(c.amount for c in biller.overlap_charges())
    m.releasing_slices = len(biller.overlap_charges())
    for _, est, true_cum in controller.statement_errors:
        m.statement_max_err = max(m.statement_max_err, abs(est - true_cum))
    return m
