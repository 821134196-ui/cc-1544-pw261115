"""不变量与故障路径测试。运行：python3 -m tests"""
from elastic.controller import Controller, NaiveController, Policy
from elastic.engine import Scenario, run
from elastic.model import NodeState
from elastic.workload import Workload

PASS, FAIL = 0, 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS {name}")
    else:
        FAIL += 1
        print(f"  FAIL {name} {detail}")


def base_curve():
    return [(2, 6), (8, 10), (1, 5), (8, 10), (3, 6)]


def test_replay_deterministic():
    print("[可重放：同 seed 两次运行指标完全一致]")
    sc = Scenario("r", Workload(7, base_curve()), drain=40)
    m1 = run(sc, Controller(Policy.HEADROOM))
    m2 = run(Scenario("r", Workload(7, base_curve()), drain=40),
             Controller(Policy.HEADROOM))
    check("积压序列一致", m1.backlog_series == m2.backlog_series)
    check("占用序列一致", m1.footprint_series == m2.footprint_series)
    check("总费用一致", m1.total_cost == m2.total_cost)


def test_active_capacity_invariant():
    print("[核心纪律：不可用容量不得算进活跃实例]")
    # 正常冷启动 2~3 tick（+1 tick 回执延迟），阈值 5 tick；注入节点强制 7 tick 必超时
    sc = Scenario("r", Workload(7, base_curve()),
                  net_base_delay=1, net_jitter=3, reorder=True,
                  cold_start_base=2, cold_start_jitter=1,
                  cold_start_timeout=5, timeout_every_k=3, drain=40)
    for policy in (Policy.HEADROOM, Policy.DEFER):
        m = run(sc, Controller(policy, cold_start_timeout=5))
        check(f"{policy.value} 冷启动容量从未被误算为活跃",
              m.capacity_mismatches == 0, f"violations={m.view_violations[:3]}")
    # 每个决策里 counted_as_active 必须等于视图 active 数（不含 provisioning/releasing）
    ctl = Controller(Policy.HEADROOM, cold_start_timeout=5)
    run(sc, ctl)
    bad = [d for d in ctl.decisions
           if d.counted_as_active != d.active]
    check("决策口径中活跃容量仅含 active", not bad, f"bad={len(bad)}")


def test_naive_counts_unavailable():
    print("[反面实现：NaiveController 确实把不可用容量算进活跃实例]")
    sc = Scenario("r", Workload(7, base_curve()),
                  cold_start_base=2, cold_start_jitter=1,
                  cold_start_timeout=5, timeout_every_k=3, drain=40)
    naive = NaiveController(Policy.HEADROOM, cold_start_timeout=5)
    run(sc, naive)
    inflated = [d for d in naive.decisions
                if d.counted_as_active > d.active]
    check("存在高估活跃容量的轮次", len(inflated) > 0,
          f"inflated ticks={len(inflated)}")


def test_cold_start_timeout_path():
    print("[冷启动超时：节点 READY 前被释放，永不进入可服务集合]")
    sc = Scenario("r", Workload(7, base_curve()),
                  cold_start_base=2, cold_start_jitter=1,
                  cold_start_timeout=5, timeout_every_k=3,
                  release_base=2, release_jitter=1, drain=40)
    m = run(sc, Controller(Policy.HEADROOM, cold_start_timeout=5))
    check("发生了超时释放", m.timeout_calls > 0, f"timeouts={m.timeout_calls}")
    # 重跑拿到 cloud 引用做状态核对
    import random
    from elastic.cloud import Cloud
    from elastic.network import Network
    from elastic.biller import Biller
    rng = random.Random(sc.seed)
    net = Network(rng, sc.net_base_delay, sc.net_jitter, sc.reorder)
    cloud = Cloud(rng, net, cold_start_base=sc.cold_start_base,
                  cold_start_jitter=sc.cold_start_jitter,
                  cold_start_timeout=sc.cold_start_timeout,
                  timeout_every_k=sc.timeout_every_k,
                  release_base=sc.release_base,
                  release_jitter=sc.release_jitter)
    biller = Biller(net, cloud, slice_length=sc.slice_length)
    ctl = Controller(Policy.HEADROOM, cold_start_timeout=5)
    backlog = 0
    for tick in range(sc.workload.horizon + sc.drain):
        for msg in net.drain(tick):
            ctl.handle(msg)
        backlog += sc.workload.arrivals(tick)
        d = ctl.decide(tick, backlog)
        for nid in d.timeouts:
            cloud.release(nid, tick, reason="timeout")
        for nid in d.release_ids:
            cloud.release(nid, tick, reason="scale")
        for _ in range(d.provision):
            ctl.note_provisioned(cloud.provision(tick).node_id, tick)
        usable = set(ctl.active_ids) & {
            n.node_id for n in cloud.in_state(NodeState.ACTIVE)}
        served = min(len(usable), backlog)
        backlog -= served
        cloud.tick(tick)
        biller.tick(tick)
    bad = [n.node_id for n in cloud.nodes.values()
           if n.aborted and n.ready_tick is not None]
    check("超时节点从未 READY", not bad, f"bad={bad}")
    check("超时节点均已终止", all(n.state == NodeState.TERMINATED
                                for n in cloud.nodes.values() if n.aborted))


def test_release_after_next_scale():
    print("[释放确认晚于下一轮扩容：深谷后第二高峰的窗口行为]")
    sc = Scenario("r", Workload(7, base_curve()),
                  release_base=4, release_jitter=1, drain=40)
    h = run(sc, Controller(Policy.HEADROOM))
    d = run(sc, Controller(Policy.DEFER))
    check("两种策略都出现 RELEASING 计费重叠",
          h.releasing_slices > 0 and d.releasing_slices > 0,
          f"h={h.releasing_slices} d={d.releasing_slices}")
    check("HEADROOM 吞吐不低于 DEFER", h.completed >= d.completed,
          f"{h.completed} vs {d.completed}")
    check("DEFER 出现暂缓轮次", d.defer_ticks > 0)
    check("HEADROOM 不暂缓", h.defer_ticks == 0)


def test_reorder_safe():
    print("[回执重排：关闭乱序与开启乱序，控制器均无视图误判]")
    for reorder in (False, True):
        sc = Scenario("r", Workload(7, base_curve()),
                      net_jitter=3, reorder=reorder, drain=40)
        m = run(sc, Controller(Policy.HEADROOM))
        check(f"reorder={reorder} 无误判", m.capacity_mismatches == 0,
              str(m.view_violations[:2]))


def test_billing_overlap_and_skew():
    print("[计费：RELEASING 照收费；时钟偏移只影响预算对账，不影响占用纪律]")
    sc = Scenario("r", Workload(7, base_curve()),
                  release_base=4, release_jitter=1, slice_length=5)
    m = run(sc, Controller(Policy.HEADROOM, slice_length=5))
    check("存在释放重叠费用", m.overlap_cost > 0, f"{m.overlap_cost}")

    skew = Scenario("r", Workload(7, base_curve()), clock_skew=6,
                    slice_length=5, release_base=4, release_jitter=1, drain=40)
    ms = run(skew, Controller(Policy.HEADROOM, slice_length=5))
    check("时钟偏移下无视图误判", ms.capacity_mismatches == 0)
    check("真实费用与无偏移一致（计费由真实时钟决定）",
          ms.total_cost == m.total_cost, f"{ms.total_cost} vs {m.total_cost}")
    # 即使无时钟偏移，RELEASED 回执延迟也会造成本地估算与账单的系统性偏差，
    # 偏差来自视图滞后而非时钟；时钟偏移只改变账单上盖的时间戳
    check("本地估算与真实账单存在可解释的对账误差", m.statement_max_err > 0,
          f"err={m.statement_max_err}")
    check("记录到账单对账误差", ms.statement_max_err >= 0)


def test_budget_cap():
    print("[预算闸门：预计触顶即释放在手容量并停止扩容]")
    sc = Scenario("r", Workload(7, base_curve()), drain=40)
    cap = 20.0
    m = run(sc, Controller(Policy.HEADROOM, budget_cap=cap))
    unbounded = run(sc, Controller(Policy.HEADROOM))
    check("发生预算拦截", m.budget_blocks > 0, f"{m.budget_blocks}")
    # 整时间片计费下，触发后在途节点最多再吃一片：超支有上界且可解释
    overshoot = m.total_cost - cap
    check("超支不超过触发时在手节点的一个时间片",
          overshoot <= m.max_footprint + 1e-9,
          f"cost={m.total_cost} overshoot={overshoot} footprint={m.max_footprint}")
    check("费用显著低于无预算上限", m.total_cost < unbounded.total_cost,
          f"{m.total_cost} vs {unbounded.total_cost}")


def main():
    for t in (test_replay_deterministic, test_active_capacity_invariant,
              test_naive_counts_unavailable, test_cold_start_timeout_path,
              test_release_after_next_scale, test_reorder_safe,
              test_billing_overlap_and_skew, test_budget_cap):
        t()
    print(f"\n{PASS} passed, {FAIL} failed")
    raise SystemExit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
