"""峰谷可重放任务 × 三类故障 × 两种扩容策略的批量实验。

运行：python3 -m experiments
输出：终端对比表 + results.csv（工作目录）
"""
import csv

from elastic.controller import Controller, NaiveController, Policy
from elastic.engine import Scenario, run
from elastic.workload import Workload

# 峰谷曲线：爬坡 -> 高峰 -> 深谷（触发缩容）-> 第二高峰（释放确认尚未回来）-> 回落
CURVE = [
    (2, 6),    # 爬坡
    (8, 10),   # 高峰
    (1, 5),    # 深谷：集中缩容
    (8, 10),   # 第二高峰：释放确认窗口内重新扩容
    (3, 6),    # 回落
]


def scenarios() -> list[Scenario]:
    # 正常冷启动 3~4 tick（+1~3 回执延迟），控制器超时阈值 6；注入节点强制 8 tick 必超时
    return [
        Scenario("baseline 无故障", Workload(7, CURVE)),
        Scenario("冷启动超时(每3次扩容注入长冷启)", Workload(7, CURVE),
                 cold_start_base=3, cold_start_jitter=1,
                 cold_start_timeout=6, timeout_every_k=3,
                 release_base=2, release_jitter=1),
        Scenario("节点回执重排", Workload(7, CURVE),
                 net_base_delay=1, net_jitter=3, reorder=True),
        Scenario("账单时钟偏移 +6 tick", Workload(7, CURVE),
                 clock_skew=6, slice_length=5),
        Scenario("三故障叠加", Workload(7, CURVE),
                 cold_start_base=3, cold_start_jitter=1, cold_start_timeout=6,
                 timeout_every_k=3, release_base=2, release_jitter=1,
                 net_base_delay=1, net_jitter=3, reorder=True,
                 clock_skew=6, slice_length=5),
        Scenario("预算受限 cap=45（无其他故障）", Workload(7, CURVE),
                 budget_cap=45.0),
    ]


def build(policy, scenario, naive=False):
    cls = NaiveController if naive else Controller
    return cls(policy=policy,
               max_concurrent=scenario.max_concurrent,
               cold_start_timeout=scenario.cold_start_timeout,
               slice_length=scenario.slice_length,
               budget_cap=scenario.budget_cap)


def main() -> None:
    rows = []
    header = ("场景", "策略", "完成/到达", "末尾积压", "峰值积压",
              "平均等待", "最大等待", "扩容次数", "释放次数",
              "超时次数", "暂缓轮次", "预算拦截",
              "峰值计费占用", "总费用", "释放重叠费", "视图误判")
    print("\t".join(header))
    for sc in scenarios():
        for policy in (Policy.HEADROOM, Policy.DEFER):
            for naive in (False, True):
                m = run(sc, build(policy, sc, naive))
                tag = policy.value + ("[误算容量]" if naive else "")
                avg_wait = m.wait_total / m.completed if m.completed else 0.0
                row = [sc.name, tag, f"{m.completed}/{m.total_arrivals}",
                       m.backlog_end, m.max_backlog, f"{avg_wait:.2f}",
                       m.max_wait, m.provision_calls, m.release_calls,
                       m.timeout_calls, m.defer_ticks, m.budget_blocks,
                       m.max_footprint, f"{m.total_cost:.1f}",
                       f"{m.overlap_cost:.1f}", m.capacity_mismatches]
                rows.append(row)
                print("\t".join(str(x) for x in row))
        print("-" * 110)

    with open("results.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    print("已写出 results.csv")


if __name__ == "__main__":
    main()
