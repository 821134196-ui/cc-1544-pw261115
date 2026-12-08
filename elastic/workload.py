"""可重放的峰谷任务流。

同一 seed 永远生成完全相同的到达序列（计划在构造时一次性展开），
因此任何一次实验都可以逐 tick 重放。
"""
import random


class Workload:
    def __init__(self, seed: int, curve: list[tuple[int, int]], jitter: float = 0.0):
        """
        curve: [(level, ticks), ...]  每个电平持续若干 tick 的任务到达量
        jitter: 在电平上叠加的高斯抖动标准差（截断到非负）
        """
        self.curve = list(curve)
        self.jitter = jitter
        rng = random.Random(seed)
        self._plan: list[int] = []
        for level, ticks in self.curve:
            for _ in range(ticks):
                n = level
                if jitter > 0:
                    n = max(0, int(round(level + rng.gauss(0.0, jitter))))
                self._plan.append(n)

    def arrivals(self, tick: int) -> int:
        return self._plan[tick] if 0 <= tick < len(self._plan) else 0

    @property
    def horizon(self) -> int:
        return len(self._plan)

    @property
    def total(self) -> int:
        return sum(self._plan)
