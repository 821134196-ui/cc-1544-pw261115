"""共享数据模型：节点真实状态与消息收据。"""
from dataclasses import dataclass, field
from enum import Enum


class NodeState(Enum):
    """云平台侧的节点真实状态。"""

    REQUESTED = "REQUESTED"      # 扩容已受理，冷启动中：占用预算/配额，不可服务
    ACTIVE = "ACTIVE"            # 就绪：可派发任务
    RELEASING = "RELEASING"      # 释放已发起、确认未到：不可派新任务，但仍按时间片计费
    TERMINATED = "TERMINATED"    # 释放确认到达：生命周期结束，停止计费


class ReceiptType(Enum):
    READY = "READY"              # 节点就绪回执
    RELEASED = "RELEASED"        # 释放完成确认
    STATEMENT = "STATEMENT"      # 计费账单


@dataclass
class Node:
    node_id: int
    requested_tick: int
    state: NodeState = NodeState.REQUESTED
    ready_tick: int | None = None
    release_tick: int | None = None
    terminated_tick: int | None = None
    aborted: bool = False        # 就绪前就被释放（冷启动超时路径）
    ordinal: int = 0             # 第几次扩容受理，用于故障注入


@dataclass
class Receipt:
    rtype: ReceiptType
    node_id: int | None
    payload: dict = field(default_factory=dict)
    created_tick: int = 0
    deliver_tick: int = 0
