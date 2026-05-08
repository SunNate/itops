"""
多Agent协同IT运维智能体系统
============================
- MonitorAgent    : 定时采集指标，检测异常并上报
- CoordinatorAgent: 接收告警，统筹调度诊断与修复
- DiagnoseAgent   : 分析故障原因（模拟）
- RemediationAgent: 自动执行修复动作（模拟）
- NotifierAgent   : 发送通知（模拟）
所有Agent通过 asyncio.Queue 消息队列异步协同。
"""

import asyncio
import random
from dataclasses import dataclass, field
from typing import Dict, Any, List
from enum import Enum


# ---------- 消息类型与数据结构 ----------
class MsgType(Enum):
    ALERT = "alert"               # 监控 → 协调
    DIAGNOSE_REQ = "diagnose_req" # 协调 → 诊断
    DIAGNOSE_RESP = "diagnose_resp" # 诊断 → 协调
    REMEDIATE_REQ = "remediate_req" # 协调 → 修复
    REMEDIATE_DONE = "remediate_done" # 修复 → 协调
    NOTIFY = "notify"             # 协调 → 通知


@dataclass
class Message:
    type: MsgType
    source: str
    target: str
    payload: Dict[str, Any] = field(default_factory=dict)


# ---------- Agent 基类 ----------
class BaseAgent:
    def __init__(self, name: str):
        self.name = name
        self.inbox = asyncio.Queue()
        self.outbox: Dict[str, asyncio.Queue] = {}  # target_name -> queue

    def send(self, msg: Message):
        """发送消息到目标Agent的inbox"""
        if msg.target in self.outbox:
            asyncio.create_task(self._put(msg))
        else:
            print(f"[{self.name}] 错误: 未知目标 {msg.target}")

    async def _put(self, msg: Message):
        await self.outbox[msg.target].put(msg)

    async def receive(self, timeout=None):
        """从自己的inbox接收一条消息"""
        if timeout:
            return await asyncio.wait_for(self.inbox.get(), timeout=timeout)
        return await self.inbox.get()

    async def run(self):
        """子类需要实现自己的run循环"""
        raise NotImplementedError


# ---------- 具体 Agent ----------
class MonitorAgent(BaseAgent):
    """监控Agent：定期采集虚拟主机指标，发现异常发出告警"""
    def __init__(self, name, coordinator_name, interval=3):
        super().__init__(name)
        self.coordinator = coordinator_name
        self.interval = interval
        self.hosts = {
            "web-server-01": {"cpu": 45, "mem": 60, "disk": 70},
            "db-server-01": {"cpu": 30, "mem": 80, "disk": 50},
        }
        # 阈值
        self.thresholds = {"cpu": 90, "mem": 90, "disk": 90}

    async def run(self):
        print(f"[{self.name}] 开始监控 {len(self.hosts)} 台主机...")
        while True:
            await asyncio.sleep(self.interval)
            # 模拟指标波动
            for host, metrics in self.hosts.items():
                metrics["cpu"] += random.randint(-10, 15)
                metrics["mem"] += random.randint(-5, 10)
                metrics["disk"] += random.randint(0, 5)
                # 钳位在 0~100
                for k in metrics:
                    metrics[k] = max(0, min(100, metrics[k]))

                # 检查阈值
                for metric, value in metrics.items():
                    if value > self.thresholds[metric]:
                        alert = Message(
                            type=MsgType.ALERT,
                            source=self.name,
                            target=self.coordinator,
                            payload={
                                "host": host,
                                "metric": metric,
                                "value": value,
                                "threshold": self.thresholds[metric],
                                "timestamp": asyncio.get_event_loop().time()
                            }
                        )
                        print(f"[{self.name}] ⚠️ 告警: {host} {metric}={value}% (>{self.thresholds[metric]}%)")
                        self.send(alert)


class CoordinatorAgent(BaseAgent):
    """协调Agent：接收告警，创建诊断任务，根据诊断结果指挥修复，并通知"""
    def __init__(self, name, diagnose_agent, remediate_agent, notifier_agent):
        super().__init__(name)
        self.diagnose_agent = diagnose_agent
        self.remediate_agent = remediate_agent
        self.notifier_agent = notifier_agent
        self.pending_tasks = {}  # alert_id -> 状态

    async def run(self):
        print(f"[{self.name}] 协调器启动，等待告警...")
        counter = 0
        while True:
            msg = await self.receive()
            if msg.type == MsgType.ALERT:
                counter += 1
                alert_id = f"ALERT-{counter}"
                self.pending_tasks[alert_id] = {"status": "diagnosing", "alert": msg.payload}
                print(f"[{self.name}] 收到告警 {alert_id}, 指派诊断")
                # 发送诊断请求
                diag_req = Message(
                    type=MsgType.DIAGNOSE_REQ,
                    source=self.name,
                    target=self.diagnose_agent,
                    payload={"alert_id": alert_id, **msg.payload}
                )
                self.send(diag_req)

            elif msg.type == MsgType.DIAGNOSE_RESP:
                alert_id = msg.payload["alert_id"]
                if alert_id in self.pending_tasks:
                    self.pending_tasks[alert_id]["status"] = "diagnosed"
                    diagnosis = msg.payload["diagnosis"]
                    print(f"[{self.name}] 诊断完成 {alert_id}: {diagnosis}")
                    # 如果需要修复（这里总是模拟需要）
                    if diagnosis.get("action") == "restart_service":
                        rem_req = Message(
                            type=MsgType.REMEDIATE_REQ,
                            source=self.name,
                            target=self.remediate_agent,
                            payload={"alert_id": alert_id, **msg.payload}
                        )
                        self.send(rem_req)
                        self.pending_tasks[alert_id]["status"] = "repairing"
                    else:
                        # 无需修复，直接通知
                        self._notify(alert_id, "无操作")

            elif msg.type == MsgType.REMEDIATE_DONE:
                alert_id = msg.payload["alert_id"]
                if alert_id in self.pending_tasks:
                    self.pending_tasks[alert_id]["status"] = "repaired"
                    result = msg.payload.get("result", "成功")
                    print(f"[{self.name}] 修复完成 {alert_id}: {result}")
                    self._notify(alert_id, result)
                    # 任务结束，可以从pending移除（保留用于演示）

    def _notify(self, alert_id, result):
        alert = self.pending_tasks.get(alert_id, {}).get("alert", {})
        notify_msg = Message(
            type=MsgType.NOTIFY,
            source=self.name,
            target=self.notifier_agent,
            payload={
                "alert_id": alert_id,
                "host": alert.get("host"),
                "metric": alert.get("metric"),
                "value": alert.get("value"),
                "result": result
            }
        )
        self.send(notify_msg)


class DiagnoseAgent(BaseAgent):
    """诊断Agent：根据告警信息分析原因，返回建议动作"""
    async def run(self):
        print(f"[{self.name}] 诊断Agent就绪")
        while True:
            msg = await self.receive()
            if msg.type == MsgType.DIAGNOSE_REQ:
                alert_id = msg.payload["alert_id"]
                host = msg.payload["host"]
                metric = msg.payload["metric"]
                value = msg.payload["value"]
                # 模拟网络延迟
                await asyncio.sleep(random.uniform(0.5, 1.5))
                # 简单规则映射
                if metric in ("cpu", "mem"):
                    diagnosis = {"cause": "进程异常占用", "action": "restart_service", "service": "app-service"}
                elif metric == "disk":
                    diagnosis = {"cause": "日志文件过大", "action": "cleanup_logs", "path": "/var/log"}
                else:
                    diagnosis = {"cause": "未知", "action": "none"}

                resp = Message(
                    type=MsgType.DIAGNOSE_RESP,
                    source=self.name,
                    target=msg.source,  # 回复给协调器
                    payload={
                        "alert_id": alert_id,
                        "host": host,
                        "metric": metric,
                        "diagnosis": diagnosis
                    }
                )
                print(f"[{self.name}] 诊断 {alert_id} -> {diagnosis['action']}")
                self.send(resp)


class RemediationAgent(BaseAgent):
    """修复Agent：执行具体修复操作（模拟）"""
    async def run(self):
        print(f"[{self.name}] 修复Agent就绪")
        while True:
            msg = await self.receive()
            if msg.type == MsgType.REMEDIATE_REQ:
                alert_id = msg.payload["alert_id"]
                diagnosis = msg.payload["diagnosis"]
                action = diagnosis["action"]
                print(f"[{self.name}] 执行修复 {alert_id}: {action}")
                await asyncio.sleep(random.uniform(1.0, 2.0))  # 模拟修复耗时
                if action == "restart_service":
                    result = f"已重启服务 {diagnosis.get('service', 'unknown')}"
                elif action == "cleanup_logs":
                    result = f"已清理 {diagnosis.get('path', '/var/log')} 下的旧日志"
                else:
                    result = "无操作"
                done_msg = Message(
                    type=MsgType.REMEDIATE_DONE,
                    source=self.name,
                    target=msg.source,
                    payload={"alert_id": alert_id, "result": result}
                )
                self.send(done_msg)


class NotifierAgent(BaseAgent):
    """通知Agent：将处理结果输出（模拟发送邮件/短信）"""
    async def run(self):
        print(f"[{self.name}] 通知Agent就绪")
        while True:
            msg = await self.receive()
            if msg.type == MsgType.NOTIFY:
                payload = msg.payload
                print(f"[{self.name}] 📧 发送通知: 告警{payload['alert_id']} "
                      f"主机{payload['host']} {payload['metric']}异常已处理 -> {payload['result']}")


# ---------- 系统组装与启动 ----------
async def main():
    # 创建各个Agent实例
    monitor = MonitorAgent("MonitorAgent", "CoordinatorAgent", interval=4)
    coordinator = CoordinatorAgent("CoordinatorAgent",
                                   diagnose_agent="DiagnoseAgent",
                                   remediate_agent="RemediationAgent",
                                   notifier_agent="NotifierAgent")
    diagnose = DiagnoseAgent("DiagnoseAgent")
    remediate = RemediationAgent("RemediationAgent")
    notifier = NotifierAgent("NotifierAgent")

    agents = [monitor, coordinator, diagnose, remediate, notifier]

    # 建立Agent之间的通信 outbox 映射
    # 注意协调器需要能看到其他Agent的inbox
    coordinator.outbox = {
        "DiagnoseAgent": diagnose.inbox,
        "RemediationAgent": remediate.inbox,
        "NotifierAgent": notifier.inbox
    }
    monitor.outbox = {
        "CoordinatorAgent": coordinator.inbox
    }
    diagnose.outbox = {
        "CoordinatorAgent": coordinator.inbox
    }
    remediate.outbox = {
        "CoordinatorAgent": coordinator.inbox
    }
    notifier.outbox = {}  # 不再转发

    # 启动所有Agent协程
    tasks = [asyncio.create_task(agent.run()) for agent in agents]

    # 运行30秒后自动停止（演示足够）
    await asyncio.sleep(30)
    print("\n===== 演示结束，停止所有Agent =====")
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(main())