import asyncio
import logging
import signal
import socket
import uuid
import time
import traceback
import multiprocessing
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from functools import wraps

from sqlalchemy import update, func
from sqlalchemy.ext.asyncio import AsyncSession

from core.db import AsyncSessionLocal, TaskRecord, WorkerNode, TaskStatus, WorkerStatus
from core.redis_client import (
    init_stream_group, fetch_tasks, ack_task,
    acquire_gc_lock, release_gc_lock, autoclaim_stale_tasks, close_redis,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def with_db_session(func_to_decorate):
    """方法级 Session 注入：自动分配和回收 DB Session"""
    @wraps(func_to_decorate)
    async def wrapper(*args, **kwargs):
        async with AsyncSessionLocal() as session:
            kwargs["session"] = session
            return await func_to_decorate(*args, **kwargs)
    return wrapper


# --- 任务注册表 ---

def cpu_heavy_task(x: int, y: int) -> int:
    """模拟 CPU 密集型任务（跑在 ProcessPoolExecutor，不阻塞事件循环）"""
    logger.info(f"CPU 计算: {x} + {y}")
    time.sleep(3)
    return x + y


def io_heavy_task(url: str) -> str:
    """模拟 IO 密集型同步任务（跑在 ThreadPoolExecutor，不阻塞事件循环）"""
    logger.info(f"IO 请求: {url}")
    time.sleep(2)
    return f"Success fetched {url}"


TASK_REGISTRY: dict[str, dict] = {
    "add_numbers": {"func": cpu_heavy_task, "type": "cpu"},
    "fetch_url":   {"func": io_heavy_task,  "type": "io"},
}


# --- Worker ---

class TaskWorker:
    def __init__(self):
        self.worker_id = f"{socket.gethostname()}-{multiprocessing.current_process().pid}-{str(uuid.uuid4())[:8]}"
        self.stop_event = asyncio.Event()
        # CPU 密集型任务用进程池绕过 GIL；IO 密集型同步任务用线程池
        self.process_pool = ProcessPoolExecutor(max_workers=multiprocessing.cpu_count())
        self.thread_pool  = ThreadPoolExecutor(max_workers=10)
        logger.info(f"Worker [{self.worker_id}] 初始化完成")

    # --- DB 原子操作 ---

    @with_db_session
    async def register_node(self, session: AsyncSession = None):
        """向 MySQL 注册当前节点"""
        session.add(WorkerNode(worker_id=self.worker_id, status=WorkerStatus.ONLINE))
        await session.commit()

    @with_db_session
    async def _send_heartbeat(self, session: AsyncSession = None):
        await session.execute(
            update(WorkerNode)
            .where(WorkerNode.worker_id == self.worker_id)
            .values(last_heartbeat=func.now())
        )
        await session.commit()

    @with_db_session
    async def _set_offline(self, session: AsyncSession = None):
        await session.execute(
            update(WorkerNode)
            .where(WorkerNode.worker_id == self.worker_id)
            .values(status=WorkerStatus.OFFLINE)
        )
        await session.commit()

    @with_db_session
    async def process_task(self, message_id: str, task_data: dict, session: AsyncSession = None):
        """处理单个任务：幂等校验 → 路由执行 → 落库 → ACK"""
        task_id   = task_data.get("task_id")
        task_name = task_data.get("task_name")

        # 幂等保护：已终态的任务直接 ACK，不重复执行
        task = await session.get(TaskRecord, task_id)
        if not task or task.status in (TaskStatus.SUCCESS, TaskStatus.FAILED):
            logger.info(f"任务 {task_id} 已处理，触发幂等保护")
            await ack_task(message_id)
            return

        task.status = TaskStatus.RUNNING
        await session.commit()

        if task_name not in TASK_REGISTRY:
            task.status = TaskStatus.FAILED
            task.error_traceback = f"未知任务: {task_name}"
            await session.commit()
            await ack_task(message_id)
            return

        task_info    = TASK_REGISTRY[task_name]
        func_to_run  = task_info["func"]
        exec_type    = task_info["type"]
        args         = task.args or []
        kwargs       = task.kwargs or {}

        loop = asyncio.get_running_loop()
        try:
            # run_in_executor 将阻塞调用卸载到进程/线程池，事件循环不阻塞
            if exec_type == "cpu":
                result = await loop.run_in_executor(self.process_pool, func_to_run, *args)
            else:
                result = await loop.run_in_executor(self.thread_pool, lambda: func_to_run(*args, **kwargs))
            task.status = TaskStatus.SUCCESS
            task.result = str(result)
            logger.info(f"任务 {task_id} 执行成功: {result}")
        except Exception as e:
            task.status = TaskStatus.FAILED
            task.error_traceback = traceback.format_exc()
            logger.error(f"任务 {task_id} 执行失败: {e}")

        # 先落库，再 ACK；顺序不能反——防止 ACK 后 DB 写入失败导致任务丢失
        await session.commit()
        await ack_task(message_id)

    # --- 后台协程 ---

    async def heartbeat_loop(self):
        """每 5 秒向 DB 更新心跳时间戳"""
        while not self.stop_event.is_set():
            try:
                await self._send_heartbeat()
            except Exception as e:
                logger.error(f"心跳失败: {e}")
            await asyncio.sleep(5)

    async def gc_collector_loop(self):
        """
        GC 巡检：用分布式锁选出一个 Leader，由 Leader 执行 XAUTOCLAIM。
        避免所有 Worker 同时扫描 PEL，造成重复认领。
        cursor 用于分页扫描，回到 "0-0" 说明本轮扫描完毕，休眠 60s。
        """
        cursor = "0-0"
        while not self.stop_event.is_set():
            try:
                if await acquire_gc_lock(self.worker_id, lock_timeout=30):
                    logger.debug(f"[{self.worker_id}] 获得 GC Leader 锁，开始巡检")
                    cursor, claimed = await autoclaim_stale_tasks(
                        worker_id=self.worker_id, start_id=cursor, count=10
                    )
                    for msg_id, task_data in claimed:
                        asyncio.create_task(self.process_task(msg_id, task_data))
                    await release_gc_lock(self.worker_id)
                    await asyncio.sleep(60 if cursor == "0-0" else 1)
                else:
                    await asyncio.sleep(10)
            except Exception as e:
                logger.error(f"GC 巡检异常: {e}")
                await asyncio.sleep(5)

    async def main_pull_loop(self):
        """主消费循环：阻塞拉取新任务，每批最多 5 条，并发执行"""
        while not self.stop_event.is_set():
            try:
                tasks = await fetch_tasks(self.worker_id, count=5, block=2000)
                for message_id, task_data in tasks:
                    asyncio.create_task(self.process_task(message_id, task_data))
            except Exception as e:
                logger.error(f"拉取任务异常: {e}")
                await asyncio.sleep(2)

    # --- 生命周期 ---

    async def start(self):
        await init_stream_group()
        await self.register_node()
        logger.info("Worker 开始监听任务队列...")
        await asyncio.gather(
            asyncio.create_task(self.heartbeat_loop()),
            asyncio.create_task(self.gc_collector_loop()),
            asyncio.create_task(self.main_pull_loop()),
        )

    async def shutdown(self):
        logger.warning(f"收到退出信号，Worker [{self.worker_id}] 优雅停机中...")
        self.stop_event.set()
        await self._set_offline()
        self.process_pool.shutdown(wait=True)
        self.thread_pool.shutdown(wait=True)
        await close_redis()
        logger.info("资源清理完毕，安全退出")


async def main():
    worker = TaskWorker()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(worker.shutdown()))
    try:
        await worker.start()
    except asyncio.CancelledError:
        pass


if __name__ == "__main__":
    asyncio.run(main())
