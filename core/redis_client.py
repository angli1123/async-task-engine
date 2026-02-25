import logging

from redis.asyncio import Redis
from redis.exceptions import ResponseError

from core.config import settings

logger = logging.getLogger(__name__)

# decode_responses=True 自动将 Redis 返回的 bytes 解码为 str
redis_client = Redis.from_url(
    settings.REDIS_URL,
    decode_responses=True,
    max_connections=10,
)

# 模块级缓存 Lua 脚本，避免每次调用都重建 Script 对象
# 逻辑：只有锁的 value 等于自己的 worker_id 才删除，保证"校验+删除"的原子性
_RELEASE_LOCK_SCRIPT = redis_client.register_script("""
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
""")

GC_LOCK_KEY = "lock:gc_leader"


async def init_stream_group():
    """
    初始化 Stream 消费者组，系统启动时调用一次。
    mkstream=True：Stream 不存在时自动创建。
    '$'：消费者组从最新消息开始消费（对旧积压消息不感兴趣）。
    """
    try:
        await redis_client.xgroup_create(
            name=settings.REDIS_STREAM_NAME,
            groupname=settings.REDIS_GROUP_NAME,
            id="$",
            mkstream=True,
        )
        logger.info(f"消费者组 [{settings.REDIS_GROUP_NAME}] 创建成功")
    except ResponseError as e:
        if "BUSYGROUP Consumer Group name already exists" in str(e):
            logger.info("消费者组已存在，跳过创建")
        else:
            raise


async def submit_task(task_id: str, task_name: str) -> str:
    """生产者：将任务发布到 Redis Stream（等价于 Celery 的 apply_async）"""
    return await redis_client.xadd(
        name=settings.REDIS_STREAM_NAME,
        fields={"task_id": task_id, "task_name": task_name},
        maxlen=100000,    # 队列上限，防止 Stream 无限增长
        approximate=True, # '~' 允许少量误差以换取高性能
    )


async def fetch_tasks(worker_id: str, count: int = 1, block: int = 2000):
    """
    消费者：从 Stream 阻塞读取任务。
    '>'：只拉取从未被分配给任何消费者的新消息。
    block：无消息时最多阻塞 N ms，避免 CPU 空转。
    """
    tasks = await redis_client.xreadgroup(
        groupname=settings.REDIS_GROUP_NAME,
        consumername=worker_id,
        streams={settings.REDIS_STREAM_NAME: ">"},
        count=count,
        block=block,
    )
    # xreadgroup 返回 [[stream_name, [(msg_id, fields), ...]]]，只监听一个 Stream 取 [0][1]
    return tasks[0][1] if tasks else []


async def ack_task(message_id: str):
    """
    消费者确认（ACK）：任务落库后通知 Redis 从 PEL（Pending Entries List）移除。
    不 ACK 的消息会留在 PEL，可被 XAUTOCLAIM 重新投递，实现 at-least-once 语义。
    """
    await redis_client.xack(
        settings.REDIS_STREAM_NAME,
        settings.REDIS_GROUP_NAME,
        message_id,
    )


async def autoclaim_stale_tasks(
    worker_id: str,
    min_idle_time: int = 600_000,
    start_id: str = "0-0",
    count: int = 10,
) -> tuple[str, list]:
    """
    XAUTOCLAIM：强制认领 PEL 中超时未 ACK 的僵尸任务（Redis 6.2+）。
    min_idle_time：消息在 PEL 中超过此时长（ms）才会被认领，默认 10 分钟。
    返回 (next_cursor, claimed_messages)，next_cursor 用于分页扫描。
    """
    result = await redis_client.xautoclaim(
        name=settings.REDIS_STREAM_NAME,
        groupname=settings.REDIS_GROUP_NAME,
        consumername=worker_id,
        min_idle_time=min_idle_time,
        start_id=start_id,
        count=count,
    )
    next_cursor, claimed = result[0], result[1]
    if claimed:
        logger.info(f"Worker [{worker_id}] 认领了 {len(claimed)} 个僵尸任务")
    return next_cursor, claimed


async def acquire_gc_lock(worker_id: str, lock_timeout: int = 30) -> bool:
    """
    用 SET NX EX 原子操作获取分布式锁。
    NX（Not Exists）+ EX（Expire）在单条命令内完成，没有竞态窗口。
    lock_timeout 防止持锁者崩溃后造成死锁。
    """
    result = await redis_client.set(
        name=GC_LOCK_KEY,
        value=worker_id,
        nx=True,
        ex=lock_timeout,
    )
    return bool(result)


async def release_gc_lock(worker_id: str):
    """安全释放分布式锁：Lua 脚本保证"校验归属+删除"的原子性"""
    try:
        await _RELEASE_LOCK_SCRIPT(keys=[GC_LOCK_KEY], args=[worker_id])
    except Exception as e:
        logger.error(f"释放 GC 锁失败: {e}")


async def close_redis():
    """优雅关闭 Redis 连接池"""
    await redis_client.aclose()
