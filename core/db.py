import enum
from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import String, Text, JSON, DateTime, Enum, Index
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession

from core.config import settings

# pool_size + max_overflow 限制最大并发连接数，防止高并发下把数据库打崩
engine = create_async_engine(
    settings.MYSQL_URL,
    echo=False,
    pool_size=10,
    max_overflow=20,
)

# expire_on_commit=False: Session commit 后不过期对象属性，避免访问时触发额外查询
AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


class TaskStatus(str, enum.Enum):
    PENDING = "PENDING"   # 等待执行
    RUNNING = "RUNNING"   # 正在执行
    SUCCESS = "SUCCESS"   # 执行成功
    FAILED  = "FAILED"    # 执行失败
    RETRY   = "RETRY"     # 等待重试


class WorkerStatus(str, enum.Enum):
    ONLINE  = "ONLINE"
    OFFLINE = "OFFLINE"


class Base(DeclarativeBase):
    pass


class TaskRecord(Base):
    """任务流水表：记录任务的完整生命周期"""
    __tablename__ = "task_record"

    # 用 UUID 字符串做主键，方便分布式追踪
    task_id:         Mapped[str]           = mapped_column(String(36), primary_key=True)
    task_name:       Mapped[str]           = mapped_column(String(100), nullable=False)
    args:            Mapped[list]          = mapped_column(JSON, default=list)
    kwargs:          Mapped[dict]          = mapped_column(JSON, default=dict)
    status:          Mapped[TaskStatus]    = mapped_column(Enum(TaskStatus), default=TaskStatus.PENDING)
    result:          Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    error_traceback: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at:      Mapped[datetime]      = mapped_column(DateTime, default=lambda: datetime.now(timezone.utc))
    updated_at:      Mapped[datetime]      = mapped_column(
        DateTime,
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
    )

    # 复合索引加速后台 Dashboard 按状态/时间筛选
    __table_args__ = (
        Index("idx_status_created", "status", "created_at"),
        Index("idx_task_name", "task_name"),
    )


class WorkerNode(Base):
    """Worker 节点注册表：用于服务发现和宕机监控"""
    __tablename__ = "worker_node"

    # 格式建议：hostname-pid-uuid
    worker_id:       Mapped[str]           = mapped_column(String(100), primary_key=True)
    status:          Mapped[WorkerStatus]  = mapped_column(Enum(WorkerStatus), default=WorkerStatus.ONLINE)
    # 记录当前正在执行的任务 ID，方便排查卡死问题
    current_task_id: Mapped[Optional[str]] = mapped_column(String(36), nullable=True)
    last_heartbeat:  Mapped[datetime]      = mapped_column(DateTime, default=lambda: datetime.now(timezone.utc))


async def get_db_session():
    """FastAPI 依赖注入：提供异步数据库 Session"""
    async with AsyncSessionLocal() as session:
        yield session
