import uuid
from datetime import datetime, timedelta, timezone
from contextlib import asynccontextmanager

from fastapi import FastAPI, Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from core.db import get_db_session, TaskRecord, WorkerNode, TaskStatus, WorkerStatus
from core.redis_client import submit_task, close_redis


class TaskRequest(BaseModel):
    args:   list = Field(default_factory=list)
    kwargs: dict = Field(default_factory=dict)


class TaskResponse(BaseModel):
    task_id:    str
    task_name:  str
    status:     str
    created_at: datetime


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    # 优雅关闭连接池，防止 "Event loop is closed" 报错
    await close_redis()


app = FastAPI(
    title="Async Task Engine API",
    description="轻量级异步任务调度平台 (类 Celery)",
    version="1.0.0",
    lifespan=lifespan,
)


@app.post("/api/tasks/{task_name}", response_model=TaskResponse, status_code=status.HTTP_202_ACCEPTED)
async def create_task(
    task_name: str,
    payload: TaskRequest,
    session: AsyncSession = Depends(get_db_session),
):
    """
    提交异步任务。
    先写 DB 再推 Redis：确保 Worker 收到消息时 DB 记录已存在（单一数据源）。
    若 Redis 写入失败，DB 里会留下长期 PENDING 的任务，可用后台定时器重投。
    """
    task_id = str(uuid.uuid4())

    session.add(TaskRecord(
        task_id=task_id,
        task_name=task_name,
        args=payload.args,
        kwargs=payload.kwargs,
        status=TaskStatus.PENDING,
    ))
    try:
        await session.commit()
    except Exception as e:
        await session.rollback()
        raise HTTPException(status_code=500, detail=f"数据库写入失败: {e}")

    try:
        await submit_task(task_id=task_id, task_name=task_name)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"任务入队失败: {e}")

    task = await session.get(TaskRecord, task_id)
    return TaskResponse(
        task_id=task_id,
        task_name=task_name,
        status=TaskStatus.PENDING.value,
        created_at=task.created_at,
    )


@app.get("/api/tasks/{task_id}")
async def get_task_status(task_id: str, session: AsyncSession = Depends(get_db_session)):
    """查询任务状态与执行结果"""
    task = await session.get(TaskRecord, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    return {
        "task_id":         task.task_id,
        "task_name":       task.task_name,
        "status":          task.status.value,
        "result":          task.result,
        "error_traceback": task.error_traceback,
        "created_at":      task.created_at,
        "updated_at":      task.updated_at,
    }


@app.get("/api/workers")
async def list_active_workers(session: AsyncSession = Depends(get_db_session)):
    """
    查询活跃 Worker 列表。
    同时检查状态和心跳时间：防止 Worker 被强杀后没有发送 OFFLINE 信号的漏报。
    """
    threshold = datetime.now(timezone.utc) - timedelta(seconds=30)
    stmt = select(WorkerNode).where(
        WorkerNode.status == WorkerStatus.ONLINE,
        WorkerNode.last_heartbeat >= threshold,
    )
    result = await session.execute(stmt)
    workers = result.scalars().all()
    return [
        {
            "worker_id":      w.worker_id,
            "last_heartbeat": w.last_heartbeat,
            "status":         w.status.value,
        }
        for w in workers
    ]
