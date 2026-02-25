import asyncio
from core.db import engine, Base

async def init_models():
    async with engine.begin() as conn:
        print("开始创建数据库表...")
        # 生产环境通常用 Alembic 做迁移，本地开发为了方便直接 create_all
        await conn.run_sync(Base.metadata.drop_all)   # 清空旧表
        await conn.run_sync(Base.metadata.create_all) # 创建新表
        print("表创建完成！")

    # 关键修复：在事件循环关闭前，显式销毁连接池，释放底层 Socket 资源
    await engine.dispose()

if __name__ == "__main__":
    asyncio.run(init_models())