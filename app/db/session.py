from collections.abc import AsyncIterator

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import settings

engine = create_async_engine(
    settings.postgres.dsn,
    echo=settings.postgres.echo,
    pool_pre_ping=True,
    pool_size=settings.postgres.pool_size,
    max_overflow=settings.postgres.max_overflow,
)

SessionFactory = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)

consumer_engine = create_async_engine(
    settings.postgres.dsn,
    echo=settings.postgres.echo,
    pool_pre_ping=True,
    pool_size=settings.postgres.pool_size,
    max_overflow=settings.postgres.max_overflow,
    pool_timeout=5,
)
ConsumerSessionFactory = async_sessionmaker(consumer_engine, expire_on_commit=False, autoflush=False)


async def get_session() -> AsyncIterator[AsyncSession]:
    async with SessionFactory() as session:
        yield session


async def get_consumer_session() -> AsyncIterator[AsyncSession]:
    async with ConsumerSessionFactory() as session:
        yield session
