import os

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession

DATABASE_URL = (
    f"postgresql+asyncpg://"
    f"{os.getenv('PG_USER', 'quant')}:"
    f"{os.getenv('PG_PASSWORD', 'PG_QUANT_PWD_CHANGE_ME')}@"
    f"{os.getenv('PG_HOST', '192.168.251.1')}:"
    f"{os.getenv('PG_PORT', '5432')}/"
    f"{os.getenv('PG_DATABASE', 'quant_dev')}"
)

engine = create_async_engine(DATABASE_URL, echo=False)
_async_session_factory = async_sessionmaker(engine, expire_on_commit=False)


async def get_db():
    async with _async_session_factory() as session:
        yield session


async def init_db():
    async with engine.begin() as conn:
        pass


async def check_database() -> None:
    """Perform the lightweight dependency check used by M0 readiness.

    Keeping this query in the database module makes the health endpoint use the
    exact same engine and credentials as authentication requests.
    """

    async with engine.connect() as conn:
        await conn.execute(text("SELECT 1"))
