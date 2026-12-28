import asyncio
import logging
import os

from alembic import context
from sqlalchemy import Connection, pool
from sqlalchemy.ext.asyncio import create_async_engine

from yizhan.db.models import Base

config = context.config
if config.cmd_opts is not None:  # run from the command line: show what happens
    logging.basicConfig(level=logging.INFO, format="%(message)s")


def database_url() -> str:
    # Tests set the option; everywhere else the environment is the source (contracts section 1).
    return config.get_main_option("sqlalchemy.url") or os.environ["DATABASE_URL"]


def run_migrations(connection: Connection) -> None:
    context.configure(connection=connection, target_metadata=Base.metadata)
    with context.begin_transaction():
        context.run_migrations()


async def run() -> None:
    engine = create_async_engine(database_url(), poolclass=pool.NullPool)
    async with engine.connect() as connection:
        await connection.run_sync(run_migrations)
    await engine.dispose()


asyncio.run(run())
