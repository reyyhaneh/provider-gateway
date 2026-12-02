import asyncio

import pytest
from asgiref.sync import sync_to_async
from django.db import connections


@pytest.fixture(autouse=True)
def close_async_database_connections():
    yield
    # Tests invoke views with asyncio.run rather than Django's request handler.
    # Close its thread-sensitive ORM connection before the test DB is dropped.
    async def close_worker_connection():
        await sync_to_async(connections.close_all, thread_sensitive=True)()
    asyncio.run(close_worker_connection())
