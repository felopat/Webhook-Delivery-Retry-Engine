from collections.abc import AsyncGenerator

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app import security
from app.config import settings
from app.db import get_db
from app.main import app

TEST_DB_URL = settings.test_database_url or settings.database_url


@pytest.fixture(autouse=True)
def mock_public_dns_resolver(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep tests offline and deterministic by resolving non-local hostnames to a public IP."""
    monkeypatch.setattr(security, "default_resolver", lambda hostname: ["93.184.216.34"])


@pytest_asyncio.fixture
async def db_session() -> AsyncGenerator[AsyncSession, None]:
    engine = create_async_engine(TEST_DB_URL, poolclass=NullPool, echo=False)
    session_factory = async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    async with session_factory() as session:
        await session.execute(
            text(
                "TRUNCATE TABLE delivery_attempts, deliveries, webhook_events, endpoints "
                "RESTART IDENTITY CASCADE"
            )
        )
        await session.commit()
        yield session

    async with session_factory() as cleanup_session:
        await cleanup_session.execute(
            text(
                "TRUNCATE TABLE delivery_attempts, deliveries, webhook_events, endpoints "
                "RESTART IDENTITY CASCADE"
            )
        )
        await cleanup_session.commit()

    await engine.dispose()


@pytest_asyncio.fixture
async def client(db_session: AsyncSession) -> AsyncGenerator[AsyncClient, None]:
    session_factory = async_sessionmaker(
        bind=db_session.bind,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    async def override_get_db() -> AsyncGenerator[AsyncSession, None]:
        async with session_factory() as session:
            yield session

    def override_get_url_resolver() -> security.Resolver:
        return security.default_resolver

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[security.get_url_resolver] = override_get_url_resolver
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as async_client:
        yield async_client
    app.dependency_overrides.clear()
