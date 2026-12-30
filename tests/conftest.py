import os

import pytest

from proofmesh_points.events import flush
from scripts.verify_staging_invariants import scratch_database, service


@pytest.hookimpl(wrapper=True, trylast=True)
def pytest_runtest_call(item):
    # Drain before pytest suspends stdout capture between the call and teardown.
    try:
        yield
    finally:
        flush()


@pytest.fixture
def dsn():
    if not (url := os.getenv("POINTS_TEST_DATABASE_URL")):
        pytest.skip("Requires a PostgreSQL test server with CREATEDB")
    return url


@pytest.fixture
async def api(dsn):
    async with scratch_database(dsn) as scratch, service(scratch) as (app, client):
        yield client, app.state.pool
