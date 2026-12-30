import pytest

from proofmesh_points.events import flush


@pytest.hookimpl(wrapper=True, trylast=True)
def pytest_runtest_call(item):
    # Drain before pytest suspends stdout capture between the call and teardown.
    try:
        yield
    finally:
        flush()
