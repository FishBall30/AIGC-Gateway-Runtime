"""Real Lua execution under fakeredis; these are NOT Redis server integration tests."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

fakeredis = pytest.importorskip("fakeredis", reason="Install .[lua-test] for Lua emulation checks")
pytest.importorskip("lupa", reason="Lua engine is optional outside the pinned verification environment")
from redis.exceptions import ResponseError

SCRIPT = (Path(__file__).parents[1] / "scripts/redis_dual_bucket.lua").read_text("utf-8")


@pytest.fixture
def client():
    with fakeredis.FakeRedis(decode_responses=True) as value:
        yield value


def call(client, key="quota", args=(60, 60000, 1, 1000, 200, 120000)):
    return client.eval(SCRIPT, 1, key, *args)


def test_script_executes_via_evalsha_and_deducts_both_dimensions(client):
    sha = client.script_load(SCRIPT)
    result = client.evalsha(sha, 1, "quota", 60, 60000, 1, 1000, 200, 120000)
    assert result == [1, 0, 59, 59800]
    assert 0 < client.pttl("quota") <= 120000


@pytest.mark.parametrize("args", [(60, 60000, 1, 1000, 200, 120000.5), (60, 60000, 1, 1000, 1.5, 120000), (60, 60000, "nan", 1000, 200, 120000), (60, 60000, 1, 1000, 200, 10), (60, 60000, 1, 1000, 200, 0)])
def test_invalid_input_has_no_write_even_when_bucket_exists(client, args):
    client.hset("quota", mapping={"rpm": "12", "tpm": "345", "last_ms": "1"})
    before = client.hgetall("quota")
    with pytest.raises(ResponseError):
        call(client, args=args)
    assert client.hgetall("quota") == before
    assert client.pttl("quota") == -1


def test_impossible_request_never_creates_a_bucket(client):
    assert call(client, args=(1, 100, 1, 100, 101, 120000)) == [0, -1, 0, 0]
    assert not client.exists("quota")


@pytest.mark.parametrize("rpm,tpm", [(0, 60000), (60, 0)])
def test_either_dimension_denial_does_not_deduct_the_other(client, rpm, tpm):
    # A future last_ms makes refill zero without relying on fast test execution.
    client.hset("quota", mapping={"rpm": rpm, "tpm": tpm, "last_ms": "9000000000000"})
    result = call(client)
    assert result[0] == 0 and result[1] > 0
    assert float(client.hget("quota", "rpm")) == rpm
    assert float(client.hget("quota", "tpm")) == tpm
    assert client.hget("quota", "last_ms") == "9000000000000"


def test_old_timestamp_refills_both_buckets_and_caps_at_capacity(client):
    client.hset("quota", mapping={"rpm": 0, "tpm": 0, "last_ms": 0})
    assert call(client) == [1, 0, 59, 59800]


def test_corrupt_bucket_rejected_without_resetting_quota(client):
    client.hset("quota", mapping={"rpm": "invalid", "tpm": 500, "last_ms": 1})
    before = client.hgetall("quota")
    with pytest.raises(ResponseError, match="corrupt"):
        call(client)
    assert client.hgetall("quota") == before


@pytest.mark.parametrize("missing", ["rpm", "tpm", "last_ms"])
def test_partial_bucket_state_rejected_without_refill(client, missing):
    client.hset("quota", mapping={"rpm": 1, "tpm": 100, "last_ms": 1})
    client.hdel("quota", missing)
    before = client.hgetall("quota")
    with pytest.raises(ResponseError, match="incomplete"):
        call(client)
    assert client.hgetall("quota") == before


def test_shared_fake_server_serializes_concurrent_script_admission():
    server = fakeredis.FakeServer()
    clients = [fakeredis.FakeRedis(server=server) for _ in range(20)]
    try:
        # Freeze refill through a future stored timestamp: exactly five admissions.
        clients[0].hset("quota", mapping={"rpm": 5, "tpm": 500, "last_ms": 9000000000000})
        with ThreadPoolExecutor(max_workers=20) as pool:
            results = list(pool.map(lambda c: call(c, args=(5, 500, 1, 100, 100, 120000)), clients))
        assert sum(r[0] for r in results) == 5
        assert float(clients[0].hget("quota", "rpm")) == 0
        assert float(clients[0].hget("quota", "tpm")) == 0
    finally:
        for item in clients:
            item.close()


def test_emulator_demonstrates_script_error_does_not_rollback_prior_writes(client):
    with pytest.raises(ResponseError):
        client.eval("redis.call('SET', KEYS[1], 'written'); return redis.call('PEXPIRE', KEYS[1], '1.5')", 1, "sideeffect")
    assert client.get("sideeffect") == "written"
