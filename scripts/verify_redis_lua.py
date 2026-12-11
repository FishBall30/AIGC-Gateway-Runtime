"""Run a small Lua contract smoke on fakeredis or an explicitly selected local Redis.

This command prints JSON to stdout and touches only UUID-namespaced keys that it
creates. Real mode never uses FLUSHDB; a connection failure is not a passing test.
Full edge/concurrency emulation coverage lives in tests/test_redis_lua_emulation.py.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.metadata
import json
from pathlib import Path
import uuid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("fake", "real"), default="fake")
    parser.add_argument("--port", type=int, default=6379, help="Real mode connects only to 127.0.0.1")
    args = parser.parse_args()
    import redis
    from redis.exceptions import ResponseError
    source = Path(__file__).with_name("redis_dual_bucket.lua").read_text("utf-8")
    report = {"backend": args.backend, "real_redis_tested": False, "script_sha256": hashlib.sha256(source.encode()).hexdigest(), "checks": {}}
    client = None
    keys = [f"cutflow-lua-check:{uuid.uuid4().hex}:{name}" for name in ("quota", "badttl", "oversized")]
    try:
        if args.backend == "fake":
            import fakeredis
            import lupa
            client = fakeredis.FakeRedis(decode_responses=True)
            report["environment"] = {"fakeredis": importlib.metadata.version("fakeredis"), "lupa": importlib.metadata.version("lupa"), "lua_version": list(lupa.LUA_VERSION), "redis_client": importlib.metadata.version("redis"), "scope": "Redis emulator plus embedded Lua; not server deployment"}
        else:
            client = redis.Redis(host="127.0.0.1", port=args.port, decode_responses=True, socket_connect_timeout=2, socket_timeout=2)
            client.ping()
            report["environment"] = {"redis_server": client.info("server").get("redis_version"), "scope": "One local Redis instance; no failover/cluster test"}
        admitted = client.eval(source, 1, keys[0], 60, 60000, 1, 1000, 200, 120000)
        report["checks"]["dual_deduction"] = admitted == [1, 0, 59, 59800]
        try:
            client.eval(source, 1, keys[1], 60, 60000, 1, 1000, 200, 120000.5)
            rejected = False
        except ResponseError:
            rejected = True
        report["checks"]["fractional_ttl_rejected_without_write"] = rejected and not client.exists(keys[1])
        result = client.eval(source, 1, keys[2], 1, 100, 1, 100, 101, 120000)
        report["checks"]["oversized_nonretryable_without_write"] = result == [0, -1, 0, 0] and not client.exists(keys[2])
        report["real_redis_tested"] = args.backend == "real"
    except Exception as exc:
        report["checks"]["execution_completed"] = False
        report["error_type"] = type(exc).__name__
    finally:
        if client is not None:
            try:
                client.delete(*keys)
            except Exception as exc:
                report["checks"]["cleanup_completed"] = False
                report["cleanup_error_type"] = type(exc).__name__
            client.close()
    report["status"] = "passed" if report["checks"] and all(report["checks"].values()) else "failed"
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
