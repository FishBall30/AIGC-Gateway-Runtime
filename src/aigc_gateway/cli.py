"""Command-line entry point for AIGC-Gateway-Runtime."""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

from .benchmark import run_all_benchmarks
from .server import GatewayHTTPServer


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="aigc-gateway", description="AIGC-Gateway-Runtime CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    serve_p = sub.add_parser("serve", help="Start OpenAI-compatible AI Inference Gateway + Async AIGC Server")
    serve_p.add_argument("--host", default="127.0.0.1")
    serve_p.add_argument("--port", type=int, default=8088)
    serve_p.add_argument("--live-upstream", action="store_true", help="Use OPENAI_BASE_URL, OPENAI_MODEL and OPENAI_API_KEY instead of simulation")

    bench_p = sub.add_parser("bench", help="Run the 4-experiment chaos & performance benchmark suite")
    bench_p.add_argument("--out", default="", help="Optional path to write JSON benchmark report")

    args = parser.parse_args(argv)

    if args.command == "serve":  # pragma: no cover
        srv = GatewayHTTPServer(host=args.host, port=args.port, live_upstream=args.live_upstream)
        print(f"AIGC-Gateway-Runtime listening on http://{srv.host}:{srv.port}")
        try:
            import time
            srv.start_background()
            while True:
                time.sleep(0.5)
        except KeyboardInterrupt:
            srv.shutdown()
        return 0

    if args.command == "bench":
        report = asyncio.run(run_all_benchmarks())
        payload = json.dumps(report, ensure_ascii=False, indent=2)
        if args.out:
            out_path = Path(args.out)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(payload, encoding="utf-8")
        print(payload)
        return 0

    return 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
