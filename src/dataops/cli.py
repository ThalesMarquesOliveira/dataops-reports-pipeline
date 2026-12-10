import argparse
import asyncio
import json
import logging
import sys
from datetime import date

from dataops.main import run_pipeline
from dataops.shared.config import load_settings
from dataops.shared.result import Err


def main() -> None:
    parser = argparse.ArgumentParser(prog="dataops")
    sub = parser.add_subparsers(dest="cmd", required=True)

    run_cmd = sub.add_parser("run", help="executa o pipeline completo")
    run_cmd.add_argument("--process-id", default=None)
    run_cmd.add_argument("--start", type=date.fromisoformat, default=None)
    run_cmd.add_argument("--end", type=date.fromisoformat, default=None)

    args = parser.parse_args()
    settings = load_settings()
    logging.basicConfig(level=settings.log_level, format="%(asctime)s %(levelname)s %(message)s")

    # psycopg 3 async requer SelectorEventLoop no Windows (ProactorEventLoop nao e suportado)
    loop_factory = asyncio.SelectorEventLoop if sys.platform == "win32" else None

    res = asyncio.run(
        run_pipeline(
            settings,
            process_id=args.process_id,
            start=args.start,
            end=args.end,
        ),
        loop_factory=loop_factory,
    )
    if isinstance(res, Err):
        print(f"[{res.error.code}] {res.error.message}", file=sys.stderr)
        sys.exit(1)

    print(json.dumps(res.value, ensure_ascii=False, indent=2))
