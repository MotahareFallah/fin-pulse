"""Worker entry point: `python -m fin_pulse.worker.main`."""

import asyncio
import logging
import signal

from fin_pulse.worker.consumer import run


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    # While the database is down, asyncpg's pool logs a traceback about once per
    # second as it tries to reconnect. The handler already reports every retry in one
    # line, so only real errors are kept from the pool.
    logging.getLogger("asyncpg.pool").setLevel(logging.ERROR)


async def _main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await run(stop)


def main() -> None:
    configure_logging()
    asyncio.run(_main())


if __name__ == "__main__":
    main()
