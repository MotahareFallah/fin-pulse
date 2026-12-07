import logging

from fin_pulse.worker.main import configure_logging


def test_pool_reconnect_warnings_are_silenced_but_handler_warnings_are_kept(caplog):
    configure_logging()
    caplog.set_level(logging.INFO)
    pool_logger = logging.getLogger("asyncpg.pool")
    pool_logger.warning("Failed to restore the pool connection floor")
    logging.getLogger("fin_pulse.worker.handler").warning("retrying in 1.0s")
    assert [record.name for record in caplog.records] == ["fin_pulse.worker.handler"]
