from aiokafka import TopicPartition
from prometheus_client import REGISTRY

from fin_pulse.worker.consumer import export_lag


class FakeLagConsumer:
    def __init__(self, positions, highwaters):
        self._positions = positions
        self._highwaters = highwaters

    def assignment(self):
        return set(self._positions)

    def highwater(self, tp):
        return self._highwaters.get(tp)

    async def position(self, tp):
        return self._positions[tp]


def tp(number):
    return TopicPartition("fin.events", number)


def lag(label):
    return REGISTRY.get_sample_value("fin_pulse_consumer_lag", {"partition": label})


async def test_lag_is_the_distance_between_highwater_and_position():
    consumer = FakeLagConsumer(
        positions={tp(11): 5, tp(12): 7},
        highwaters={tp(11): 15, tp(12): 7},
    )
    exported = set()
    await export_lag(consumer, exported)
    assert (lag("11"), lag("12")) == (10, 0)
    assert exported == {"11", "12"}


async def test_lag_never_goes_negative_and_unknown_highwater_is_skipped():
    consumer = FakeLagConsumer(
        positions={tp(13): 5, tp(14): 5},
        highwaters={tp(13): 3},
    )
    exported = set()
    await export_lag(consumer, exported)
    assert lag("13") == 0
    assert lag("14") is None
    assert exported == {"13"}


async def test_a_partition_that_moved_away_stops_being_reported():
    first = FakeLagConsumer(
        positions={tp(15): 1, tp(16): 1},
        highwaters={tp(15): 4, tp(16): 9},
    )
    exported = set()
    await export_lag(first, exported)
    assert (lag("15"), lag("16")) == (3, 8)

    second = FakeLagConsumer(positions={tp(15): 2}, highwaters={tp(15): 4})
    await export_lag(second, exported)
    assert lag("15") == 2
    assert lag("16") is None
    assert exported == {"15"}
