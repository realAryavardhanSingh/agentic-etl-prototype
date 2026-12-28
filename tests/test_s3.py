import json

import pytest

from agentic_etl.adapters.s3 import write_batch

ROWS = [{"event_id": "a", "amount": 1.5}, {"event_id": "b", "amount": None}]


class FakeS3:
    def __init__(self):
        self.objects = {}

    def put_object(self, **request):
        self.objects[request["Bucket"], request["Key"]] = request["Body"]


def test_rows_come_back_as_they_went_in():
    s3 = FakeS3()
    key = write_batch(ROWS, "shop", "/released/", s3)
    assert key.startswith("released/")
    lines = s3.objects["shop", key].decode().splitlines()
    assert [json.loads(line) for line in lines] == ROWS


def test_the_same_batch_twice_is_one_object():
    s3 = FakeS3()
    assert write_batch(ROWS, "shop", "", s3) == write_batch(ROWS, "shop", "", s3)
    write_batch(ROWS[:1], "shop", "", s3)
    assert len(s3.objects) == 2


def test_an_empty_batch_is_refused():
    with pytest.raises(ValueError):
        write_batch([], "shop", "released", FakeS3())


def test_a_failed_write_is_not_hidden():
    class Broken:
        def put_object(self, **request):
            raise ConnectionError("no route")

    with pytest.raises(ConnectionError):
        write_batch(ROWS, "shop", "released", Broken())
