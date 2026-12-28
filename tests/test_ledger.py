import dataclasses

from agentic_etl.ledger import Ledger


def filled():
    log = Ledger()
    log.add("sensor", "Something broke", {"k": 5})
    log.add("proposal", "Try this", {"k": 5, "plan": []}, "Simulated agent")
    log.add("promoted", "It works", {"k": 29})
    return log


def test_an_untouched_log_verifies():
    assert filled().verify()
    assert Ledger().verify()


def test_any_change_is_noticed():
    for i in range(3):
        for change in ({"text": "x"}, {"kind": "x"}, {"label": "x"}, {"data": {"k": 6}}):
            log = filled()
            log.entries[i] = dataclasses.replace(log.entries[i], **change)
            assert not log.verify()


def test_a_missing_or_moved_entry_is_noticed():
    log = filled()
    del log.entries[1]
    assert not log.verify()
    log = filled()
    log.entries.reverse()
    assert not log.verify()


def test_later_changes_to_the_data_do_not_reach_the_log():
    log, data = Ledger(), {"plan": [1]}
    log.add("proposal", "x", data)
    data["plan"].append(2)
    assert log.verify()
