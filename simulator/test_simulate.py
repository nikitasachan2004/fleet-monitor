from simulate import reconcile_buffer


def test_reconcile_buffer_keeps_only_unacked():
    chunk = [
        {"event_id": "a", "seq": 1},
        {"event_id": "b", "seq": 2},
        {"event_id": "c", "seq": 3},
        {"event_id": "d", "seq": 4},
    ]
    results = [
        {"index": 0, "status": "accepted"},
        {"index": 1, "status": "duplicate"},
        {"index": 2, "status": "rejected"},
    ]
    remaining = reconcile_buffer(chunk, results)
    assert remaining == [{"event_id": "d", "seq": 4}]
