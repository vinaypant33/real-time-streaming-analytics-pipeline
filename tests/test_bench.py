from rtsa.bench import bench, percentile


def test_percentile():
    assert percentile([], 0.5) == 0.0
    assert percentile([3, 1, 2], 0.5) == 2
    assert percentile(list(range(101)), 0.95) == 95


def test_batch_size_only_moves_events_between_counted_and_too_late():
    rows = bench(3000, batch_sizes=(7, 100))
    assert rows[0]["counted"] + rows[0]["too_late"] == rows[1]["counted"] + rows[1]["too_late"]
    assert rows[0]["invocations"] > rows[1]["invocations"]
