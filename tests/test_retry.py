from worker.retry import FATAL, OK, RETRY, Policy, classify


def test_classify():
    assert classify(200) == OK
    for s in (429, 500, 503, None):          # None = timeout / connection error
        assert classify(s) == RETRY
    for s in (400, 401, 404, 422):
        assert classify(s) == FATAL


def test_backoff_no_jitter_doubles_then_caps():
    p = Policy(base=1, cap=30, jitter="none")
    assert [p.backoff(a) for a in (1, 2, 3, 4, 5, 6, 10)] == [1, 2, 4, 8, 16, 30, 30]


def test_full_jitter_stays_in_window():
    p = Policy(base=1, cap=30, jitter="full")
    for attempt, window in ((1, 1), (4, 8), (10, 30)):
        samples = [p.backoff(attempt) for _ in range(2000)]
        assert all(0 <= s <= window for s in samples)
        assert max(samples) > 0.9 * window and min(samples) < 0.1 * window  # actually spread


def test_gives_up_after_max_attempts():
    p = Policy(max_attempts=3)
    assert p.next_step(429, 2)[0] == RETRY
    assert p.next_step(429, 3) == (FATAL, 0.0)
    assert p.next_step(400, 1) == (FATAL, 0.0)   # permanent: no retry even on attempt 1
    assert p.next_step(200, 1) == (OK, 0.0)
