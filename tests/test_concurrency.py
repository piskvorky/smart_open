#
# Copyright (C) 2020 Radim Rehurek <me@radimrehurek.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#
"""Tests for the concurrency helpers."""

import threading

import pytest

from smart_open.concurrency import ThreadPoolExecutor


def test_imap_yields_all_results_in_order():
    """More items than fit in the queue all come back, in input order."""
    with ThreadPoolExecutor(2) as pool:
        assert list(pool.imap(str, range(50))) == [str(x) for x in range(50)]


@pytest.mark.parametrize("fail", [False, True])
def test_imap_cancels_queued_tasks(fail):
    """Closing the iterator or a failing task cancels the tasks that did not start yet."""
    finished = []
    release = threading.Event()

    def task(x):
        if x == 0 and fail:
            raise KeyError(x)
        if x > 0:
            release.wait(timeout=10)  # keep the only worker busy, so task 2 stays queued
        finished.append(x)
        return x

    with ThreadPoolExecutor(1) as pool:
        results = pool.imap(task, range(10))
        if fail:
            with pytest.raises(KeyError):
                next(results)
        else:
            assert next(results) == 0
            results.close()
        release.set()
    assert 2 not in finished


def test_imap_timeout_cancels_the_task_it_waited_for():
    """A task that is still queued when its timeout expires does not run later."""
    finished = []
    release = threading.Event()
    with ThreadPoolExecutor(1) as pool:
        pool.submit(release.wait, timeout=10)  # keep the only worker busy
        with pytest.raises(TimeoutError):
            next(pool.imap(finished.append, range(10), timeout=0.01))
        release.set()
    assert finished == []
