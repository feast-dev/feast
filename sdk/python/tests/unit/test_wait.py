# Copyright 2026 The Feast Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from feast import wait


def test_default_timeout_preserves_capped_backoff(monkeypatch):
    delays = []
    now = 0.0

    def clock():
        nonlocal now
        now += 0.125
        return now

    def sleep(seconds):
        assert seconds > 0
        delays.append(seconds)

    monkeypatch.setattr(
        wait, "time", SimpleNamespace(time=clock, monotonic=clock, sleep=sleep)
    )
    probe = Mock(side_effect=[(None, False), (None, False), (False, True)])

    assert wait.wait_retry_backoff(probe, max_interval_secs=3) is False
    assert delays == [2, 3]


@pytest.mark.parametrize("ready_at_deadline", [False, True])
def test_finite_timeout_stops_after_the_deadline_attempt(
    monkeypatch, ready_at_deadline
):
    now = 10.0
    delays = []

    def clock():
        return now

    def sleep(seconds):
        nonlocal now
        assert seconds > 0
        delays.append(seconds)
        now += seconds

    monkeypatch.setattr(
        wait, "time", SimpleNamespace(time=clock, monotonic=clock, sleep=sleep)
    )
    probe = Mock(
        side_effect=[(None, False), (None, False), ("ready", ready_at_deadline)]
    )

    if ready_at_deadline:
        assert wait.wait_retry_backoff(probe, timeout_secs=3) == "ready"
    else:
        with pytest.raises(TimeoutError, match="not ready"):
            wait.wait_retry_backoff(probe, timeout_secs=3, timeout_msg="not ready")
    assert delays == [2, 1]
    assert probe.call_count == 3
