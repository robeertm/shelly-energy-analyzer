"""The live poller must survive a network that swallows packets.

Takes about a minute: it measures real waiting times.

Covers the "live view frozen on old values, nothing in the log" bug.

``MultiLivePoller`` had two completely different behaviours, and only one
of them was healthy:

* A device that **refuses** the connection answers fast. Its future
  completes inside the ``as_completed`` window, so the error is counted,
  logged and backed off. Fine.
* A device whose packets simply **vanish** — a wrong route, a VPN down, a
  switch unplugged — never completes inside that window. ``as_completed``
  raised ``TimeoutError``, the futures were abandoned without ever being
  examined, and because nothing was counted the device was due again on
  the very next tick. Measured on the released code: four submissions per
  second indefinitely, a thread-pool backlog growing ~2.4/s, **not one
  line in the log**, and no backoff at all. After a twelve-hour outage
  the pool had a six-figure backlog of stale requests, so the workers
  were still chewing through those when the network came back and no
  fresh sample ever arrived. The dashboard sat on the values from the
  moment the network broke, which to a person looking at it reads as
  "live".

So this does not test "an unreachable device yields no data" — that much
is obvious. It tests the three things that were actually wrong:

  1. it says something,
  2. it backs off instead of hammering,
  3. it keeps at most one request per device outstanding — which is what
     makes the recovery immediate.

The mock Shelly accepts the connection and then stays silent, because
that is what a black-holed route looks like from the client's side. A
mock that refuses the connection would exercise the half that was never
broken.
"""
import concurrent.futures
import json
import logging
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from shelly_analyzer.io.config import DeviceConfig, DownloadConfig  # noqa: E402
from shelly_analyzer.services import live  # noqa: E402
from shelly_analyzer.services.live import MultiLivePoller  # noqa: E402

_STATUS = {
    "id": 0,
    "a_voltage": 233.0, "a_current": 0.5, "a_act_power": 110.0,
    "b_voltage": 233.0, "b_current": 0.5, "b_act_power": 110.0,
    "c_voltage": 233.0, "c_current": 0.5, "c_act_power": 110.0,
    "total_act_power": 330.0, "total_current": 1.5,
}


class _MockShelly(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def do_POST(self):
        if self.server.black_hole.is_set():
            self.server.closing.wait(60)  # accepted, then silent: a black hole
            return
        n = int(self.headers.get("Content-Length") or 0)
        if n:
            self.rfile.read(n)
        body = json.dumps({"result": _STATUS}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


@pytest.fixture
def shelly():
    srv = ThreadingHTTPServer(("127.0.0.1", 0), _MockShelly)
    srv.black_hole = threading.Event()
    srv.closing = threading.Event()
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield srv
    srv.closing.set()
    srv.shutdown()
    srv.server_close()


@pytest.fixture
def log_lines():
    """What the poller logs, whatever level the test runner has set."""
    lines = []

    class _Collect(logging.Handler):
        def emit(self, record):
            lines.append(record.getMessage())

    logger, handler = logging.getLogger(live.__name__), _Collect()
    level = logger.level
    logger.setLevel(logging.DEBUG)
    logger.addHandler(handler)
    yield lines
    logger.removeHandler(handler)
    logger.setLevel(level)


@pytest.fixture
def poller(shelly):
    devices = [
        DeviceConfig(key=f"s{i}", name=f"Device {i}",
                     host=f"127.0.0.1:{shelly.server_address[1]}",
                     em_id=0, kind="em", gen=2)
        for i in range(1, 5)
    ]
    p = MultiLivePoller(
        devices,
        DownloadConfig(timeout_seconds=3.0, retries=1, backoff_base_seconds=0.1),
        poll_seconds=1.0,
    )
    yield p
    p.stop()


def _drain(poller):
    n = 0
    while True:
        try:
            poller.samples.get_nowait()
            n += 1
        except Exception:
            return n


def test_outage_is_reported_backed_off_and_recovered_from(shelly, poller, log_lines, monkeypatch):
    # Count what the poller submits. The released code submitted four per
    # second for as long as the outage lasted; the fix must submit far fewer.
    submits = []
    submit = concurrent.futures.ThreadPoolExecutor.submit

    def counting_submit(self, fn, *args, **kwargs):
        if self is poller._executor:
            submits.append(1)
        return submit(self, fn, *args, **kwargs)

    monkeypatch.setattr(concurrent.futures.ThreadPoolExecutor, "submit", counting_submit)
    poller.start()

    # Healthy: samples arrive, and nothing is reported as a failure.
    time.sleep(8)
    assert _drain(poller) >= 10
    assert not [x for x in log_lines if "Live poll failed" in x]

    # Black hole: it must speak up, back off, and stay bounded.
    log_lines.clear()
    shelly.black_hole.set()
    windows = []
    peak_outstanding = peak_backlog = 0
    for _ in range(3):
        before = len(submits)
        for _ in range(16):
            time.sleep(0.5)
            # Sampled, not read once at the end: at any single instant every
            # device may happen to be inside its backoff with nothing in
            # flight, and "0 <= 4" would be a check that cannot fail.
            peak_outstanding = max(peak_outstanding, len(poller._inflight))
            peak_backlog = max(peak_backlog, poller._executor._work_queue.qsize())
        windows.append(len(submits) - before)

    assert [x for x in log_lines if "Live poll failed" in x], "the outage is not reported"
    assert max(poller._err_count.values()) >= 2, "failures are not counted"
    # A brake is measured over time: the attempts must get rarer.
    # "fewer than at the start" alone let the released code through on
    # noise (28 < 30). Exponential backoff must at least halve the rate.
    assert windows[-1] * 2 <= windows[0], f"no backoff, submissions per 8 s: {windows}"
    assert 1 <= peak_outstanding <= 4, "at most one request per device may be outstanding"
    assert peak_backlog == 0, "the thread pool builds a backlog (released code: ~2.4/s)"
    assert sum(windows) <= 40, f"too many submissions in 24 s (released code: ~96): {windows}"

    # Recovery: back within one backoff window (it caps at 30 s).
    shelly.black_hole.clear()
    _drain(poller)
    log_lines.clear()
    deadline = time.monotonic() + 35
    while not _drain(poller):
        assert time.monotonic() < deadline, "no fresh samples within 35 s"
        time.sleep(1)
    time.sleep(3)
    assert _drain(poller) >= 3, "it does not keep running"
    assert any("recovered" in x for x in log_lines), "the recovery is not reported"
