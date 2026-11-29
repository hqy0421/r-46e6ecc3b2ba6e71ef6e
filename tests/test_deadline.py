"""
Tests for call deadline propagation across (nested) remote calls.

Pyro - Python Remote Objects.  Copyright by Irmen de Jong (irmen@razorvine.net).
"""

import time
import struct
import threading
import pytest
import Pyro5.client
import Pyro5.server
import Pyro5.errors
import Pyro5.protocol
import Pyro5.callcontext
from Pyro5.callcontext import current_context
from Pyro5 import config


class TestCallContextDeadline:
    def setup_method(self):
        current_context.set_deadline(None)
        current_context.reset()

    def teardown_method(self):
        current_context.set_deadline(None)
        current_context.reset()

    def test_no_deadline_by_default(self):
        assert current_context.deadline == 0.0
        assert current_context.remaining() is None
        assert current_context.deadline_reached() is False

    def test_set_and_clear_deadline(self):
        current_context.set_deadline(5.0)
        assert current_context.deadline > 0.0
        assert 4.9 < current_context.remaining() <= 5.0
        assert current_context.deadline_reached() is False
        current_context.set_deadline(None)
        assert current_context.deadline == 0.0
        assert current_context.remaining() is None
        current_context.set_deadline(3.0)
        current_context.set_deadline(0)
        assert current_context.deadline == 0.0

    def test_remaining_raises_when_reached(self):
        current_context.set_deadline(0.01)
        time.sleep(0.05)
        assert current_context.deadline_reached() is True
        with pytest.raises(Pyro5.errors.CallTimeoutError):
            current_context.remaining()

    def test_effective_timeout_shorter_of_two(self):
        # no deadline: configured timeout is used unchanged
        assert current_context.effective_timeout(3.0) == 3.0
        assert current_context.effective_timeout(None) is None
        # deadline shorter than configured: remaining wins
        current_context.set_deadline(1.0)
        effective = current_context.effective_timeout(5.0)
        assert effective <= 1.0
        # configured timeout shorter than remaining: configured wins
        effective = current_context.effective_timeout(0.25)
        assert effective == 0.25
        # no configured timeout: remaining is used
        effective = current_context.effective_timeout(None)
        assert effective <= 1.0

    def test_effective_timeout_raises_when_reached(self):
        current_context.set_deadline(0.01)
        time.sleep(0.05)
        with pytest.raises(Pyro5.errors.CallTimeoutError):
            current_context.effective_timeout(5.0)

    def test_reset_keeps_manual_deadline_but_clears_propagated(self):
        # a manually set deadline belongs to the user's thread and survives a reset
        current_context.set_deadline(5.0)
        current_context.annotations = {"XYZZ": b"hello"}
        current_context.response_annotations = {"ANN": b"resp"}
        current_context.reset()
        assert current_context.deadline > 0.0
        assert current_context.deadline_manual is True
        assert current_context.send_time == 0.0
        assert current_context.client is None
        assert current_context.correlation_id is None
        assert current_context.annotations == {"XYZZ": b"hello"}
        assert current_context.response_annotations == {"ANN": b"resp"}
        # a propagated (inbound) deadline is wiped by reset, so it can't leak
        current_context.adopt_deadline(time.monotonic() + 5.0)
        assert current_context.deadline_manual is False
        current_context.reset()
        assert current_context.deadline == 0.0
        # explicit clearing always removes the manual deadline too
        current_context.set_deadline(5.0)
        current_context.set_deadline(None)
        current_context.reset()
        assert current_context.deadline == 0.0

    def test_deadline_survives_to_global_roundtrip(self):
        current_context.set_deadline(10.0)
        current_context.send_time = 1234.5
        current_context.call_depth = 2
        snapshot = current_context.to_global()
        current_context.set_deadline(None)
        current_context.reset()
        assert current_context.deadline == 0.0
        current_context.from_global(snapshot)
        assert current_context.deadline == snapshot["deadline"]
        assert current_context.deadline_manual is True
        assert current_context.send_time == 1234.5
        assert current_context.call_depth == 2


class TestDeadlineAnnotation:
    def setup_method(self):
        current_context.set_deadline(None)
        current_context.reset()

    def teardown_method(self):
        current_context.set_deadline(None)
        current_context.reset()

    @staticmethod
    def parse_annotations(sending_msg):
        """parse the annotations back out of a serialized SendingMessage"""
        header = sending_msg.data[:Pyro5.protocol._header_size]
        received = Pyro5.protocol.ReceivingMessage(header)
        payload = sending_msg.data[Pyro5.protocol._header_size:]
        received.add_payload(payload)
        return received.annotations

    def test_encode_decode_roundtrip(self):
        data = Pyro5.protocol.encode_deadline(2.5)
        assert Pyro5.protocol.decode_deadline(data) == 2.5

    def test_decode_rejects_garbage(self):
        assert Pyro5.protocol.decode_deadline(b"short") is None
        assert Pyro5.protocol.decode_deadline(struct.pack("!d", -1.0)) is None
        assert Pyro5.protocol.decode_deadline(struct.pack("!d", 0.0)) is None

    def test_sending_message_contains_deadline(self):
        current_context.set_deadline(5.0)
        msg = Pyro5.protocol.SendingMessage(Pyro5.protocol.MSG_INVOKE, 0, 1, 0, b"payload")
        annotations = self.parse_annotations(msg)
        assert Pyro5.protocol.ANN_DEADLINE in annotations
        remaining = Pyro5.protocol.decode_deadline(annotations[Pyro5.protocol.ANN_DEADLINE])
        assert remaining is not None
        assert remaining <= 5.0

    def test_sending_message_without_deadline_has_no_annotation(self):
        msg = Pyro5.protocol.SendingMessage(Pyro5.protocol.MSG_INVOKE, 0, 1, 0, b"payload")
        annotations = self.parse_annotations(msg)
        assert Pyro5.protocol.ANN_DEADLINE not in annotations

    def test_deadline_annotation_is_relative_remaining_time(self):
        current_context.set_deadline(10.0)
        time.sleep(0.1)
        msg = Pyro5.protocol.SendingMessage(Pyro5.protocol.MSG_INVOKE, 0, 1, 0, b"payload")
        annotations = self.parse_annotations(msg)
        remaining = Pyro5.protocol.decode_deadline(annotations[Pyro5.protocol.ANN_DEADLINE])
        # it must be the remaining duration (under 10s), not an absolute monotonic timestamp
        assert remaining < 10.0
        assert remaining > 9.0


class TestExceptionTypes:
    def test_call_timeout_is_communication_error(self):
        assert issubclass(Pyro5.errors.CallTimeoutError, Pyro5.errors.CommunicationError)

    def test_call_timeout_distinct_from_socket_timeout(self):
        # clients must be able to distinguish local-wait timeout from unacknowledged timeout
        assert Pyro5.errors.CallTimeoutError is not Pyro5.errors.TimeoutError
        assert not issubclass(Pyro5.errors.CallTimeoutError, Pyro5.errors.TimeoutError)


@Pyro5.server.expose
class SlowObject(object):
    def delay(self, seconds):
        time.sleep(seconds)
        return "done"

    def echo(self, value):
        return value

    def server_sock_timeout(self):
        # the timeout of the socket on which this request was received
        return current_context.client.timeout


@Pyro5.server.expose
class NestedGateway(object):
    """Server-side object that calls another Pyro object (nested call)."""
    def __init__(self, downstream_uri):
        self.downstream_uri = downstream_uri

    def nested_delay(self, seconds):
        with Pyro5.client.Proxy(self.downstream_uri) as downstream:
            return downstream.delay(seconds)

    def propagated_remaining(self):
        return Pyro5.callcontext.current_context.remaining()


class DaemonThread(threading.Thread):
    def __init__(self, daemon):
        super().__init__()
        self.daemon = True
        self.pyrodaemon = daemon
        self.ready = threading.Event()

    def run(self):
        self.ready.set()
        try:
            self.pyrodaemon.requestLoop()
        except Pyro5.errors.CommunicationError:
            pass


class TestDeadlineEndToEnd:
    def setup_method(self):
        config.COMMTIMEOUT = None
        self.daemon = Pyro5.server.Daemon(port=0)
        self.slow_uri = self.daemon.register(SlowObject(), "slow")
        self.gateway_uri = self.daemon.register(NestedGateway(self.slow_uri), "gateway")
        self.thread = DaemonThread(self.daemon)
        self.thread.start()
        self.thread.ready.wait()
        time.sleep(0.05)

    def teardown_method(self):
        config.COMMTIMEOUT = None
        time.sleep(0.05)
        self.daemon.shutdown()
        self.thread.join()

    def test_independent_call_within_deadline_succeeds(self):
        with Pyro5.client.Proxy(self.slow_uri) as p:
            current_context.set_deadline(5.0)
            assert p.echo("hello") == "hello"
            # the manual deadline is intentionally kept for further calls on this thread,
            # but the per-request nesting bookkeeping is cleared
            assert current_context.call_depth == 0
            assert current_context.send_time == 0.0
            current_context.set_deadline(None)

    def test_expired_deadline_starts_no_remote_work(self):
        with Pyro5.client.Proxy(self.slow_uri) as p:
            current_context.set_deadline(0.05)
            time.sleep(0.1)
            start = time.monotonic()
            with pytest.raises(Pyro5.errors.CallTimeoutError):
                p.echo("hello")
            # fails immediately, without waiting for a socket timeout
            assert time.monotonic() - start < 0.2

    def test_deadline_shorter_than_proxy_timeout_caps_wait(self):
        with Pyro5.client.Proxy(self.slow_uri) as p:
            p._pyroTimeout = 30.0
            current_context.set_deadline(0.3)
            start = time.monotonic()
            with pytest.raises(Pyro5.errors.TimeoutError):
                p.delay(2.0)
            elapsed = time.monotonic() - start
            # the call deadline, not the 30s proxy timeout, bounds the wait
            assert elapsed < 1.0
            assert current_context.call_depth == 0
            current_context.set_deadline(None)

    def test_proxy_timeout_shorter_than_deadline_wins(self):
        with Pyro5.client.Proxy(self.slow_uri) as p:
            p._pyroTimeout = 0.2
            current_context.set_deadline(30.0)
            start = time.monotonic()
            with pytest.raises(Pyro5.errors.TimeoutError):
                p.delay(2.0)
            assert time.monotonic() - start < 1.0

    def test_deadline_propagates_through_nested_call(self):
        with Pyro5.client.Proxy(self.gateway_uri) as gateway:
            current_context.set_deadline(5.0)
            # the server sees a remaining budget derived from the original deadline
            remaining = gateway.propagated_remaining()
            assert remaining is not None
            assert remaining < 5.0

    def test_nested_call_bounded_by_original_budget(self):
        with Pyro5.client.Proxy(self.gateway_uri) as gateway:
            current_context.set_deadline(0.3)
            start = time.monotonic()
            with pytest.raises(Pyro5.errors.TimeoutError):
                # gateway -> downstream nested call must obey the outer 0.3s budget
                gateway.nested_delay(2.0)
            assert time.monotonic() - start < 1.0

    def test_no_deadline_means_independent_timeout_only(self):
        with Pyro5.client.Proxy(self.slow_uri) as p:
            p._pyroTimeout = 0.2
            current_context.set_deadline(None)
            start = time.monotonic()
            with pytest.raises(Pyro5.errors.TimeoutError):
                p.delay(2.0)
            assert time.monotonic() - start < 1.0

    def test_deadline_does_not_leak_between_calls(self):
        with Pyro5.client.Proxy(self.slow_uri) as p:
            current_context.set_deadline(0.05)
            time.sleep(0.1)
            with pytest.raises(Pyro5.errors.CallTimeoutError):
                p.echo("first")
            # the next independent call starts fresh: the expired manual deadline
            # is replaced by a new one, and request state does not carry over
            current_context.set_deadline(5.0)
            assert p.echo("second") == "second"
            assert current_context.call_depth == 0
            current_context.set_deadline(None)

    def test_propagated_deadline_does_not_leak_to_next_inbound_request(self):
        # the server must reset a propagated deadline between inbound requests;
        # verify indirectly via two sequential calls sharing one connection
        with Pyro5.client.Proxy(self.slow_uri) as p:
            current_context.set_deadline(5.0)
            assert p.echo("a") == "a"
            # clearing the client deadline means the next call carries no DEAD annotation
            current_context.set_deadline(None)
            assert p.echo("b") == "b"

    def test_server_socket_timeout_restored_after_deadline_request(self):
        # a deadline tightens the server-side socket timeout for the duration of
        # one request; the next request on the reused connection must get the
        # configured default timeout again instead of the leaked short one
        config.COMMTIMEOUT = 30.0
        try:
            with Pyro5.client.Proxy(self.slow_uri) as p:
                current_context.set_deadline(0.5)
                tightened = p.server_sock_timeout()
                assert tightened is not None
                assert tightened < 1.0
                current_context.set_deadline(None)
                restored = p.server_sock_timeout()
                assert restored == 30.0
        finally:
            config.COMMTIMEOUT = None

    def test_server_socket_timeout_restored_to_blocking_after_deadline(self):
        # with COMMTIMEOUT disabled (0/None), the connection is blocking; a deadline
        # request must not leave a finite timeout behind on the reused socket
        config.COMMTIMEOUT = 0
        try:
            with Pyro5.client.Proxy(self.slow_uri) as p:
                current_context.set_deadline(0.5)
                assert p.server_sock_timeout() is not None
                current_context.set_deadline(None)
                assert p.server_sock_timeout() is None
        finally:
            config.COMMTIMEOUT = None


class TestDeadlineRetries:
    def setup_method(self):
        config.COMMTIMEOUT = None
        config.MAX_RETRIES = 0
        # daemon that never runs its loop, so connect/recv times out
        self.daemon = Pyro5.server.Daemon(port=0)
        self.uri = self.daemon.register(SlowObject(), "slow")

    def teardown_method(self):
        config.MAX_RETRIES = 0
        config.COMMTIMEOUT = None
        self.daemon.close()

    def test_expired_deadline_is_not_retried(self):
        config.MAX_RETRIES = 3
        p = Pyro5.client.Proxy(self.uri)
        p._pyroTimeout = 0.2
        current_context.set_deadline(0.05)
        time.sleep(0.1)
        with pytest.raises(Pyro5.errors.CallTimeoutError):
            p.echo("hello")
        # CallTimeoutError aborts immediately and leaves clean per-request bookkeeping
        assert current_context.call_depth == 0
        current_context.set_deadline(None)
        p._pyroRelease()


class TestRetryBudget:
    """The outer deadline must not restart on retries or reconnects."""

    def setup_method(self):
        current_context.set_deadline(None)
        current_context.reset()

    def teardown_method(self):
        current_context.set_deadline(None)
        current_context.reset()

    def test_timeout_after_budget_exhausted_is_not_retried(self):
        attempts = {"n": 0}

        def failing_send(name, args, kwargs):
            attempts["n"] += 1
            raise Pyro5.errors.TimeoutError("receiving: timeout")

        method = Pyro5.client._RemoteMethod(failing_send, "thing", max_retries=5)
        current_context.set_deadline(0.3)
        # first attempt is allowed (budget still open)
        time.sleep(0.35)
        with pytest.raises(Pyro5.errors.TimeoutError):
            method()
        # budget exhausted after the first failure, so no further attempts
        assert attempts["n"] == 1

    def test_retries_continue_while_budget_open(self):
        attempts = {"n": 0}

        def flaky_send(name, args, kwargs):
            attempts["n"] += 1
            if attempts["n"] < 3:
                raise Pyro5.errors.ConnectionClosedError("closed")
            return "ok"

        method = Pyro5.client._RemoteMethod(flaky_send, "thing", max_retries=5)
        current_context.set_deadline(5.0)
        assert method() == "ok"
        assert attempts["n"] == 3

    def test_call_timeout_is_never_retried(self):
        attempts = {"n": 0}

        def send(name, args, kwargs):
            attempts["n"] += 1
            raise Pyro5.errors.CallTimeoutError("deadline reached")

        method = Pyro5.client._RemoteMethod(send, "thing", max_retries=5)
        current_context.set_deadline(0.05)
        time.sleep(0.1)
        with pytest.raises(Pyro5.errors.CallTimeoutError):
            method()
        assert attempts["n"] == 1


class TestNestedDepth:
    def setup_method(self):
        current_context.set_deadline(None)
        current_context.reset()

    def teardown_method(self):
        current_context.set_deadline(None)
        current_context.reset()

    def test_depth_tracks_nested_calls_and_restores(self):
        class ConnStub:
            timeout = None

            def close(self):
                pass

        p = Pyro5.client.Proxy("PYRO:obj@host:5555")
        # simulate the begin/end pairing used by _pyroInvoke, including re-entrant calls
        begin = getattr(p, "_Proxy__begin_request")
        end = getattr(p, "_Proxy__end_request")
        begin()
        assert current_context.call_depth == 1
        assert p._pyroNestedCall is False
        begin()  # e.g. connection setup / metadata lookup re-enters
        assert current_context.call_depth == 2
        assert p._pyroNestedCall is True
        end()
        assert current_context.call_depth == 1
        end()
        # outermost end clears the request-scoped bookkeeping
        assert current_context.call_depth == 0

    def test_manual_deadline_survives_nested_begin_reset(self):
        # the user's deadline must not be wiped when the outermost call begins
        current_context.set_deadline(5.0)
        p = Pyro5.client.Proxy("PYRO:obj@host:5555")
        begin = getattr(p, "_Proxy__begin_request")
        end = getattr(p, "_Proxy__end_request")
        begin()
        assert current_context.deadline > 0.0
        assert current_context.remaining() is not None
        end()
        assert current_context.deadline > 0.0


