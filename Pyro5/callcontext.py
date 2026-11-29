"""
Deals with the context variables of a Pyro call.

Pyro - Python Remote Objects.  Copyright by Irmen de Jong (irmen@razorvine.net).
"""

import time
import threading
from . import errors


class _CallContext(threading.local):
    """call context thread local"""
    def __init__(self):
        # per-thread initialization
        self.client = None
        self.client_sock_addr = None
        self.seq = 0
        self.msg_flags = 0
        self.serializer_id = 0
        self.annotations = {}
        self.response_annotations = {}
        self.correlation_id = None
        # absolute monotonic timestamp when the current call budget expires (0.0 = no budget)
        self.deadline = 0.0
        # True if the deadline was set explicitly by user code on this thread,
        # False if it was propagated in with an inbound request.
        # Only propagated deadlines are wiped at the end of a request.
        self.deadline_manual = False
        # absolute timestamp at which the current request message was sent (0 if nothing was sent)
        self.send_time = 0.0
        # nesting depth of outbound calls on this thread (0 = no call in progress)
        self.call_depth = 0

    def to_global(self):
        return dict(self.__dict__)

    def from_global(self, values):
        self.client = values["client"]
        self.seq = values["seq"]
        self.msg_flags = values["msg_flags"]
        self.serializer_id = values["serializer_id"]
        self.annotations = values["annotations"]
        self.response_annotations = values["response_annotations"]
        self.correlation_id = values["correlation_id"]
        self.client_sock_addr = values["client_sock_addr"]
        self.deadline = values["deadline"]
        self.deadline_manual = values.get("deadline_manual", False)
        self.send_time = values["send_time"]
        self.call_depth = values.get("call_depth", 0)

    def reset(self):
        """
        Clear all request-scoped state. Called at the start of every independent
        outbound request and at the end of every inbound request, so that a
        propagated deadline (or any other per-request value) can never leak from
        a previous call, including after cancellation or an exception.
        A deadline set explicitly by user code via :meth:`set_deadline` is kept.
        The user-managed ``annotations`` dict and the last call's
        ``response_annotations`` are also kept (the latter is cleared separately
        at the start of each call but must remain readable after it returns).
        """
        self.client = None
        self.client_sock_addr = None
        self.seq = 0
        self.msg_flags = 0
        self.serializer_id = 0
        self.correlation_id = None
        if not self.deadline_manual:
            self.deadline = 0.0
        self.send_time = 0.0
        self.call_depth = 0

    def remaining(self, now=None):
        """
        The remaining time in seconds until the active deadline expires.
        Returns None if there is no active deadline.
        Raises CallTimeoutError if the deadline has already been reached.
        """
        if not self.deadline:
            return None
        if now is None:
            now = time.monotonic()
        remaining = self.deadline - now
        if remaining <= 0:
            raise errors.CallTimeoutError("the call deadline has been reached")
        return remaining

    def effective_timeout(self, configured_timeout, now=None):
        """
        The timeout to actually use for the next network operation:
        the shortest of the locally configured timeout and the remaining
        time of the deadline propagated with the current call (if any).
        Raises CallTimeoutError if the deadline has already been reached.
        """
        remaining = self.remaining(now)
        if remaining is None:
            return configured_timeout
        if configured_timeout is None or configured_timeout <= 0:
            return remaining
        return min(configured_timeout, remaining)

    def set_deadline(self, timeout):
        """
        Set the deadline for the calls made on this thread, given as a relative
        amount of seconds from now. All subsequent outbound calls (including
        nested calls made while handling an inbound request) are bounded by the
        remaining time on this deadline. A deadline set this way survives the
        normal per-request cleanup; pass None or 0 to clear it explicitly.
        """
        if timeout is None or timeout <= 0:
            self.deadline = 0.0
            self.deadline_manual = False
        else:
            self.deadline = time.monotonic() + timeout
            self.deadline_manual = True

    def adopt_deadline(self, deadline):
        """
        Adopt a deadline propagated in by an inbound request. Unlike a manually
        set deadline, it is cleared again when the request finishes.
        """
        self.deadline = deadline
        self.deadline_manual = False

    def deadline_reached(self):
        """Return True if an active deadline exists and has been reached."""
        if not self.deadline:
            return False
        return time.monotonic() >= self.deadline

    def track_resource(self, resource):
        """keep a weak reference to the resource to be tracked for this connection"""
        if self.client:
            self.client.tracked_resources.add(resource)
        else:
            raise errors.PyroError("cannot track resource on a connectionless call")

    def untrack_resource(self, resource):
        """no longer track the resource for this connection"""
        if self.client:
            self.client.tracked_resources.discard(resource)
        else:
            raise errors.PyroError("cannot untrack resource on a connectionless call")


current_context = _CallContext()
"""the thread-local context object for the current Pyro call"""
