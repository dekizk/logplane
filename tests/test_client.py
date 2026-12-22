import contextlib
import io
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import httpx

from logplane.client import BusClient, BusProtocolError


class OffsetTests(unittest.TestCase):
    def test_malformed_stream_frames_raise_a_stable_protocol_error(self):
        class FakeResponse:
            def __init__(self, line):
                self.line = line

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def raise_for_status(self):
                return None

            def iter_lines(self):
                return iter([self.line])

        with tempfile.TemporaryDirectory() as directory:
            client = BusClient(
                "http://127.0.0.1:8765",
                actor="worker",
                offset_dir=Path(directory),
            )
            for line in ('data: {broken', 'data: {"topic":"task.created"}'):
                with self.subTest(line=line), patch.object(
                    client._client, "stream", return_value=FakeResponse(line)
                ):
                    with self.assertRaises(BusProtocolError):
                        list(client._stream_once(None, 0))

    def test_cancel_task_publishes_a_stable_task_scoped_request(self):
        response = Mock()
        response.raise_for_status.return_value = None
        response.json.return_value = {"id": 7}
        with tempfile.TemporaryDirectory() as directory:
            client = BusClient(
                "http://127.0.0.1:8765",
                actor="human",
                offset_dir=Path(directory),
            )
            with patch.object(client._client, "post", return_value=response) as post:
                self.assertEqual(
                    {"id": 7},
                    client.cancel_task(4, reason=" superseded "),
                )

        body = post.call_args.kwargs["json"]
        self.assertEqual("task.cancel_requested", body["topic"])
        self.assertEqual({"task_id": 4, "reason": "superseded"}, body["payload"])
        self.assertEqual("cancel:task:4", body["idempotency_key"])
        with self.assertRaises(ValueError):
            client.cancel_task(0)

    def test_stopped_subscription_does_not_connect(self):
        stop = threading.Event()
        stop.set()
        with tempfile.TemporaryDirectory() as directory:
            client = BusClient(
                "http://127.0.0.1:8765",
                actor="worker",
                offset_dir=Path(directory),
            )
            with patch.object(client._client, "stream") as stream:
                self.assertEqual([], list(client.subscribe(stop_event=stop)))
        stream.assert_not_called()

    def test_offsets_are_monotonic_and_use_safe_consumer_names(self):
        with tempfile.TemporaryDirectory() as directory:
            client = BusClient(
                "http://127.0.0.1:8765",
                actor="worker/../../alice",
                offset_dir=Path(directory),
            )
            client.save_offset(10)
            client.save_offset(4)

            self.assertEqual(10, client.load_offset())
            self.assertEqual(Path(directory), client.offset_file.parent)
            self.assertNotIn("/", client.offset_file.name)

    def test_a_keepalive_resets_the_reconnect_delay(self):
        # Streams one and two fail without hearing from the bus, so the delay
        # doubles. Stream three hears a keepalive before it fails: the bus is
        # there, so the next reconnect starts from the short delay again.
        waits = []
        attempts = []

        class Stop:
            def is_set(self):
                return len(waits) >= 4

            def wait(self, seconds):
                waits.append(seconds)
                return len(waits) >= 4

        def stream_once(topics, from_id, on_idle=None, *args, **kwargs):
            attempts.append(from_id)
            if len(attempts) == 3:
                on_idle()
            raise httpx.ReadTimeout("silent")
            yield  # pragma: no cover - makes this a generator like the original

        with tempfile.TemporaryDirectory() as directory:
            client = BusClient(
                "http://127.0.0.1:8765", actor="worker", offset_dir=Path(directory)
            )
            with (
                patch.object(client, "_stream_once", stream_once),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                self.assertEqual([], list(client.subscribe(stop_event=Stop())))

        self.assertEqual([1.0, 2.0, 1.0, 2.0], waits)

    def test_stream_read_timeout_does_not_change_connect_or_write_timeouts(self):
        timeouts = []

        def stream(request):
            timeouts.append(request.extensions["timeout"])
            return httpx.Response(200, text=": keepalive\n\n")

        with httpx.Client(transport=httpx.MockTransport(stream)) as http:
            bus = BusClient("http://test", actor="pm", client=http)
            for read in (None, 30.0, 2.0):
                self.assertEqual([], list(bus._stream_once(None, 0, stream_timeout=read)))
                self.assertEqual({"connect": 10, "read": read, "write": 10, "pool": 10}, timeouts[-1])

    def test_stream_keepalive_invokes_idle_reconciliation_callback(self):
        class FakeResponse:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def raise_for_status(self):
                return None

            def iter_lines(self):
                return iter(
                    [
                        ": keepalive",
                        "",
                        'data: {"id": 7, "topic": "task.created", "payload": {}}',
                    ]
                )

        idle_calls = []
        with tempfile.TemporaryDirectory() as directory:
            client = BusClient(
                "http://127.0.0.1:8765",
                actor="pm",
                offset_dir=Path(directory),
            )
            with patch.object(
                client._client, "stream", return_value=FakeResponse()
            ) as stream_request:
                events = list(
                    client._stream_once(
                        None,
                        0,
                        on_idle=lambda: idle_calls.append("idle"),
                        correlation_id="workflow-one",
                    )
                )

        self.assertEqual(["idle"], idle_calls)
        self.assertEqual([7], [item["id"] for item in events])
        self.assertEqual(
            "workflow-one",
            stream_request.call_args.kwargs["params"]["correlation_id"],
        )

    def test_publish_and_query_send_correlation_filter(self):
        response = Mock()
        response.raise_for_status.return_value = None
        response.json.return_value = {"id": 1}

        with tempfile.TemporaryDirectory() as directory:
            client = BusClient(
                "http://127.0.0.1:8765",
                actor="agent",
                offset_dir=Path(directory),
            )
            with patch.object(client._client, "post", return_value=response) as post:
                client.publish(
                    "custom.tick",
                    {},
                    correlation_id="workflow-one",
                    producer={
                        "implementation": "test-client",
                        "instance_id": "process-1",
                        "version": None,
                    },
                )
            with patch.object(client._client, "get", return_value=response) as get:
                client.query(correlation_id="workflow-one")

        self.assertEqual(
            "workflow-one",
            post.call_args.kwargs["json"]["correlation_id"],
        )
        self.assertEqual(
            "process-1",
            post.call_args.kwargs["json"]["producer"]["instance_id"],
        )
        self.assertEqual(
            "workflow-one",
            get.call_args.kwargs["params"]["correlation_id"],
        )

    def test_get_event_uses_direct_lookup_endpoint(self):
        response = Mock()
        response.raise_for_status.return_value = None
        response.json.return_value = {"id": 7}
        with tempfile.TemporaryDirectory() as directory:
            client = BusClient(
                "http://127.0.0.1:8765",
                actor="worker",
                offset_dir=Path(directory),
            )
            with patch.object(client._client, "get", return_value=response) as get:
                self.assertEqual({"id": 7}, client.get_event(7))
        self.assertEqual("http://127.0.0.1:8765/events/7", get.call_args.args[0])
        with self.assertRaises(ValueError):
            client.get_event(0)

    def test_query_all_preserves_correlation_across_pages(self):
        with tempfile.TemporaryDirectory() as directory:
            client = BusClient(
                "http://127.0.0.1:8765",
                actor="agent",
                offset_dir=Path(directory),
            )
            with patch.object(
                client,
                "query",
                side_effect=[
                    [{"id": 2}],
                    [{"id": 5}],
                    [],
                ],
            ) as query:
                events = client.query_all(
                    page_size=1,
                    correlation_id="workflow-one",
                )

        self.assertEqual([2, 5], [event["id"] for event in events])
        self.assertEqual(
            ["workflow-one", "workflow-one", "workflow-one"],
            [
                call.kwargs["correlation_id"]
                for call in query.call_args_list
            ],
        )

    def test_offset_directory_is_created_lazily_on_save(self):
        with tempfile.TemporaryDirectory() as directory:
            offset_dir = Path(directory) / "never-saved"
            with BusClient(
                "http://127.0.0.1:8765",
                actor="agent",
                offset_dir=offset_dir,
            ) as client:
                self.assertFalse(offset_dir.exists())
                self.assertEqual(0, client.load_offset())
                self.assertFalse(offset_dir.exists())
                client.save_offset(3)
                self.assertTrue(offset_dir.exists())
                self.assertEqual(3, client.load_offset())

    def test_pooled_connections_are_dropped_before_the_bus_closes_them(self):
        # The bus closes a connection idle for uvicorn's keep-alive timeout. A
        # request on a connection being closed fails, so the clients must stop
        # reusing one well before that, with room for scheduling delays.
        import uvicorn

        from logplane import client as client_module
        from logplane.observer import ObserverClient

        bus_closes_after = uvicorn.Config("logplane.bus:app").timeout_keep_alive
        self.assertLessEqual(client_module.IDLE_CONNECTION_SECONDS, bus_closes_after / 2)
        self.assertGreater(client_module.IDLE_CONNECTION_SECONDS, 0)

        def idle_limits(make):
            with patch.object(client_module.httpx, "Client") as constructor:
                make()
            (_, kwargs), = constructor.call_args_list
            return kwargs["limits"].keepalive_expiry, kwargs["timeout"], kwargs["headers"]

        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(
                (client_module.IDLE_CONNECTION_SECONDS, 10, {"Authorization": "Bearer secret"}),
                idle_limits(lambda: BusClient("http://127.0.0.1:8765", actor="agent",
                                              offset_dir=Path(directory), token="secret")))
        self.assertEqual(
            (client_module.IDLE_CONNECTION_SECONDS, 10, {}),
            idle_limits(lambda: ObserverClient("http://127.0.0.1:8765")))
        # A client the caller supplies is used as given.
        own = httpx.Client()
        try:
            self.assertIs(own, BusClient("http://127.0.0.1:8765", actor="agent", client=own)._client)
        finally:
            own.close()

    def test_query_all_rejects_non_advancing_cursor(self):
        with BusClient("http://127.0.0.1:8765", actor="agent") as client:
            with patch.object(client, "query", return_value=[{"id": 5}]):
                with self.assertRaises(BusProtocolError):
                    client.query_all(after_id=5, page_size=1)


if __name__ == "__main__":
    unittest.main()
