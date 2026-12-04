"""Integration tests for channel and connection lifecycle edge cases.

Each test runs the operation under test in a thread with a timeout, so that
a hang shows as a test failure and not as a stuck test run.

"""

import base64
import json
import os
import pathlib
import socket
import threading
import time
import unittest
import uuid
from urllib import parse, request

import dotenv

import rabbitpy
from rabbitpy import events, exceptions

dotenv.load_dotenv(pathlib.Path(__file__).parent.parent.parent / '.env')

TIMEOUT = 10


def run_with_timeout(test, func, timeout=TIMEOUT):
    """Run func in a thread. Fail the test if it does not finish in time.

    Return the value of func, or the exception that it raised.

    """
    result = {}

    def target():
        try:
            result['value'] = func()
        except BaseException as error:  # noqa: BLE001
            result['value'] = error

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(timeout)
    test.assertFalse(thread.is_alive(), f'{func!r} did not finish in time')
    return result.get('value')


@unittest.skipUnless(os.environ.get('RABBITMQ_URL'), 'RABBITMQ_URL not set')
class ChannelLifecycleTestCase(unittest.TestCase):
    def setUp(self):
        self.connection = rabbitpy.Connection(os.environ['RABBITMQ_URL'])
        self.missing = f'missing-{uuid.uuid4()}'

    def tearDown(self):
        if not self.connection.closed:
            self.connection.close()

    def test_rpc_after_remote_close_raises(self):
        channel = self.connection.channel()
        with self.assertRaises(exceptions.AMQPNotFound):
            rabbitpy.Queue(channel, self.missing).declare(passive=True)
        self.assertTrue(channel.closed)
        result = run_with_timeout(
            self, lambda: rabbitpy.Queue(channel, self.missing).declare()
        )
        self.assertIsInstance(result, exceptions.ChannelClosedException)

    def test_new_channel_after_remote_close_in_context(self):
        with self.assertRaises(exceptions.AMQPNotFound):
            with self.connection.channel() as channel:
                rabbitpy.Queue(channel, self.missing).declare(passive=True)
        result = run_with_timeout(self, self._declare_on_new_channel)
        self.assertEqual(result, (0, 0))

    def test_new_channel_after_user_exception_in_context(self):
        with self.assertRaises(ValueError):
            with self.connection.channel():
                raise ValueError('user error')
        result = run_with_timeout(self, self._declare_on_new_channel)
        self.assertEqual(result, (0, 0))
        self.assertTrue(self.connection.is_open)

    def _declare_on_new_channel(self):
        channel = self.connection.channel()
        queue = rabbitpy.Queue(
            channel, f'lifecycle-{uuid.uuid4()}', auto_delete=True
        )
        return queue.declare()


@unittest.skipUnless(os.environ.get('RABBITMQ_URL'), 'RABBITMQ_URL not set')
class ConnectionLossTestCase(unittest.TestCase):
    def setUp(self):
        self.connection = rabbitpy.Connection(os.environ['RABBITMQ_URL'])
        self.queue_name = f'lifecycle-{uuid.uuid4()}'
        with self.connection.channel() as channel:
            rabbitpy.Queue(channel, self.queue_name).declare()

    def tearDown(self):
        try:
            deleted = run_with_timeout(self, self._delete_queue)
        finally:
            closed = run_with_timeout(self, self.connection.close)
        self.assertNotIsInstance(deleted, BaseException)
        self.assertNotIsInstance(closed, BaseException)

    def _delete_queue(self):
        with rabbitpy.Connection(os.environ['RABBITMQ_URL']) as conn:
            with conn.channel() as channel:
                rabbitpy.Queue(channel, self.queue_name).delete()

    def _start_consumers(self):
        """Start one blocking and one polling consumer, each in a thread."""
        results = {}
        threads = []
        for blocking_read in (True, False):
            channel = self.connection.channel(blocking_read=blocking_read)
            queue = rabbitpy.Queue(channel, self.queue_name)

            def consume(queue=queue, key=blocking_read):
                try:
                    for _message in queue.consume():
                        pass
                except BaseException as error:  # noqa: BLE001
                    results[key] = error

            thread = threading.Thread(target=consume, daemon=True)
            thread.start()
            threads.append(thread)
        time.sleep(0.5)  # Let both consumers enter their wait loop
        return threads, results

    def _assert_consumers_stopped(self, threads, results):
        for thread in threads:
            thread.join(TIMEOUT)
            self.assertFalse(thread.is_alive(), 'consumer did not stop')
        for key in (True, False):
            # One consumer gets the error that closed the connection; the
            # others get ConnectionClosed.
            self.assertIsInstance(
                results.get(key),
                exceptions.ConnectionException | exceptions.AMQPException,
            )
        self.assertTrue(self.connection.closed)
        self.assertFalse(self.connection.is_open)

    def test_socket_loss_stops_waiting_consumers(self):
        threads, results = self._start_consumers()
        sock = self.connection._io._socket  # type: ignore[union-attr]
        sock.shutdown(socket.SHUT_RDWR)  # type: ignore[union-attr]
        self._assert_consumers_stopped(threads, results)

    @unittest.skipUnless(
        os.environ.get('MANAGEMENT_URL'), 'MANAGEMENT_URL not set'
    )
    def test_server_close_stops_waiting_consumers(self):
        threads, results = self._start_consumers()
        self._close_with_management_api()
        self._assert_consumers_stopped(threads, results)

    def _close_with_management_api(self):
        url = parse.urlsplit(os.environ['MANAGEMENT_URL'])
        base_url = f'{url.scheme}://{url.hostname}:{url.port}/api'
        token = base64.b64encode(b'guest:guest').decode()
        headers = {'Authorization': f'Basic {token}'}
        vhost = parse.quote(self.connection.args['virtual_host'], safe='')
        queue_url = f'{base_url}/queues/{vhost}/{self.queue_name}'
        # Docker NAT hides the client port. Find the connection of the
        # consumers on the queue of this test.
        deadline = time.monotonic() + TIMEOUT
        while time.monotonic() < deadline:
            req = request.Request(queue_url, headers=headers)
            with request.urlopen(req, timeout=TIMEOUT) as response:
                names = {
                    consumer['channel_details']['connection_name']
                    for consumer in json.load(response).get(
                        'consumer_details', []
                    )
                }
            if len(names) > 1:
                self.fail(f'Consumers on more than one connection: {names}')
            if names:
                name = parse.quote(names.pop(), safe='')
                req = request.Request(
                    f'{base_url}/connections/{name}',
                    headers=headers,
                    method='DELETE',
                )
                request.urlopen(req, timeout=TIMEOUT).close()
                return
            time.sleep(0.5)
        self.fail('Connection not found in the management API')


@unittest.skipUnless(os.environ.get('RABBITMQ_URL'), 'RABBITMQ_URL not set')
class ReconnectTestCase(unittest.TestCase):
    def test_reconnect_waits_for_handshake(self):
        connection = rabbitpy.Connection(os.environ['RABBITMQ_URL'])
        connection.close()
        connected = run_with_timeout(self, connection.connect)
        self.assertNotIsInstance(connected, BaseException)
        try:
            self.assertTrue(connection._channel0.open)  # type: ignore[union-attr]
            self.assertFalse(connection.blocked)
            self.assertFalse(connection._events.is_set(events.CHANNEL0_CLOSE))
            with connection.channel() as channel:
                self.assertTrue(channel.open)
        finally:
            closed = run_with_timeout(self, connection.close)
        self.assertNotIsInstance(closed, BaseException)
