"""
Test the rabbitpy.channel classes

"""

from unittest import mock

from pamqp import commands

from rabbitpy import exceptions
from tests import helpers


class ServerCapabilitiesTest(helpers.TestCase):
    def test_basic_nack_disabled(self):
        self.channel._server_capabilities['basic.nack'] = False
        self.assertFalse(self.channel._supports_basic_nack)

    def test_basic_nack_enabled(self):
        self.channel._server_capabilities['basic.nack'] = True
        self.assertTrue(self.channel._supports_basic_nack)

    def test_consumer_cancel_notify_disabled(self):
        self.channel._server_capabilities['consumer_cancel_notify'] = False
        self.assertFalse(self.channel._supports_consumer_cancel_notify)

    def test_consumer_cancel_notify_enabled(self):
        self.channel._server_capabilities['consumer_cancel_notify'] = True
        self.assertTrue(self.channel._supports_consumer_cancel_notify)

    def test_consumer_priorities_disabled(self):
        self.channel._server_capabilities['consumer_priorities'] = False
        self.assertFalse(self.channel._supports_consumer_priorities)

    def test_consumer_priorities_enabled(self):
        self.channel._server_capabilities['consumer_priorities'] = True
        self.assertTrue(self.channel._supports_consumer_priorities)

    def test_per_consumer_qos_disabled(self):
        self.channel._server_capabilities['per_consumer_qos'] = False
        self.assertFalse(self.channel._supports_per_consumer_qos)

    def test_per_consumer_qos_enabled(self):
        self.channel._server_capabilities['per_consumer_qos'] = True
        self.assertTrue(self.channel._supports_per_consumer_qos)

    def test_publisher_confirms_disabled(self):
        self.channel._server_capabilities['publisher_confirms'] = False
        self.assertFalse(self.channel._supports_publisher_confirms)

    def test_publisher_confirms_enabled(self):
        self.channel._server_capabilities['publisher_confirms'] = True
        self.assertTrue(self.channel._supports_publisher_confirms)

    def test_invoking_consume_raises(self):
        self.channel._server_capabilities['consumer_priorities'] = False
        self.assertRaises(
            exceptions.NotSupportedError,
            self.channel.register_consumer,
            self,
            True,
            100,
        )

    def test_invoking_basic_nack_raises(self):
        self.channel._server_capabilities['basic_nack'] = False
        self.assertRaises(
            exceptions.NotSupportedError, self.channel._multi_nack, 100
        )

    def test_invoking_enable_publisher_confirms_raises(self):
        self.channel._server_capabilities['publisher_confirms'] = False
        self.assertRaises(
            exceptions.NotSupportedError,
            self.channel.enable_publisher_confirms,
        )


class LifecycleTest(helpers.TestCase):
    def test_remote_close_replies_and_marks_closed(self):
        frame = commands.Channel.Close(404, 'NOT_FOUND', 50, 10)
        with self.assertRaises(exceptions.AMQPNotFound):
            self.channel._on_remote_close(frame)
        self.assertTrue(self.channel.closed)
        self.assertEqual(self.channel.state_description, 'Remotely Closed')
        write_queue = self.channel._write_queue
        assert write_queue is not None
        channel_id, reply = write_queue.get_nowait()
        self.assertEqual(channel_id, 1)
        self.assertIsInstance(reply, commands.Channel.CloseOk)

    def test_rpc_after_remote_close_raises(self):
        self.channel._set_state(self.channel.REMOTE_CLOSED)
        with self.assertRaises(exceptions.ChannelClosedException):
            self.channel.rpc(commands.Basic.Qos())

    def test_exit_with_exception_closes_on_server(self):
        with mock.patch.object(self.channel, 'close') as close:
            with self.assertRaises(ValueError):
                with self.channel:
                    raise ValueError('user error')
        close.assert_called_once_with()
        self.assertTrue(self.channel.closed)

    def test_wait_on_frame_raises_when_connection_closed(self):
        self.connection.closed = True
        with self.assertRaises(exceptions.ConnectionClosed):
            self.channel._wait_on_frame(commands.Basic.Deliver)
