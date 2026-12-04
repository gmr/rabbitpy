"""
Implement the base channel construct that is used by rabbitpy objects
such as :py:class:`Exchange <rabbitpy.Exchange>` or
:py:class:`Exchange <rabbitpy.Queue>`. It is responsible for coordinating
the communication between the IO thread and the higher-level objects.

"""

from __future__ import annotations

import logging
import queue
import socket
import types
from typing import TYPE_CHECKING

from pamqp import base as pamqp_base
from pamqp import commands, header

from rabbitpy import (
    base,
    exceptions,
    message,
)
from rabbitpy import (
    events as rabbitpy_events,
)

if TYPE_CHECKING:
    from rabbitpy import amqp, amqp_queue
    from rabbitpy import connection as conn

LOGGER = logging.getLogger(__name__)

BASIC_DELIVER = 'Basic.Deliver'
CONTENT_BODY = 'ContentBody'
CONTENT_HEADER = 'ContentHeader'


class Channel(base.AMQPChannel):
    """The Channel object is the communications object used by Exchanges,
    Messages, Queues, and Transactions. It is created by invoking the
    :py:meth:`rabbitpy.Connection.channel()
    <rabbitpy.connection.Connection.channel>` method. It can act as a context
    manager, allowing for quick shorthand use:

    .. code:: python

        with connection.channel():
           # Do something

    To create a new channel, invoke
    py:meth:`~rabbitpy.connection.Connection.channel()`


    To improve performance, pass blocking_read to True. Note that doing
    so prevents ``KeyboardInterrupt``/CTRL-C from exiting the Python
    interpreter.

    :param int channel_id: The channel # to use for this instance
    :param dict server_capabilities: Features the server supports
    :param events: Event management object
    :param exception_queue: Exception queue
    :param read_queue: The queue to read pending frames from
    :param write_queue: The queue to write pending AMQP objs to
    :param maximum_frame_size: The max frame size for msg bodies
    :param write_trigger: Write to this socket to break IO waiting
    :param blocking_read: Use blocking `Queue.get` to improve performance
    :raises: rabbitpy.exceptions.RemoteClosedChannelException
    :raises: rabbitpy.exceptions.AMQPException

    """

    def __init__(
        self,
        channel_id: int,
        server_capabilities: dict,
        events: rabbitpy_events.Events,
        exception_queue: queue.Queue,
        read_queue: queue.Queue,
        write_queue: queue.Queue,
        maximum_frame_size: int,
        write_trigger: socket.socket,
        connection: conn.Connection,
        blocking_read: bool = False,
    ):
        """Create a new instance of the Channel class"""
        super().__init__(
            exception_queue, write_trigger, connection, blocking_read
        )
        self._channel_id = channel_id
        self._consuming = False
        self._events = events
        self._maximum_frame_size = maximum_frame_size
        self._publisher_confirms = False
        self._read_queue = read_queue
        self._write_queue = write_queue
        self._server_capabilities = server_capabilities
        self.consumers = {}

    def __enter__(self) -> Channel:
        """For use as a context manager, return a handle to this object
        instance.

        """
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        unused_exc_tb: types.TracebackType | None,
    ):
        """When leaving the context, examine why the context is leaving, if
        it's  an exception or what.

        """
        if exc_type and exc_val:
            LOGGER.debug('Exiting due to exception: %r', exc_val)
            # Close on the server too, or RabbitMQ keeps the channel open
            # and rejects the next Channel.Open for this ID (504).
            if self.open and not self._connection.closed:
                try:
                    self.close()
                except Exception as error:  # noqa: BLE001
                    LOGGER.debug('Error closing channel: %r', error)
            if not self.closed:  # Keep REMOTE_CLOSED if it is set
                self._set_state(self.CLOSED)
            raise exc_val
        if self.open:
            self.close()

    def cancel_consumer(
        self,
        obj: amqp.AMQP | amqp_queue.Queue,
        consumer_tag: str | None = None,
        nowait: bool = False,
    ) -> None:
        """Cancel the consuming of a queue.

        .. note:: This is a low level method and should not be directly used.

        :param obj: The queue to cancel
        :param consumer_tag: The consumer tag to cancel
        :param nowait: Do not wait on RPC to finish before returning

        """
        consumer_tag = consumer_tag or obj.consumer_tag
        self._interrupt_wait_on_frame(
            self._on_ready_to_cancel, consumer_tag, nowait
        )

    def close(self) -> None:
        """Close the channel, cancelling any active consumers, purging the read
        queue, while looking to see if a Basic.Nack should be sent, sending it
        if so.

        """
        if self._connection.closed:
            LOGGER.debug(
                'Channel %i close invoked when connection closed',
                self._channel_id,
            )
        elif self.closed:
            LOGGER.debug(
                'Channel %i close invoked when already closed',
                self._channel_id,
            )
        else:
            self._set_state(self.CLOSING)

        # Empty the queue and nack the max id (and all previous)
        if self.consumers:
            delivery_tag = 0
            discard_counter = 0
            ack_tags = []
            for queue_obj, no_ack in self.consumers.values():
                self.cancel_consumer(queue_obj)
                if not no_ack:
                    LOGGER.debug(
                        'Channel %i will nack messages for %s',
                        self._channel_id,
                        queue_obj.consumer_tag,
                    )
                    ack_tags.append(queue_obj.consumer_tag)

            # If there are any ack tags, get the last msg to nack
            if ack_tags:
                while not self._read_queue.empty():
                    frame_value = self._get_from_read_queue()
                    if not frame_value:
                        break
                    if (
                        frame_value.name == BASIC_DELIVER
                        and frame_value.consumer_tag in ack_tags
                    ):
                        if delivery_tag < frame_value.delivery_tag:
                            delivery_tag = frame_value.delivery_tag
                    discard_counter += 1
                if delivery_tag:
                    self._multi_nack(delivery_tag)

        super().close()

    def consume_message(self) -> message.Message | None:
        """Get a message from the stack, blocking while doing so. If a consumer
        is cancelled out-of-band, we will receive a Basic.CancelOk
        instead.

        .. note:: This is a low level method and should not be called directly.

        """
        if not self.consumers:
            raise exceptions.NotConsumingError
        frame = self._wait_on_frame([commands.Basic.Deliver])
        LOGGER.debug('Waited on frame, got %r', frame)
        if frame:
            return self._wait_for_content_frames(frame)
        return None

    def enable_publisher_confirms(self) -> None:
        """Turn on Publisher Confirms. If confirms are turned on, the
        `Message.publish` command will return a bool indicating if a message
        has been successfully published.

        """
        if not self._supports_publisher_confirms:
            raise exceptions.NotSupportedError('Confirm.Select')
        self.rpc(commands.Confirm.Select())
        self._publisher_confirms = True

    @property
    def id(self) -> int:  # pylint: disable=invalid-name
        """Return the channel id"""
        return self._channel_id

    @property
    def maximum_frame_size(self) -> int:
        """Return the AMQP maximum frame size"""
        return self._maximum_frame_size

    def open(self) -> None:
        """Open the channel, invoked upon creation by the Connection"""
        self._set_state(self.OPENING)
        self.write_frame(self._build_open_frame())
        self._wait_on_frame(commands.Channel.OpenOk)
        self._set_state(self.OPEN)
        LOGGER.debug('Channel #%i open', self._channel_id)

    def prefetch_count(self, value: int, all_channels: bool = False) -> None:
        """Set a prefetch count for the channel (or all channels on the same
        connection).

        :param value: The prefetch count to value
        :param all_channels: Set the prefetch count on all channels on the
                             same connection

        """
        self.rpc(
            commands.Basic.Qos(prefetch_count=value, global_=all_channels)
        )

    def prefetch_size(self, value: int, all_channels: bool = False) -> None:
        """Set a prefetch size in bytes for the channel (or all channels on the
        same connection).

        :param int value: The prefetch size value
        :param bool all_channels: Set the prefetch size on all channels on the
                                  same connection

        """
        if value:
            self.rpc(
                commands.Basic.Qos(prefetch_size=value, global_=all_channels)
            )

    @property
    def publisher_confirms(self) -> bool:
        """Returns True if publisher confirms are enabled."""
        return self._publisher_confirms

    def recover(self, requeue: bool = False) -> None:
        """Recover all unacknowledged messages that are associated with this
        channel.

        :param requeue: Requeue the message

        """
        self.rpc(commands.Basic.Recover(requeue=requeue))

    def register_consumer(
        self,
        obj: amqp_queue.Queue,
        no_ack: bool,
        priority: int | None = None,
    ) -> None:
        """Register a Queue object as a consumer, issuing Basic.Consume.

        .. note:: This is a low level method and should not be called directly.

        :param obj: The queue to consume
        :param no_ack: no_ack mode
        :param priority: Consumer priority
        :raises: ValueError

        """
        args = {}
        if priority is not None:
            if not self._supports_consumer_priorities:
                raise exceptions.NotSupportedError('consumer_priorities')
            if not isinstance(priority, int):
                raise ValueError('Consumer priority must be an int')
            args['x-priority'] = priority
        self.rpc(
            commands.Basic.Consume(
                queue=obj.name,
                consumer_tag=obj.consumer_tag,
                no_ack=no_ack,
                arguments=args,
            )
        )
        self.consumers[obj.consumer_tag] = (obj, no_ack)

    @staticmethod
    def _build_open_frame() -> commands.Channel.Open:
        """Build and return a channel open frame"""
        return commands.Channel.Open()

    def _on_ready_to_cancel(self, consumer_tag: str, nowait: bool) -> None:
        self._check_for_exceptions()
        if self.closed:
            return
        LOGGER.debug(
            'Cancelling consumer while %r (%r)',
            self.state_description,
            self._connection.state_description,
        )
        if consumer_tag in self.consumers:
            del self.consumers[consumer_tag]
        if nowait:
            self.write_frame(
                commands.Basic.Cancel(consumer_tag=consumer_tag, nowait=True)
            )
            return
        self.rpc(commands.Basic.Cancel(consumer_tag=consumer_tag))

    def _check_for_rpc_request(self, value: pamqp_base.Frame) -> None:
        """Inspect a frame to see if it's an RPC request from RabbitMQ."""
        LOGGER.debug('Checking for RPC request: %r', value)
        super()._check_for_rpc_request(value)
        if isinstance(value, commands.Basic.Return):
            raise exceptions.MessageReturnedException(
                value.reply_code,
                value.reply_text,
                value.exchange,
                value.routing_key,
            )
        elif isinstance(value, commands.Basic.Cancel):
            self._waiting = False
            if value.consumer_tag in self.consumers:
                del self.consumers[value.consumer_tag]
            raise exceptions.RemoteCancellationException(value.consumer_tag)

    def _create_message(
        self,
        method_frame: pamqp_base.Frame | None,
        header_frame: header.ContentHeader | None,
        body: str | bytes | None,
    ) -> message.Message | None:
        """Create a message instance with the channel it was received on and
        the dictionary of message parts. Will return None if no message can be
        created.

        :param method_frame: The method frame value
        :param header_frame: Header frame value
        :param body: The message body

        """
        if not method_frame:
            LOGGER.warning('Received empty method_frame, returning None')
            return None
        if not header_frame:
            LOGGER.debug('Malformed header frame: %r', header_frame)
        if header_frame:
            p = header_frame.properties
            props = {
                k: getattr(p, k)
                for k in p.attributes()
                if getattr(p, k) is not None
            }
        else:
            props = {}
        msg = message.Message(self, body, props)
        msg.method = method_frame
        msg.name = method_frame.name
        return msg

    def _get_from_read_queue(self) -> pamqp_base.Frame | None:
        """Fetch a frame from the read queue and return it, otherwise return
        None

        """
        try:
            frame_value = self._read_queue.get(False)
        except queue.Empty:
            return None

        try:
            self._read_queue.task_done()
        except ValueError:
            pass
        return frame_value

    def get_message(self) -> message.Message | None:
        """Try and get a delivered message from the connection's stack.

        .. note: This is for internal use only

        """
        frame_value = self._wait_on_frame(
            [commands.Basic.GetOk, commands.Basic.GetEmpty]
        )
        if isinstance(frame_value, commands.Basic.GetEmpty):
            return None
        return self._wait_for_content_frames(frame_value)

    def _multi_nack(self, delivery_tag: int, requeue: bool = True) -> None:
        """Send a multiple negative acknowledgement, re-queueing the items

        :param delivery_tag: The delivery tag for this channel
        :param requeue: Requeue the messages

        """
        if not self._supports_basic_nack:
            raise exceptions.NotSupportedError('Basic.Nack')
        if self._is_debugging:
            LOGGER.debug('Sending Basic.Nack with requeue')
        self.rpc(
            commands.Basic.Nack(
                delivery_tag=delivery_tag, multiple=True, requeue=requeue
            )
        )

    def _reject_inbound_message(
        self, method_frame: commands.Basic.Deliver
    ) -> None:
        """Used internally to reject a message when it's been received during
        a state that it should not have been.

        :param method_frame: The method frame

        """
        self.rpc(
            commands.Basic.Reject(
                delivery_tag=method_frame.delivery_tag, requeue=True
            )
        )

    @property
    def _supports_basic_nack(self) -> bool:
        """Indicates if the server supports `Basic.Nack`"""
        return self._server_capabilities.get('basic.nack', False)

    @property
    def _supports_consumer_cancel_notify(self) -> bool:
        """Indicates if the server supports sending consumer cancellation
        notifications

        """
        return self._server_capabilities.get('consumer_cancel_notify', False)

    @property
    def _supports_consumer_priorities(self) -> bool:
        """Indicates if the server supports consumer priorities"""
        return self._server_capabilities.get('consumer_priorities', False)

    @property
    def _supports_per_consumer_qos(self) -> bool:
        """Indicates if the server supports per consumer qos"""
        return self._server_capabilities.get('per_consumer_qos', False)

    @property
    def _supports_publisher_confirms(self) -> bool:
        """Indicates if the server supports publisher confirmations"""
        return self._server_capabilities.get('publisher_confirms', False)

    def _wait_for_content_frames(
        self,
        method_frame: commands.Basic.Deliver
        | commands.Basic.Get
        | commands.Basic.Return,
    ) -> message.Message | None:
        """Used by both Channel._get_message and Channel._consume_message for
        getting a message parts off the queue and returning the fully
        constructed message.

        :param method_frame: The method frame for the message

        """
        if self.closing or self.closed:
            return None

        consuming = isinstance(method_frame, commands.Basic.Deliver)
        if consuming and not self.consumers:
            return None

        if self._is_debugging:
            LOGGER.debug(
                'Waiting on content frames for %s: %r',
                method_frame.name,
                method_frame.delivery_tag,
            )

        header_value = self._wait_on_frame(CONTENT_HEADER)
        if not header_value:
            self._reject_inbound_message(method_frame)
            return None

        self._check_for_rpc_request(header_value)
        if self._interrupt_is_set:
            return self._on_interrupt_set()

        error = False

        body_value = bytearray()
        body_length_received = 0
        body_total_size = header_value.body_size

        while body_length_received < body_total_size:
            body_part = self._wait_on_frame(CONTENT_BODY)

            self._check_for_rpc_request(body_part)
            if self._interrupt_is_set:
                self._on_interrupt_set()
                error = True
            elif not body_part:
                break
            elif self.closing or self.closed:
                error = True
            elif consuming and not self.consumers:
                self._reject_inbound_message(method_frame)
                error = True
            if error:
                return

            body_length_received += len(body_part.value)
            body_value += body_part.value

        return self._create_message(method_frame, header_value, body_value)
