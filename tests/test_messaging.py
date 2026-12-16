import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from aiokafka.errors import KafkaError
from aiokafka.structs import TopicPartition
from fastapi import HTTPException
from pydantic import ValidationError
from redis.exceptions import ConnectionError as RedisConnectionError

import main


def make_request(**state):
    return SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(**state)))


def kafka_record(offset, value):
    return SimpleNamespace(topic=main.KAFKA_TOPIC, partition=0, offset=offset, value=value)


class FakeConsumer:
    def __init__(self, records):
        self.records = records
        self.commit = AsyncMock()

    async def __aiter__(self):
        for record in self.records:
            yield record


class MessagingTests(unittest.IsolatedAsyncioTestCase):
    def test_input_validation(self):
        self.assertEqual(main.MessageInput(sender=" Owl ", text=" Hi ").text, "Hi")
        for invalid in [" ", "x" * 501]:
            with self.assertRaises(ValidationError):
                main.MessageInput(sender="Owl", text=invalid)

    async def test_publish_message(self):
        producer = SimpleNamespace(send_and_wait=AsyncMock())
        result = await main.create_message(
            main.MessageInput(sender="Owl", text="Hello"), make_request(producer=producer)
        )
        topic, payload = producer.send_and_wait.await_args.args
        self.assertEqual(topic, main.KAFKA_TOPIC)
        self.assertEqual(json.loads(payload), result.model_dump())
        self.assertTrue(result.id)

    async def test_publish_failure_returns_503(self):
        producer = SimpleNamespace(send_and_wait=AsyncMock(side_effect=KafkaError()))
        with self.assertRaises(HTTPException) as result:
            await main.create_message(
                main.MessageInput(sender="Owl", text="Hi"), make_request(producer=producer)
            )
        self.assertEqual(result.exception.status_code, 503)

    async def test_health_checks_consumer_and_redis(self):
        redis = SimpleNamespace(ping=AsyncMock(return_value=True))
        task = MagicMock()
        task.done.return_value = False
        request = make_request(redis=redis, consumer_task=task, consumer_error=None)
        self.assertEqual(await main.health(request), {"status": "ok"})

        redis.ping.side_effect = RedisConnectionError()
        with self.assertRaises(HTTPException) as result:
            await main.health(request)
        self.assertEqual(result.exception.status_code, 503)

        redis.ping.side_effect = None
        request.app.state.consumer_error = "Redis write failed"
        with self.assertRaises(HTTPException) as result:
            await main.health(request)
        self.assertEqual(result.exception.status_code, 503)

        request.app.state.consumer_error = None
        task.done.return_value = True
        with self.assertRaises(HTTPException) as result:
            await main.health(request)
        self.assertEqual(result.exception.status_code, 503)

    async def test_history_and_unavailable_redis(self):
        message = main.Message(id="one", sender="Owl", text="Hi")
        redis = SimpleNamespace(lrange=AsyncMock(return_value=[message.model_dump_json()]))
        request = make_request(redis=redis)
        self.assertEqual(await main.list_messages(request), [message])
        redis.lrange.assert_awaited_once_with(main.REDIS_HISTORY_KEY, 0, -1)
        redis.lrange.side_effect = RedisConnectionError()
        with self.assertRaises(HTTPException) as result:
            await main.list_messages(request)
        self.assertEqual(result.exception.status_code, 503)

    async def test_consumer_retries_storage_before_broadcast_and_commit(self):
        message = main.Message(id="one", sender="Owl", text="Hi")
        consumer = FakeConsumer([kafka_record(4, message.model_dump_json().encode())])
        state = SimpleNamespace(consumer_error=None)
        redis = MagicMock()
        pipeline = MagicMock()
        redis.pipeline.return_value.__aenter__.return_value = pipeline
        pipeline.execute = AsyncMock(side_effect=[RedisConnectionError(), []])

        async def check_broadcast(delivered):
            self.assertEqual(delivered, message)
            self.assertEqual(pipeline.execute.await_count, 2)
            self.assertIsNone(state.consumer_error)
            consumer.commit.assert_not_awaited()

        with patch.object(main, "broadcast_message", side_effect=check_broadcast) as broadcast:
            with patch.object(main.asyncio, "sleep", new_callable=AsyncMock) as sleep:
                await main.consume_messages(consumer, redis, state)
                sleep.assert_awaited_once_with(1)

        pipeline.lrem.assert_called_with(main.REDIS_HISTORY_KEY, 0, message.model_dump_json())
        pipeline.rpush.assert_called_with(main.REDIS_HISTORY_KEY, message.model_dump_json())
        pipeline.ltrim.assert_called_with(main.REDIS_HISTORY_KEY, -main.HISTORY_LIMIT, -1)
        broadcast.assert_awaited_once()
        consumer.commit.assert_awaited_once_with({TopicPartition(main.KAFKA_TOPIC, 0): 5})

    async def test_invalid_kafka_record_does_not_stop_consumer(self):
        valid = main.Message(id="two", sender="Owl", text="Hi")
        consumer = FakeConsumer([
            kafka_record(0, b"not JSON"),
            kafka_record(1, valid.model_dump_json().encode()),
        ])
        redis = MagicMock()
        pipeline = MagicMock()
        redis.pipeline.return_value.__aenter__.return_value = pipeline
        pipeline.execute = AsyncMock()
        with patch.object(main, "broadcast_message", new_callable=AsyncMock) as broadcast:
            await main.consume_messages(consumer, redis, SimpleNamespace(consumer_error=None))
        broadcast.assert_awaited_once_with(valid)
        self.assertEqual([call.args[0] for call in consumer.commit.await_args_list], [
            {TopicPartition(main.KAFKA_TOPIC, 0): 1},
            {TopicPartition(main.KAFKA_TOPIC, 0): 2},
        ])

    async def test_disconnected_socket_does_not_block_other_recipients(self):
        message = main.Message(id="one", sender="Owl", text="Hi")
        closed = MagicMock()
        closed.send_json = AsyncMock(side_effect=OSError())
        live = MagicMock()
        live.send_json = AsyncMock()
        with patch.object(main, "connections", {closed, live}):
            await main.broadcast_message(message)
            self.assertNotIn(closed, main.connections)
            live.send_json.assert_awaited_once_with(message.model_dump())


if __name__ == "__main__":
    unittest.main()
