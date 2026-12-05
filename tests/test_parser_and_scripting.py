import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from src.messaging.parser import SendMessageParseError, parse_pipe_separated_messages, parse_send_message
from src.network.context import MessageRouter
from src.scripting import AppContext, SendMessage
from src.scripting.loader import discover_scripts


class ParserTests(unittest.TestCase):
    def test_send_message_and_quoted_pipe_in_batch(self):
        first = '#send={"id":0,"cmd":"fixture","param":{"text":"a|b"}}|'
        last = '#send={"id":65535,"cmd":"other","param":{}}|'
        expected = SendMessage(0, "fixture", {"text": "a|b"})
        self.assertEqual(parse_send_message(first), expected)
        self.assertEqual(parse_pipe_separated_messages(first + "\n#time=0.5|\n" + last),
                         [expected, SendMessage(-1, "#time", {"seconds": 0.5}), SendMessage(65535, "other", {})])

    def test_rejects_invalid_send_json_and_fields(self):
        for message in (
            '#send={"id":1,"cmd":"x","param":{}}',
            "#send={invalid}|",
            "#send=[]|",
            '#send={"id":true,"cmd":"x","param":{}}|',
            '#send={"id":65536,"cmd":"x","param":{}}|',
            '#send={"id":1,"cmd":"x","param":[]}|',
            '#send={"id":1,"cmd":"x","param":{},"unexpected":true}|',
            "#time=inf|",
        ):
            with self.subTest(message=message), self.assertRaises(SendMessageParseError):
                parse_send_message(message)


class ScriptDiscoveryTests(unittest.TestCase):
    def test_discovery_exposes_models_and_skips_template_and_legacy_schemas(self):
        scripts = {script.module_name: script for script in discover_scripts()}
        self.assertNotIn("scripts._template", scripts)
        self.assertNotIn("scripts._export_openapi", scripts)
        self.assertIsNone(scripts["scripts.rank_info"].params_schema)
        schema = scripts["scripts.item_count"].params_schema
        self.assertEqual(schema["required"], ["item_id"])
        self.assertEqual(schema["properties"]["item_id"]["exclusiveMinimum"], 0)


class MessageSubscriptionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.socket = SimpleNamespace(send_xt_message=AsyncMock())
        self.router = MessageRouter(self.socket)
        self.context = AppContext({}, None, None, self.socket, self.router)

    async def test_subscription_context_manager_closes_after_exception(self):
        with self.assertRaisesRegex(RuntimeError, "fixture"):
            with self.router.subscribe() as subscription:
                self.router.publish({"_cmd": "fixture"})
                self.assertEqual(await subscription.wait_for(lambda m: True, timeout=0.1), {"_cmd": "fixture"})
                raise RuntimeError("fixture")
        self.assertFalse(self.router._subscribers)

    async def test_request_subscribes_before_send_and_filters_reply(self):
        async def send(_ext_id, command, _params):
            self.router.publish({"_cmd": "other"})
            self.router.publish({"_cmd": command, "value": 42})

        self.socket.send_xt_message.side_effect = send
        self.assertEqual(await self.context.request_xt(1, "fixture"), {"_cmd": "fixture", "value": 42})
        self.socket.send_xt_message.assert_awaited_once_with(1, "fixture", {})
        self.assertFalse(self.router._subscribers)

        reply = await self.context.request_xt(1, "fixture", {"value": 7},
                                              predicate=lambda message: message["_cmd"] == "other")
        self.assertEqual(reply, {"_cmd": "other"})
        self.socket.send_xt_message.assert_awaited_with(1, "fixture", {"value": 7})

    async def test_request_timeout_and_send_failure_close_the_subscription(self):
        with self.assertRaises(asyncio.TimeoutError):
            await self.context.request_xt(1, "fixture", timeout=0.01, max_queue_size=1)
        self.assertFalse(self.router._subscribers)
        self.socket.send_xt_message.side_effect = OSError("fixture")
        with self.assertRaises(OSError):
            await self.context.request_xt(1, "fixture")
        self.assertFalse(self.router._subscribers)
