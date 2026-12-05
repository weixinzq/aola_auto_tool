import unittest
from unittest.mock import AsyncMock

from src.config import DownCmd, MSG_TYPE_EXT, MSG_TYPE_SYS
from src.network.socket_client import GameSocket
from src.protocol.amf3 import Amf3Writer
from src.protocol.message_codec import build_message, pack_int, pack_utf
from src.protocol.packet_decoder import decode_server_body, parse_sys_fields_legacy


def extension_body(message):
    writer = Amf3Writer()
    writer.write_object(message)
    return bytes((MSG_TYPE_EXT,)) + writer.to_bytes()


class PacketDecoderTests(unittest.TestCase):
    def test_extension_raw_and_system_bodies(self):
        message = {"_cmd": "fixture", "data": [1, "示例"]}
        self.assertEqual(decode_server_body(extension_body(message)), message)
        self.assertEqual(decode_server_body(b"\x02\x01\xff"), {"_type": 2, "data": b"\x01\xff"})
        # Legacy field names are shared with AMF3 strings in the values.
        action = 123
        system = build_message(MSG_TYPE_SYS, action, -1, b"\x03x\x06\x00")
        self.assertEqual(decode_server_body(system), {
            "_type": MSG_TYPE_SYS, "_action": action, "_room_id": -1, "x": "x",
        })
        self.assertEqual(parse_sys_fields_legacy(b"\x03x\x06\x03A"), {"x": "A"})
        self.assertEqual(parse_sys_fields_legacy(b"\x03\xff\x06\x03A"), {})

    def test_invalid_payloads_and_truncated_system_string(self):
        for body in (b"", b"\x00", b"\x01", b"\x01\x01", b"\xff"):
            with self.subTest(body=body), self.assertRaises(ValueError):
                decode_server_body(body)
        malformed = build_message(MSG_TYPE_SYS, DownCmd.joinKO, -1, b"\x00\x03x")
        self.assertEqual(decode_server_body(malformed), {
            "_action": DownCmd.joinKO, "_room_id": -1, "_cmd": "joinKO", "parse_error": "系统消息字符串超出数据范围",
        })

    def test_socket_updates_room_state_after_decoding_system_messages(self):
        socket = GameSocket()
        room_data = pack_int(17) + pack_utf("示例房间") + pack_int(100) + pack_utf("")
        accepted = build_message(MSG_TYPE_SYS, DownCmd.joinOK, -1, room_data)
        self.assertEqual(socket._decode_server_body(accepted), decode_server_body(accepted))
        self.assertEqual((socket.active_room_id, socket.active_room_name), (17, "示例房间"))

        mismatch = build_message(MSG_TYPE_SYS, DownCmd.joinOK, 42, room_data)
        self.assertIn("不一致", socket._decode_server_body(mismatch)["parse_error"])
        self.assertEqual((socket.active_room_id, socket.active_room_name), (-1, ""))

        for action, command in ((DownCmd.joinKO, "joinKO"), (DownCmd.logKO, "logKO")):
            with self.subTest(action=action):
                socket._decode_server_body(accepted)
                denied = build_message(MSG_TYPE_SYS, action, 17, pack_utf("示例错误"))
                self.assertEqual(socket._decode_server_body(denied)["_cmd"], command)
                self.assertEqual((socket.active_room_id, socket.active_room_name), (-1, ""))


class PacketReceiveTests(unittest.IsolatedAsyncioTestCase):
    async def test_receive_skips_invalid_body_and_returns_the_following_message(self):
        socket = GameSocket()
        message = {"_cmd": "fixture"}
        socket._recv_packet = AsyncMock(side_effect=[(b"\xff", None), (extension_body(message), None)])
        with self.assertLogs("src.network.socket_client", level="WARNING"):
            self.assertEqual(await socket.recv_message(timeout=0.5), message)
        self.assertEqual(socket._recv_packet.await_count, 2)
