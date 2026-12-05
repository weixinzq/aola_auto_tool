"""Decode unencrypted server frame bodies without a network connection."""
from __future__ import annotations

import struct

from src.config import DownCmd, MSG_TYPE_EXT, MSG_TYPE_SYS
from src.protocol.amf3 import Amf3Reader, decode_amf3
from src.protocol.message_codec import parse_legacy_fields


def decode_server_body(body: bytes) -> dict:
    """Decode one validated server body beginning with its message type."""
    if not body:
        raise ValueError("服务端消息缺少类型字段")

    msg_type = body[0]
    if msg_type == MSG_TYPE_SYS:
        system = parse_headered_system(body)
        if system is None:
            if len(body) < 7:
                raise ValueError("服务端系统消息头不完整")
            action = struct.unpack(">H", body[1:3])[0]
            room_id = struct.unpack(">i", body[3:7])[0]
            fields = parse_legacy_fields(body[7:])
            system = {"_type": MSG_TYPE_SYS, "_action": action, "_room_id": room_id}
            system.update(fields)
        return system

    if msg_type == MSG_TYPE_EXT:
        try:
            message = decode_amf3(body[1:])
        except (EOFError, ValueError, IndexError, struct.error) as exc:
            raise ValueError(
                f"服务端 AMF3 消息解析失败：type={msg_type}, bytes={len(body)}"
            ) from exc
        if not isinstance(message, dict):
            raise ValueError(
                "服务端扩展消息不是 AMF3 对象："
                f"type={msg_type}, bytes={len(body)}"
            )
        return message

    if msg_type == 2:
        return {"_type": 2, "data": body[1:]}

    raise ValueError(f"未知服务端消息类型：type={msg_type}, bytes={len(body)}")


def read_prefix_string(data: bytes, position: int) -> tuple[str, int]:
    if position + 2 > len(data):
        raise ValueError("系统消息缺少字符串长度")
    length = struct.unpack(">H", data[position:position + 2])[0]
    start = position + 2
    end = start + length
    if end > len(data):
        raise ValueError("系统消息字符串超出数据范围")
    return data[start:end].decode("utf-8", errors="replace"), end


def parse_headered_system(data: bytes) -> dict | None:
    """Parse the unencrypted SYS room/login error messages used by H5."""
    if len(data) < 7 or data[0] != MSG_TYPE_SYS:
        return None
    action = struct.unpack(">H", data[1:3])[0]
    if action not in {DownCmd.joinOK, DownCmd.joinKO, DownCmd.logKO}:
        return None
    header_room_id = struct.unpack(">i", data[3:7])[0]
    result = {"_action": action, "_room_id": header_room_id}
    position = 7
    try:
        if action == DownCmd.joinOK:
            if position + 4 > len(data):
                raise ValueError("joinOK 缺少房间 ID")
            room_id = struct.unpack(">i", data[position:position + 4])[0]
            position += 4
            room_name, position = read_prefix_string(data, position)
            if position + 4 > len(data):
                raise ValueError("joinOK 缺少房间容量")
            max_users = struct.unpack(">i", data[position:position + 4])[0]
            position += 4
            join_data, _ = read_prefix_string(data, position)
            result.update(
                {
                    "_cmd": "joinOK",
                    "room_id": room_id,
                    "room_name": room_name,
                    "max_users": max_users,
                    "join_data": join_data,
                }
            )
        elif action == DownCmd.joinKO:
            error, _ = read_prefix_string(data, position)
            result.update({"_cmd": "joinKO", "msg": error})
        else:
            error, _ = read_prefix_string(data, position)
            result.update({"_cmd": "logKO", "msg": error})
    except ValueError as exc:
        command = {
            DownCmd.joinOK: "joinOK",
            DownCmd.joinKO: "joinKO",
            DownCmd.logKO: "logKO",
        }[action]
        result.update({"_cmd": command, "parse_error": str(exc)})
    return result


def parse_sys_fields_legacy(data: bytes) -> dict:
    """解析老的 AMF 字段格式，先读所有字段名再读值。"""
    p = 0
    names = []

    # 字段名长度为奇数 (2*strlen+1)，部分字节与 AMF3 值类型有歧义。
    while p + 1 < len(data):
        field_start = p
        name_len = data[p]
        if name_len < 3 or name_len > 200 or name_len % 2 == 0:
            break
        p += 1
        name_bytes = (name_len - 1) // 2
        if name_bytes <= 0 or p + name_bytes > len(data):
            p -= 1
            break
        try:
            name = data[p:p + name_bytes].decode("utf-8")
        except (UnicodeDecodeError, ValueError):
            p = field_start
            break
        p += name_bytes
        if name and name.isprintable():
            names.append(name)
        else:
            p = field_start
            break

    if not names:
        return {}

    # Values share the AMF3 reference tables with each other.
    fields = {}
    reader = Amf3Reader(data[p:])
    for name in names:
        try:
            fields[name] = reader.read_object()
        except (EOFError, ValueError, IndexError, struct.error):
            break
    return fields
