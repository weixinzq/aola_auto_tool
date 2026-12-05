import math
import unittest
from unittest.mock import patch

from src.config import Amf3Type
from src.protocol.amf3 import Amf3Reader, Amf3Writer
from src.protocol.encrypt import encrypt_byte_array, outer_xor_encrypt
from src.protocol.msgseq import InnerSeq, MsgSeq

try:
    from src.protocol import _amf3_native
except ImportError:
    _amf3_native = None


def encode(value):
    writer = Amf3Writer()
    writer.write_object(value)
    return writer.to_bytes()


class Amf3Tests(unittest.TestCase):
    def test_round_trip_and_wire_type_at_u29_boundaries(self):
        for value in (-2**28, -1, 0, 127, 128, 16383, 16384, 2**21 - 1, 2**21, 2**28 - 1):
            with self.subTest(value=value):
                payload = encode(value)
                self.assertEqual(payload[0], Amf3Type.kIntegerType)
                decoded = Amf3Reader(payload).read_object()
                self.assertIs(type(decoded), int)
                self.assertEqual(decoded, value)
        for value in (-2**28 - 1, 2**28):
            with self.subTest(value=value):
                payload = encode(value)
                self.assertEqual(payload[0], Amf3Type.kDoubleType)
                decoded = Amf3Reader(payload).read_object()
                self.assertIs(type(decoded), float)
                self.assertEqual(decoded, value)

    def test_scalar_container_and_reference_round_trips(self):
        for value in (None, False, True, -0.0, 1.25, "", "亚比🐾", b"", b"\x00\xff", [], {}):
            with self.subTest(value=value):
                decoded = Amf3Reader(encode(value)).read_object()
                self.assertIs(type(decoded), type(value))
                self.assertEqual(decoded, value)
        self.assertEqual(math.copysign(1, Amf3Reader(encode(-0.0)).read_object()), -1)
        self.assertTrue(math.isnan(Amf3Reader(encode(float("nan"))).read_object()))
        shared = {"label": "重复", "values": [1, 2]}
        result = Amf3Reader(encode([shared, shared, "重复"])).read_object()
        self.assertEqual(result, [shared, shared, "重复"])
        self.assertIs(result[0], result[1])
        with self.assertRaises(EOFError):
            Amf3Reader(b"").read_object()

    @unittest.skipIf(_amf3_native is None, "optional AMF3 extension unavailable")
    def test_native_and_python_decoders_agree(self):
        shared = [b"\x00\xff", -2**28, 2**28 - 1, 2**28, None, "", True, False, "亚比", 1.5]
        examples = [shared, {}, b"", {"left": shared, "right": shared, "name": "亚比"}]
        for value in examples:
            with self.subTest(value=value):
                payload = encode(value)
                python_output = Amf3Reader(payload).read_object()
                native_output = _amf3_native.decode(payload)
                self.assertEqual(native_output, python_output)
                self.assertIs(type(native_output), type(python_output))
                if isinstance(value, dict) and "left" in value:
                    self.assertIs(native_output["left"], native_output["right"])


class EncryptionAndSequenceTests(unittest.TestCase):
    def test_inner_and_outer_encryption_round_trip(self):
        sequence = 0x1234567C
        vector = bytearray(range(9))
        self.assertEqual(encrypt_byte_array(sequence, vector), bytes.fromhex("88 22 12 64 16 60 8c 26 1a"))
        for length in (0, 1, 4, 7, 8, 9, 31):
            with self.subTest(length=length):
                value = bytes(range(length))
                inner = encrypt_byte_array(sequence, bytearray(value))
                # Remove the permuted XOR mask, then apply the same swaps again with a zero mask.
                mask = encrypt_byte_array(sequence, bytearray(length))
                clear = encrypt_byte_array(0, bytearray(a ^ b for a, b in zip(inner, mask, strict=True)))
                self.assertEqual(clear, value)
                outer = outer_xor_encrypt(inner, sequence)
                self.assertEqual(outer_xor_encrypt(outer, sequence), inner)
                self.assertEqual(outer_xor_encrypt(value, 0), value)

    def test_outer_sequence_first_value_signed_remainder_and_wrap(self):
        seq = MsgSeq()
        self.assertEqual(seq.next(0, 0), 79)
        self.assertEqual(seq.next(0, 0), 0)
        self.assertEqual(seq.next(1, -992), 6)
        wrap_time, remainder = divmod(2**31 - 1, 7)
        self.assertEqual(seq.next(wrap_time, remainder - 1), 2**31 - 2)
        self.assertEqual(seq.next(wrap_time, remainder), (2**31 - 1) % 1047483647 + 911)

    def test_inner_sequence_independent_extensions_and_signed_saturation(self):
        seq = InnerSeq()
        with patch.object(seq, "_rand", return_value=0):
            self.assertEqual(seq.get_message_sequence(1, 0), 18 << 2)
            self.assertEqual(seq.get_message_sequence(1, 0), 36 << 2)
            self.assertEqual(seq.get_message_sequence(2, 0), 18 << 2)
            self.assertEqual(seq.get_my_next_seq(0x1FFFFFFC, 0), 204 << 2)
        with patch.object(seq, "_rand", side_effect=(0x4000, 0, 3)):
            self.assertEqual(seq.get_my_next_seq(0, 0), -(2**31) + (18 << 2) + 3)
