import json
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path


class BattleReceiveTraceTests(unittest.TestCase):
    def test_background_writer_flushes_filtered_records_on_process_exit(self):
        program = textwrap.dedent("""\
            import sys
            import threading
            from pathlib import Path
            from src.network.context import MessageRouter, configure_battle_receive_logging

            configure_battle_receive_logging(
                Path(sys.argv[1]), record_filter=lambda record: {**record, "param": None},
            )
            original_open = Path.open

            def open_in_writer(path, mode="r", **kwargs):
                if mode == "a":
                    assert threading.current_thread() is not threading.main_thread()
                return original_open(path, mode, **kwargs)

            Path.open = open_in_writer
            router = MessageRouter(None)
            for sequence in range(32):
                router.publish({"_cmd": str(2400 + sequence), "sid": "sensitive"})
            router.publish({"_cmd": "unrelated"})
        """)
        with tempfile.TemporaryDirectory() as directory:
            subprocess.run([sys.executable, "-c", program, directory], check=True, timeout=15)
            path, = Path(directory).glob("aola-recv-*.jsonl")
            records = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual([record["cmd"] for record in records], [str(2400 + i) for i in range(32)])
        self.assertTrue(all(record["param"] is None for record in records))
