import os
import stat
import tempfile
import unittest
from pathlib import Path

from src.service.secrets import SecretBox
from src.service.store import Store, accounts


class SecretStoreTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.store = Store(self.directory)
        self.addCleanup(self.store.close)

    def stored_password(self, account_id):
        with self.store.engine.connect() as connection:
            config = connection.execute(
                accounts.select().with_only_columns(accounts.c.config).where(accounts.c.account_id == account_id)
            ).scalar_one()
        return config["password"]

    def test_new_passwords_are_ciphertext_and_reopen_with_the_same_credentials(self):
        password = "enc:v1:新账号密码"
        row = self.store.create_account({"label": "test", "password": password})
        account_id = row["account_id"]
        stored = self.stored_password(account_id)
        self.assertTrue(stored.startswith("enc:v1:"))
        self.assertNotEqual(stored, password)
        self.assertNotIn("password", row)

        reopened = Store(self.directory)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.get_account(account_id, private=True)["password"], password)
        self.assertNotIn("password", reopened.get_account(account_id))
        self.assertNotIn(password, reopened.redact_log(password))
        reopened.update_account(account_id, {"label": "test", "password": "changed-password"})
        self.assertNotIn("changed-password", self.stored_password(account_id))
        self.assertEqual(reopened.get_account(account_id, private=True)["password"], "changed-password")

    def test_legacy_plaintext_is_read_then_encrypted_on_update(self):
        config = {"label": "legacy", "password": "old-plaintext"}
        with self.store.engine.begin() as connection:
            connection.execute(accounts.insert().values(account_id="legacy", config=config))
        reopened = Store(self.directory)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.get_account("legacy", private=True)["password"], "old-plaintext")
        self.assertEqual(self.stored_password("legacy"), "old-plaintext")

        reopened.update_account("legacy", {**config, "label": "renamed"})
        self.assertTrue(self.stored_password("legacy").startswith("enc:v1:"))
        self.assertEqual(reopened.get_account("legacy", private=True)["password"], "old-plaintext")

    @unittest.skipIf(os.name == "nt", "Windows uses DPAPI instead of a local key file")
    def test_non_windows_key_mode_and_missing_key(self):
        box = SecretBox(self.directory)
        encrypted = box.encrypt("example")
        key_path = self.directory / "credentials.key"
        self.assertEqual(stat.S_IMODE(key_path.stat().st_mode), 0o600)
        self.assertEqual(SecretBox(self.directory).decrypt(encrypted), "example")
        key_path.unlink()
        with self.assertRaises(FileNotFoundError):
            SecretBox(self.directory).decrypt(encrypted)
        self.assertFalse(key_path.exists())
