"""Platform-backed encryption for passwords stored in the service database."""
from __future__ import annotations

import base64
import ctypes
import os
from ctypes import wintypes
from pathlib import Path
from tempfile import NamedTemporaryFile


_PREFIX = "enc:v1:"


class _DataBlob(ctypes.Structure):
    _fields_ = [("size", wintypes.DWORD), ("data", ctypes.c_void_p)]


def _dpapi(data: bytes, *, protect: bool) -> bytes:
    crypt32 = ctypes.WinDLL("crypt32", use_last_error=True)
    local_free = ctypes.WinDLL("kernel32").LocalFree
    local_free.argtypes = [ctypes.c_void_p]
    local_free.restype = ctypes.c_void_p
    transform = crypt32.CryptProtectData if protect else crypt32.CryptUnprotectData
    transform.argtypes = [
        ctypes.POINTER(_DataBlob), ctypes.c_void_p, ctypes.POINTER(_DataBlob),
        ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(_DataBlob),
    ]
    transform.restype = wintypes.BOOL
    buffer = ctypes.create_string_buffer(data)
    source = _DataBlob(len(data), ctypes.addressof(buffer))
    target = _DataBlob()
    prohibit_ui = 1  # CRYPTPROTECT_UI_FORBIDDEN, with current-user scope.
    if not transform(ctypes.byref(source), None, None, None, None, prohibit_ui, ctypes.byref(target)):
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        return ctypes.string_at(target.data, target.size)
    finally:
        local_free(target.data)


class SecretBox:
    def __init__(self, data_dir: Path):
        self._key_path = data_dir / "credentials.key"
        self._cipher = None

    def _fernet(self, *, create: bool):
        from cryptography.fernet import Fernet

        if self._cipher is None:
            if create and not self._key_path.exists():
                # Publish the complete key atomically so concurrent starts use the same key.
                with NamedTemporaryFile(dir=self._key_path.parent, prefix=".credentials-", delete=False) as pending:
                    temp_key = Path(pending.name)
                    try:
                        os.fchmod(pending.fileno(), 0o600)
                        pending.write(Fernet.generate_key())
                        pending.flush()
                        os.fsync(pending.fileno())
                        pending.close()
                        try:
                            os.link(temp_key, self._key_path)
                        except FileExistsError:
                            pass
                    finally:
                        temp_key.unlink()
            if self._key_path.stat().st_mode & 0o077:
                raise PermissionError("The service credentials key must have mode 0600")
            self._cipher = Fernet(self._key_path.read_bytes())
        return self._cipher

    def encrypt(self, password: str) -> str:
        data = password.encode("utf-8")
        if os.name == "nt":
            encrypted = base64.b64encode(_dpapi(data, protect=True))
        else:
            encrypted = self._fernet(create=True).encrypt(data)
        return _PREFIX + encrypted.decode("ascii")

    def decrypt(self, password: str) -> str:
        if not password.startswith(_PREFIX):
            return password
        encrypted = password.removeprefix(_PREFIX).encode("ascii")
        if os.name == "nt":
            return _dpapi(base64.b64decode(encrypted, validate=True), protect=False).decode("utf-8")
        return self._fernet(create=False).decrypt(encrypted).decode("utf-8")
