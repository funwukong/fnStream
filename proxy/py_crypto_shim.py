#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""TVBox py 蜘蛛 Crypto/cryptography 纯标准库垫片。

快照池 py 源（如小苹果/大师兄/动漫共和国）在 Chaquopy 壳里靠
pycryptodome 做 AES 签名与解密；fnStream 包内无 Crypto 时蜘蛛
把 ModuleNotFoundError 吞掉、detailContent 回空 list，表面就是
「py 回源详情为空」。这里用纯 Python AES（128/192/256，
ECB/CBC/CFB/OFB/CTR）+ Padding/Hash/Random/Counter 垫片补齐
常用面，不引入二进制依赖（NAS 多架构、离线安装都不受影响）。
只在真实 Crypto/cryptography 不存在时安装，不遮蔽真库。
"""
from __future__ import annotations

import hashlib
import os
import sys
import types


# ---------------------------------------------------------------- AES 核
def _build_sboxes():
    exp = [0] * 256
    log = [0] * 256
    x = 1
    for i in range(255):
        exp[i] = x
        log[x] = i
        # x *= 3 in GF(2^8)
        x2 = ((x << 1) ^ 0x1B) & 0xFF if x & 0x80 else (x << 1) & 0xFF
        x = x2 ^ x
    sbox = [0] * 256
    inv = [0] * 256
    for i in range(256):
        v = 0 if i == 0 else exp[(255 - log[i]) % 255]
        s = v
        for _ in range(4):
            v = ((v << 1) | (v >> 7)) & 0xFF
            s ^= v
        sbox[i] = s ^ 0x63
        inv[sbox[i]] = i
    return bytes(sbox), bytes(inv)


_SBOX, _INV_SBOX = _build_sboxes()
_RCON = (0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80, 0x1B, 0x36,
         0x6C, 0xD8, 0xAB, 0x4D)


def _xtime(a: int) -> int:
    return ((a << 1) ^ 0x1B) & 0xFF if a & 0x80 else (a << 1) & 0xFF


def _gmul(a: int, b: int) -> int:
    out = 0
    while b:
        if b & 1:
            out ^= a
        a = _xtime(a)
        b >>= 1
    return out


class _AESCore:
    def __init__(self, key: bytes):
        if len(key) not in (16, 24, 32):
            raise ValueError("AES key must be 16/24/32 bytes")
        nk = len(key) // 4
        self.nr = nk + 6
        words = [list(key[i:i + 4]) for i in range(0, len(key), 4)]
        for i in range(nk, 4 * (self.nr + 1)):
            temp = list(words[i - 1])
            if i % nk == 0:
                temp = [_SBOX[temp[1]], _SBOX[temp[2]],
                        _SBOX[temp[3]], _SBOX[temp[0]]]
                temp[0] ^= _RCON[i // nk - 1]
            elif nk > 6 and i % nk == 4:
                temp = [_SBOX[b] for b in temp]
            words.append([words[i - nk][j] ^ temp[j] for j in range(4)])
        self._rk = [bytes(sum(words[i:i + 4], []))
                    for i in range(0, len(words), 4)]

    def encrypt_block(self, block: bytes) -> bytes:
        s = [b ^ k for b, k in zip(block, self._rk[0])]
        for rnd in range(1, self.nr):
            s = [_SBOX[b] for b in s]
            s = [s[r + 4 * ((c + r) % 4)]
                 for c in range(4) for r in range(4)]
            # 上式按列重排得到 index=r+4c 的新状态（列表顺序即列优先）
            out = [0] * 16
            for c in range(4):
                a, b, d, e = s[4 * c:4 * c + 4]
                t = a ^ b ^ d ^ e
                out[4 * c] = a ^ t ^ _xtime(a ^ b)
                out[4 * c + 1] = b ^ t ^ _xtime(b ^ d)
                out[4 * c + 2] = d ^ t ^ _xtime(d ^ e)
                out[4 * c + 3] = e ^ t ^ _xtime(e ^ a)
            s = [b ^ k for b, k in zip(out, self._rk[rnd])]
        s = [_SBOX[b] for b in s]
        s = [s[r + 4 * ((c + r) % 4)] for c in range(4) for r in range(4)]
        return bytes(b ^ k for b, k in zip(s, self._rk[self.nr]))

    def decrypt_block(self, block: bytes) -> bytes:
        s = [b ^ k for b, k in zip(block, self._rk[self.nr])]
        for rnd in range(self.nr - 1, 0, -1):
            s = [s[r + 4 * ((c - r) % 4)]
                 for c in range(4) for r in range(4)]
            s = [_INV_SBOX[b] for b in s]
            s = [b ^ k for b, k in zip(s, self._rk[rnd])]
            out = [0] * 16
            for c in range(4):
                a, b, d, e = s[4 * c:4 * c + 4]
                out[4 * c] = (_gmul(a, 14) ^ _gmul(b, 11)
                              ^ _gmul(d, 13) ^ _gmul(e, 9))
                out[4 * c + 1] = (_gmul(a, 9) ^ _gmul(b, 14)
                                  ^ _gmul(d, 11) ^ _gmul(e, 13))
                out[4 * c + 2] = (_gmul(a, 13) ^ _gmul(b, 9)
                                  ^ _gmul(d, 14) ^ _gmul(e, 11))
                out[4 * c + 3] = (_gmul(a, 11) ^ _gmul(b, 13)
                                  ^ _gmul(d, 9) ^ _gmul(e, 14))
            s = out
        s = [s[r + 4 * ((c - r) % 4)] for c in range(4) for r in range(4)]
        s = [_INV_SBOX[b] for b in s]
        return bytes(b ^ k for b, k in zip(s, self._rk[0]))


class _AESCipher:
    """pycryptodome Crypto.Cipher.AES 常用面。"""

    block_size = 16
    key_size = (16, 24, 32)
    MODE_ECB = 1
    MODE_CBC = 2
    MODE_CFB = 3
    MODE_OFB = 5
    MODE_CTR = 6

    def __init__(self, key, mode, iv=None, nonce=None,
                 initial_value=None, counter=None, segment_size=8):
        self._core = _AESCore(bytes(key))
        self._mode = int(mode)
        self.IV = bytes(iv) if iv is not None else None
        self._seg = max(1, int(segment_size) // 8)
        if self._mode in (self.MODE_CBC, self.MODE_CFB, self.MODE_OFB):
            if self.IV is None or len(self.IV) != 16:
                raise ValueError("IV must be 16 bytes")
            self._state = self.IV
        elif self._mode == self.MODE_CTR:
            if counter is not None:
                self._counter = counter
                self._ctr_value = None
            else:
                nonce_b = bytes(nonce or b"")
                if initial_value is None:
                    if len(nonce_b) >= 16:
                        raise ValueError("nonce too long for CTR")
                    self._ctr_value = int.from_bytes(
                        nonce_b + b"\x00" * (16 - len(nonce_b)), "big")
                    self._ctr_prefix = nonce_b
                    self._ctr_width = 16 - len(nonce_b)
                elif isinstance(initial_value, (bytes, bytearray)):
                    self._ctr_value = int.from_bytes(
                        nonce_b + bytes(initial_value), "big")
                    self._ctr_prefix = b""
                    self._ctr_width = 16
                else:
                    self._ctr_prefix = nonce_b
                    self._ctr_width = 16 - len(nonce_b)
                    self._ctr_value = int(initial_value)
                self._counter = None
            self._keystream = b""
        elif self._mode != self.MODE_ECB:
            raise ValueError(f"unsupported AES mode {mode}（垫片仅 "
                             "ECB/CBC/CFB/OFB/CTR）")

    @classmethod
    def new(cls, key, mode, *args, **kw):
        if args and "iv" not in kw:
            kw["iv"] = args[0]
        return cls(key, mode, **kw)

    def _next_ctr_block(self) -> bytes:
        if self._counter is not None:
            block = self._counter()
            if isinstance(block, int):
                block = block.to_bytes(16, "big")
            return self._core.encrypt_block(bytes(block).rjust(16, b"\0")[-16:])
        mask = (1 << (8 * self._ctr_width)) - 1
        value = self._ctr_value & mask
        self._ctr_value = (self._ctr_value + 1) & mask
        block = self._ctr_prefix + value.to_bytes(self._ctr_width, "big")
        return self._core.encrypt_block(block)

    def _crypt_stream(self, data: bytes, encrypt: bool) -> bytes:
        out = bytearray()
        if self._mode == self.MODE_CTR:
            buf = self._keystream
            for byte in data:
                if not buf:
                    buf = self._next_ctr_block()
                out.append(byte ^ buf[0])
                buf = buf[1:]
            self._keystream = buf
            return bytes(out)
        if self._mode == self.MODE_OFB:
            state = self._state
            buf = getattr(self, "_ofb_buf", b"")
            for byte in data:
                if not buf:
                    state = self._core.encrypt_block(state)
                    buf = state
                out.append(byte ^ buf[0])
                buf = buf[1:]
            self._state = state
            self._ofb_buf = buf
            return bytes(out)
        # CFB：segment_size 字节一段，encrypt/decrypt 状态推进不同
        state = self._state
        pos = 0
        while pos < len(data):
            chunk = data[pos:pos + self._seg]
            ks = self._core.encrypt_block(state)
            done = bytes(b ^ k for b, k in zip(chunk, ks))
            out += done
            feed = done if encrypt else chunk
            state = (state[len(feed):] + feed) if len(feed) < 16 \
                else feed[-16:]
            pos += len(chunk)
        self._state = state
        return bytes(out)

    def encrypt(self, data):
        data = bytes(data)
        if self._mode == self.MODE_ECB:
            if len(data) % 16:
                raise ValueError("data length must be multiple of 16")
            return b"".join(self._core.encrypt_block(data[i:i + 16])
                            for i in range(0, len(data), 16))
        if self._mode == self.MODE_CBC:
            if len(data) % 16:
                raise ValueError("data length must be multiple of 16")
            out = bytearray()
            prev = self._state
            for i in range(0, len(data), 16):
                block = bytes(b ^ p for b, p in
                              zip(data[i:i + 16], prev))
                prev = self._core.encrypt_block(block)
                out += prev
            self._state = prev
            return bytes(out)
        return self._crypt_stream(data, True)

    def decrypt(self, data):
        data = bytes(data)
        if self._mode == self.MODE_ECB:
            if len(data) % 16:
                raise ValueError("data length must be multiple of 16")
            return b"".join(self._core.decrypt_block(data[i:i + 16])
                            for i in range(0, len(data), 16))
        if self._mode == self.MODE_CBC:
            if len(data) % 16:
                raise ValueError("data length must be multiple of 16")
            out = bytearray()
            prev = self._state
            for i in range(0, len(data), 16):
                block = data[i:i + 16]
                dec = self._core.decrypt_block(block)
                out += bytes(b ^ p for b, p in zip(dec, prev))
                prev = block
            self._state = prev
            return bytes(out)
        return self._crypt_stream(data, False)


def _pad(data, block_size, style="pkcs7"):
    data = bytes(data)
    pad_len = block_size - (len(data) % block_size)
    if style == "pkcs7":
        return data + bytes([pad_len]) * pad_len
    if style == "iso7816":
        return data + b"\x80" + b"\x00" * (pad_len - 1)
    if style == "x923":
        return data + b"\x00" * (pad_len - 1) + bytes([pad_len])
    raise ValueError(f"unsupported padding style {style}")


def _unpad(data, block_size, style="pkcs7"):
    data = bytes(data)
    if not data or len(data) % block_size:
        raise ValueError("data length must be multiple of block size")
    if style == "pkcs7":
        pad_len = data[-1]
        if pad_len < 1 or pad_len > block_size \
                or data[-pad_len:] != bytes([pad_len]) * pad_len:
            raise ValueError("incorrect padding")
        return data[:-pad_len]
    if style == "iso7816":
        stripped = data.rstrip(b"\x00")
        if not stripped.endswith(b"\x80"):
            raise ValueError("incorrect padding")
        return stripped[:-1]
    if style == "x923":
        pad_len = data[-1]
        if pad_len < 1 or pad_len > block_size \
                or data[-pad_len:-1] != b"\x00" * (pad_len - 1):
            raise ValueError("incorrect padding")
        return data[:-pad_len]
    raise ValueError(f"unsupported padding style {style}")


def _hash_class(name: str):
    algo = name.lower().replace("-", "")

    class _Hash:
        digest_size = hashlib.new(algo).digest_size
        block_size = hashlib.new(algo).block_size

        def __init__(self, data=b""):
            self._h = hashlib.new(algo, bytes(data or b""))

        def update(self, data):
            self._h.update(bytes(data))
            return self

        def digest(self):
            return self._h.copy().digest()

        def hexdigest(self):
            return self._h.copy().hexdigest()

        def copy(self):
            other = _Hash()
            other._h = self._h.copy()
            return other

    _Hash.new = classmethod(lambda cls, data=b"": cls(data))
    return _Hash


def _counter_new(nbits, prefix=b"", suffix=b"", initial_value=0,
                 little_endian=False, **_kw):
    state = {"value": int(initial_value)}
    width = max(1, (int(nbits) + 7) // 8)

    def counter():
        value = state["value"]
        state["value"] += 1
        return bytes(prefix) + value.to_bytes(
            width, "little" if little_endian else "big") + bytes(suffix)

    return counter


def _module(name: str) -> types.ModuleType:
    mod = types.ModuleType(name)
    sys.modules[name] = mod
    return mod


def install_crypto_shims() -> None:
    """真实库缺失时装 Crypto + cryptography 常用垫片。"""
    import importlib.util
    if importlib.util.find_spec("Crypto") is None:
        crypto = _module("Crypto")
        cipher = _module("Crypto.Cipher")
        cipher.AES = _AESCipher
        util = _module("Crypto.Util")
        padding = _module("Crypto.Util.Padding")
        padding.pad = _pad
        padding.unpad = _unpad
        counter = _module("Crypto.Util.Counter")
        counter.new = _counter_new
        util.Padding = padding
        util.Counter = counter
        hash_mod = _module("Crypto.Hash")
        for name in ("MD5", "SHA1", "SHA224", "SHA256", "SHA384",
                     "SHA512"):
            cls = _hash_class(name)
            setattr(hash_mod, name, cls)
            sub = _module(f"Crypto.Hash.{name}")
            sub.new = cls.new
            sub.digest_size = cls.digest_size
        random_mod = _module("Crypto.Random")
        random_mod.get_random_bytes = os.urandom
        crypto.Cipher = cipher
        crypto.Util = util
        crypto.Hash = hash_mod
        crypto.Random = random_mod
    if importlib.util.find_spec("cryptography") is None:
        _install_cryptography_shim()


def _install_cryptography_shim() -> None:
    """cryptography.hazmat 常用面：AES Cipher + PKCS7 + hashes。"""
    root = _module("cryptography")
    hazmat = _module("cryptography.hazmat")
    prim = _module("cryptography.hazmat.primitives")
    ciphers = _module("cryptography.hazmat.primitives.ciphers")
    padding_mod = _module("cryptography.hazmat.primitives.padding")
    hashes_mod = _module("cryptography.hazmat.primitives.hashes")

    class _AlgAES:
        def __init__(self, key):
            self.key = bytes(key)
            self.key_size = len(self.key) * 8
            self.block_size = 128

    class _Mode:
        def __init__(self, name, iv=None, nonce=None):
            self.name = name
            self.initialization_vector = iv
            self.nonce = nonce

    class _Modes:
        @staticmethod
        def ECB():
            return _Mode("ECB")

        @staticmethod
        def CBC(iv):
            return _Mode("CBC", iv=bytes(iv))

        @staticmethod
        def CFB(iv):
            return _Mode("CFB", iv=bytes(iv))

        @staticmethod
        def CFB8(iv):
            return _Mode("CFB8", iv=bytes(iv))

        @staticmethod
        def OFB(iv):
            return _Mode("OFB", iv=bytes(iv))

        @staticmethod
        def CTR(nonce):
            return _Mode("CTR", nonce=bytes(nonce))

    class _Cipher:
        def __init__(self, algorithm, mode, backend=None):
            self._alg = algorithm
            self._mode = mode

        def _make(self):
            mode_map = {"ECB": _AESCipher.MODE_ECB,
                        "CBC": _AESCipher.MODE_CBC,
                        "CFB": _AESCipher.MODE_CFB,
                        "CFB8": _AESCipher.MODE_CFB,
                        "OFB": _AESCipher.MODE_OFB,
                        "CTR": _AESCipher.MODE_CTR}
            kw = {}
            if self._mode.name in ("CBC", "CFB", "CFB8", "OFB"):
                kw["iv"] = self._mode.initialization_vector
            if self._mode.name == "CFB":
                kw["segment_size"] = 128
            if self._mode.name == "CTR":
                kw["nonce"] = b""
                kw["initial_value"] = self._mode.nonce
            return _AESCipher(self._alg.key,
                              mode_map[self._mode.name], **kw)

        def encryptor(self):
            cipher = self._make()

            class _Enc:
                def update(self, data):
                    return cipher.encrypt(data)

                def finalize(self):
                    return b""
            return _Enc()

        def decryptor(self):
            cipher = self._make()

            class _Dec:
                def update(self, data):
                    return cipher.decrypt(data)

                def finalize(self):
                    return b""
            return _Dec()

    algorithms = types.SimpleNamespace(AES=_AlgAES)
    ciphers.Cipher = _Cipher
    ciphers.algorithms = algorithms
    ciphers.modes = _Modes

    class _PKCS7:
        def __init__(self, block_bits):
            self._block = int(block_bits) // 8

        def padder(self):
            block = self._block
            buf = bytearray()

            class _Padder:
                def update(self, data):
                    buf.extend(bytes(data))
                    return b""

                def finalize(self):
                    return _pad(bytes(buf), block)
            return _Padder()

        def unpadder(self):
            block = self._block
            buf = bytearray()

            class _Unpadder:
                def update(self, data):
                    buf.extend(bytes(data))
                    return b""

                def finalize(self):
                    return _unpad(bytes(buf), block)
            return _Unpadder()

    padding_mod.PKCS7 = _PKCS7
    for name in ("MD5", "SHA1", "SHA224", "SHA256", "SHA384", "SHA512"):
        cls = _hash_class(name)
        setattr(hashes_mod, name, cls)
    prim.ciphers = ciphers
    prim.padding = padding_mod
    prim.hashes = hashes_mod
    hazmat.primitives = prim
    root.hazmat = hazmat
