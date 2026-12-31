# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Pack the current network-77 lab records with a disposable test signer."""

import base64
import hashlib
import io
from pathlib import Path
import subprocess
import tempfile
import time
import zipfile

from lab import HOPS, STATE


def records():
    archive = io.BytesIO()
    seen = set()
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED, allowZip64=False) as output:
        for peer in (*HOPS, "i2pd", "java"):
            with (STATE / f"{peer}.dat").open("rb") as stream:
                info = stream.read(3073)
            end = 387 + int.from_bytes(info[385:387], "big")
            if not end + 64 < len(info) <= 3072 or len(seen) >= 400:
                raise ValueError(f"invalid lab record size or count at {peer}")
            if not all(field in info[end:-64] for field in (b"NTCP2", b"netId=\x0277;")):
                raise ValueError(f"expected a network-77 lab router at {peer}")
            identity = hashlib.sha256(info[:end]).digest()
            if identity in seen:
                raise ValueError(f"duplicate lab identity at {peer}")
            seen.add(identity)
            name = base64.b64encode(identity, altchars=b"-~").decode("ascii")
            output.writestr(f"routerInfo-{name}.dat", info)
    return archive.getvalue()


def reseed(archive):
    version = str(int(time.time())).encode("ascii").ljust(16, b"\0")
    signer = b"fixture.lab"
    header = bytearray(40)
    header[:6] = b"I2Psu3"
    header[8:10] = (6).to_bytes(2, "big")
    header[10:12] = (512).to_bytes(2, "big")
    header[13] = len(version)
    header[15] = len(signer)
    header[16:24] = len(archive).to_bytes(8, "big")
    header[27] = 3
    signed = bytes(header) + version + signer + archive
    if len(signed) + 512 > 512 * 1024:
        raise ValueError("lab reseed exceeds the SU3 limit")

    with tempfile.TemporaryDirectory() as temp:
        key = Path(temp) / "test.pem"
        subprocess.run(["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt",
                        "rsa_keygen_bits:4096", "-out", key], check=True, capture_output=True)
        public = subprocess.check_output(["openssl", "rsa", "-in", key, "-noout", "-modulus"])
        modulus = bytes.fromhex(public.decode("ascii").split("=", 1)[1])
        # SU3 type 6 applies PKCS#1 v1.5 to the raw digest without DigestInfo.
        signature = subprocess.check_output(
            ["openssl", "pkeyutl", "-sign", "-inkey", key, "-pkeyopt", "rsa_padding_mode:pkcs1"],
            input=hashlib.sha512(signed).digest(),
        )
    if len(signature) != 512 or len(modulus) != 512:
        raise ValueError("invalid test signer size")
    return signed + signature, modulus


if __name__ == "__main__":
    data, public_key = reseed(records())
    (STATE / "lab.su3").write_bytes(data)
    (STATE / "lab.modulus").write_bytes(public_key)
