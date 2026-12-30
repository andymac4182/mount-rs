"""Disposable TLS, signed workload tokens and catalog grants for hosting tests.

Use a new subdirectory of a private temporary directory. All signers stay
inside that directory. The server pins the JWKS to the test issuer, so there
is no discovery server or network dependency. Discard the directory after
stopping the clients and servers.
"""

import base64
import hashlib
import json
import os
from pathlib import Path
import secrets
import ssl
import subprocess
import time


_EXTENSIONS = b"""
[req]
distinguished_name = dn
[dn]
[ca]
basicConstraints = critical,CA:TRUE,pathlen:0
keyUsage = critical,keyCertSign,cRLSign
subjectKeyIdentifier = hash
[leaf]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature
extendedKeyUsage = serverAuth,clientAuth
subjectAltName = DNS:localhost,IP:127.0.0.1,IP:::1
authorityKeyIdentifier = keyid
"""


def _urlsafe(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _json(data):
    return json.dumps(data, separators=(",", ":")).encode("utf-8")


class Identity:
    """One test deployment. Use localhost for TLS and one label per node."""

    issuer = "https://branch-hosting.example.invalid"
    audience = "mount-rs-hosting"

    def __init__(self, root: Path):
        root.mkdir(mode=0o700)
        self.root = root.resolve(strict=True)
        self._leaves = {}
        self._disks = {}
        self._cluster = "hosting-" + secrets.token_hex(8)
        self._write("tls.cnf", _EXTENSIONS)
        self._key("ca.key")
        self.ca = self._write("ca.pem", self._openssl(
            "req", "-x509", "-new", "-sha256", "-days", "1", "-key", "ca.key",
            "-config", "tls.cnf", "-extensions", "ca", "-subj", "/CN=Test CA",
        ))
        self._write("issuer.key", self._openssl("genrsa", "-f4", "2048"))
        modulus = self._openssl("rsa", "-in", "issuer.key", "-modulus", "-noout")
        # genrsa -f4 selects RSA_F4 (65537).
        n = bytes.fromhex(modulus.decode("ascii").split("=", 1)[1])
        self._kid = secrets.token_hex(12)
        self.jwks = self._write("jwks.json", _json({"keys": [{
            "kty": "RSA", "alg": "RS256", "kid": self._kid, "use": "sig",
            "n": _urlsafe(n), "e": _urlsafe((65537).to_bytes(3, "big")),
        }]}))

    def _write(self, name, data):
        path = self.root / name
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as f:
            f.write(data)
        return str(path)

    def _openssl(self, *args, data=b""):
        return subprocess.run(
            ["openssl", *args], cwd=self.root, input=data, capture_output=True,
            env={**os.environ, "RANDFILE": str(self.root / ".rnd")},
            check=True, timeout=30,
        ).stdout

    def _key(self, name):
        # LibreSSL otherwise emits explicit parameters rejected by TLS 1.3.
        return self._write(name, self._openssl(
            "genpkey", "-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:prime256v1",
            "-pkeyopt", "ec_param_enc:named_curve",
        ))

    def _leaf(self, role, node):
        # Mint a separate cache identity even when the same process serves files.
        if (role, node) not in self._leaves:
            serial = str(len(self._leaves) + 1)
            name = f"{role}-{serial}"
            key = self._key(name + ".key")
            request = self._openssl(
                "req", "-new", "-key", key, "-config", "tls.cnf", "-subj", f"/CN={name}",
            )
            pem = self._openssl(
                "x509", "-req", "-CA", "ca.pem", "-CAkey", "ca.key", "-days", "1",
                "-sha256", "-set_serial", serial, "-extfile", "tls.cnf",
                "-extensions", "leaf", data=request,
            )
            certificate = self._write(name + ".pem", pem)
            pin = hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem.decode("ascii"))).hexdigest()
            self._leaves[role, node] = ({"certificate": certificate, "private_key": key}, pin)
        return self._leaves[role, node]

    def server(self, node: str) -> dict:
        """Return the TLS fields for serve-remote."""
        return dict(self._leaf("server", node)[0])

    def credentials(self, subject: str, *, lifetime=6 * 3600) -> dict:
        """Issue a new file credential. Neither argv nor JSON contains the token."""
        now = int(time.time())
        nonce = secrets.token_hex(16)
        header = _urlsafe(_json({"alg": "RS256", "kid": self._kid, "typ": "JWT"}))
        body = _urlsafe(_json({
            "iss": self.issuer, "aud": self.audience, "sub": subject,
            "iat": now, "exp": now + lifetime, "jti": nonce,
        }))
        message = f"{header}.{body}".encode("ascii")
        signature = self._openssl("dgst", "-sha256", "-sign", "issuer.key", data=message)
        token = message + b"." + _urlsafe(signature).encode("ascii")
        return {"file": self._write(nonce + ".jwt", token)}

    def catalog(self, drivers: dict, grants: dict, partition="hosting") -> dict:
        """Build the document for catalog-apply from raw drivers and subject grants."""
        return {
            "revision": 0,
            "partitions": {partition: {"drives": {
                drive: {"driver": driver} for drive, driver in drivers.items()
            }}},
            "issuer_policies": {"test": {
                "issuer": self.issuer, "audiences": [self.audience], "algorithms": ["RS256"],
            }},
            "grants": {
                f"grant-{i}": {
                    "partition_id": partition, "policy_id": "test",
                    "claim_conditions": {"/sub": subject}, "drives": permissions,
                }
                for i, (subject, permissions) in enumerate(grants.items())
            },
        }

    def cache(self, node: str, peers: dict, partition="hosting") -> dict:
        """Each node receives the same map of node names to UDP socket addresses."""
        if node not in self._disks:
            directory = self.root / f"disk-{len(self._disks)}"
            directory.mkdir(mode=0o700)
            self._disks[node] = str(directory)
        mib = 1024 * 1024
        return {
            "node_id": node, "cluster": self._cluster,
            "peer_listen": peers[node], "discovery": "peer-query",
            "disk_path": self._disks[node], "ram_bytes": 32 * mib, "disk_bytes": 128 * mib,
            "max_entries": 32768, "max_blob_bytes": 4 * mib,
            "ca_certificate": self.ca, **self._leaf("cache", node)[0],
            "peers": [
                {
                    "id": name, "address": address, "server_name": "localhost",
                    "certificate_sha256": self._leaf("cache", name)[1],
                    "partitions": [partition],
                }
                for name, address in peers.items() if name != node
            ],
        }
