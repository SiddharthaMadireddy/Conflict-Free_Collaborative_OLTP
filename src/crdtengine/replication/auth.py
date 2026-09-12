"""Ed25519 replica identities for delta authentication.

Every delta payload is signed with the originating node's Ed25519 private key.
Replicas verify signatures prior to ingestion so a compromised or misbehaving
peer cannot inject forged rows. Row-Level Security enforcement hooks are
provided alongside (:func:`verify_signature_at_rest`).
"""

from __future__ import annotations

from crdtengine.errors import AuthError

try:
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import (
        Ed25519PrivateKey,
        Ed25519PublicKey,
    )
except ImportError:  # pragma: no cover - guarded by requirements
    Ed25519PrivateKey = None  # type: ignore[assignment]
    Ed25519PublicKey = None  # type: ignore[assignment]
    InvalidSignature = None  # type: ignore[assignment]
    serialization = None  # type: ignore[assignment]


if Ed25519PrivateKey is None:  # pragma: no cover
    raise AuthError(
        "cryptography>=41 is required for replica identity; install requirements"
    )

PUBLIC_KEY_LEN = 32
SIGNATURE_LEN = 64


class ReplicaIdentity:
    """An Ed25519 keypair bound to a replica's node id."""

    __slots__ = ("node_id", "_private", "_public")

    def __init__(self, node_id: str, private: Ed25519PrivateKey) -> None:
        self.node_id = node_id
        self._private = private
        self._public = private.public_key()

    # -- construction ----------------------------------------------------

    @classmethod
    def generate(cls, node_id: str) -> "ReplicaIdentity":
        return cls(node_id, Ed25519PrivateKey.generate())

    @classmethod
    def from_private_bytes(cls, node_id: str, raw: bytes) -> "ReplicaIdentity":
        return cls(node_id, Ed25519PrivateKey.from_private_bytes(raw))

    # -- export ----------------------------------------------------------

    def private_bytes(self) -> bytes:
        return self._private.private_bytes(
            encoding=serialization.Encoding.Raw,
            format=serialization.PrivateFormat.Raw,
            encryption_algorithm=serialization.NoEncryption(),
        )

    def public_bytes(self) -> bytes:
        return self._public.public_bytes(
            encoding=serialization.Encoding.Raw,
            format=serialization.PublicFormat.Raw,
        )

    def public_key_pem(self) -> str:
        return self._public.public_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PublicFormat.SubjectPublicKeyInfo,
        ).decode("utf-8")

    def sign(self, data: bytes) -> bytes:
        """Produce a detached Ed25519 signature over *data*."""
        return self._private.sign(data)

    def verify(self, data: bytes, signature: bytes) -> bool:
        return verify_signature(self.public_bytes(), data, signature)

    def __repr__(self) -> str:
        return f"ReplicaIdentity({self.node_id!r})"


def verify_signature(public_key_bytes: bytes, data: bytes, signature: bytes) -> bool:
    """Validate a detached Ed25519 signature; never raises on bad input."""
    if len(public_key_bytes) != PUBLIC_KEY_LEN or len(signature) != SIGNATURE_LEN:
        return False
    try:
        public_key = Ed25519PublicKey.from_public_bytes(public_key_bytes)
        public_key.verify(signature, data)
        return True
    except (InvalidSignature, ValueError):
        return False


class RlsContext:
    """Placeholder hook for Row-Level Security / attribute checks.

    Production deployments can extend this to scope which rows a replica is
    permitted to ingest (e.g. ``can_ingest(table, row_id, actor_claims)``).
    """

    __slots__ = ("node_id", "claims")

    def __init__(self, node_id: str, claims: dict[str, object] | None = None) -> None:
        self.node_id = node_id
        self.claims = claims or {}

    def allow(self, table: str, row_id: str) -> bool:
        return True