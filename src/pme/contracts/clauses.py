"""Versioned clause join key shared by amendments and matching.

`clause_hash` is the stable join key a human-verified match hangs on and a market version
carries. The normalization recipe is fixed here so an intentional change bumps
`CLAUSE_HASH_VERSION` and an accidental one shows up as a hash difference.
"""

import hashlib
import unicodedata

CLAUSE_HASH_VERSION = "v1"


def clause_normalizer(text: str) -> str:
    """Reduce clause text to one canonical form: NFKC, casefold, then collapse and strip."""
    return " ".join(unicodedata.normalize("NFKC", text).casefold().split())


def clause_hash(text: str) -> str:
    """Return the versioned sha256 of normalized clause text, the join key for amendments."""
    payload = (CLAUSE_HASH_VERSION + "\x00" + clause_normalizer(text)).encode("utf-8")
    return f"{CLAUSE_HASH_VERSION}:{hashlib.sha256(payload).hexdigest()}"
