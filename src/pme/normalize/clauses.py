"""Clause text extraction and hashing for normalized market versions."""

from pme.contracts import MarketVersion, clause_hash


def clause_text(version: MarketVersion) -> str:
    """Return the rules text with the secondary clause appended when present."""
    parts = (version.rules_primary, version.rules_secondary)
    return "\n".join(part for part in parts if part)


def clause_hash_for(version: MarketVersion) -> str:
    """Return the versioned clause hash of this market version's rules text."""
    return clause_hash(clause_text(version))
