"""Closed dead-letter reasons shared by the normalizer and the store schema.

The store schema renders `DeadLetterReason` into a CHECK constraint and `pme.store` sits below
`pme.normalize`, so the enum lives here in the bottom layer both sides may import.
"""

from enum import StrEnum


class DeadLetterReason(StrEnum):
    PAGE_NOT_DECODABLE = "PAGE_NOT_DECODABLE"
    MISSING_REQUIRED_FIELD = "MISSING_REQUIRED_FIELD"
    WRONG_FIELD_TYPE = "WRONG_FIELD_TYPE"
    UNSUPPORTED_MARKET_TYPE = "UNSUPPORTED_MARKET_TYPE"
    UNKNOWN_TICK = "UNKNOWN_TICK"
    UNKNOWN_STATUS = "UNKNOWN_STATUS"
    INVALID_CLAIM = "INVALID_CLAIM"
    IDENTITY_UNRESOLVED = "IDENTITY_UNRESOLVED"
