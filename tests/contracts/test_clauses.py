"""Phase 10 task 1: the clause join key, pinned against the stated recipe.

The recipe under test is D7 of the Phase 10 plan: NFKC, casefold, collapse every whitespace
run to one space, strip, in that order; `clause_hash` is
`v1:<sha256(version + "\\x00" + normalized)>`.

Every pinned hash below was computed from that recipe in a scratch interpreter with
`hashlib.sha256` over the literal byte string, never by calling the implementation.
Unicode input is written as escapes so the source stays ASCII.
"""

import hashlib
import re

import pytest
from hypothesis import given
from hypothesis import settings as hyp_settings
from hypothesis import strategies as st

import pme.contracts as contracts
from pme.contracts import CLAUSE_HASH_VERSION, clause_hash, clause_normalizer

# sha256(b"v1\x00hello world")
PINNED_HELLO = "v1:07f8851a1f45e8caac346a0fa7645d7a4cf0a9c02a83d8460a0a0f3bd76ee9b8"
# sha256(b"v1\x00")
PINNED_EMPTY = "v1:74da98fdf740b7cab5755d06f605ad657f4d85e00cb0d0af63641478463aae27"
# sha256("v1\x00caf\u00e9 au lait".encode("utf-8"))
PINNED_CAFE_AU_LAIT = "v1:700cc94075108d863678443abbadd30b301031114322056179650fa5f13c3f5d"
# sha256(b"v1\x00strasse")
PINNED_STRASSE = "v1:9b39a2ddc72bec6d2ab8b542d2f26fdfb808800ef78404867d141d3fe3ff90f1"
# sha256("v1\x00file caf\u00e9 abc".encode("utf-8"))
PINNED_FULLWIDE = "v1:ac04b053e6c1dcfbff3afd1efc8754abc2dda284a8a448dadfa278c92dfa5393"

HASH_SHAPE = re.compile(r"\Av[0-9]+:[0-9a-f]{64}\Z")

# U+FB01 LATIN SMALL LIGATURE FI, U+FF21..FF23 FULLWIDTH A B C, U+2460 CIRCLED DIGIT ONE,
# U+0130 LATIN CAPITAL LETTER I WITH DOT ABOVE, U+00E9 LATIN SMALL LETTER E WITH ACUTE.
LIGATURE_FILE = "\ufb01le"
FULLWIDTH_ABC = "\uff21\uff22\uff23"
CIRCLED_ONE = "\u2460"
DOTTED_CAPITAL_I = "\u0130"
LOWER_E_ACUTE = "\u00e9"

WHITESPACE_VARIANTS = (
    "hello world",
    "  HELLO   WORLD  ",
    "hello\tworld",
    "hello\nworld",
    "hello\r\nworld",
    "hello\u00a0world",
    "hello\u3000world",
    "hello\u2003world",
    "\thello\rworld\n",
)


def test_the_hash_version_is_v1() -> None:
    assert CLAUSE_HASH_VERSION == "v1"


def test_the_pinned_vector_is_the_stated_recipe_computed_by_hand() -> None:
    # The literals on the right are independent of the implementation: sha256 over the byte
    # string the spec names, so this test fails if either the hash or the vector moves.
    assert "v1:" + hashlib.sha256(b"v1\x00hello world").hexdigest() == PINNED_HELLO
    assert "v1:" + hashlib.sha256(b"v1\x00").hexdigest() == PINNED_EMPTY
    assert "v1:" + hashlib.sha256(b"v1\x00file caf\xc3\xa9 abc").hexdigest() == PINNED_FULLWIDE


def test_clause_hash_matches_the_pinned_vector() -> None:
    assert clause_hash("hello world") == PINNED_HELLO


@pytest.mark.parametrize("text", WHITESPACE_VARIANTS)
def test_every_whitespace_variant_normalizes_to_the_pinned_hello_world(text: str) -> None:
    assert clause_normalizer(text) == "hello world"
    assert clause_hash(text) == PINNED_HELLO


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("a\u00a0b", "a b"),
        ("a\tb", "a b"),
        ("a\nb", "a b"),
        ("a\r\nb", "a b"),
        ("a   b", "a b"),
        ("a\u3000b", "a b"),
        ("a\u2003\u00a0\tb", "a b"),
        ("  a  ", "a"),
        ("\t a \n b \r\n", "a b"),
    ],
)
def test_whitespace_runs_collapse_to_one_space_and_ends_are_stripped(
    raw: str, expected: str
) -> None:
    assert clause_normalizer(raw) == expected


def test_case_folding_maps_upper_and_title_case_onto_the_same_hash() -> None:
    assert clause_normalizer("HeLLo WoRLD") == "hello world"
    assert clause_hash("HeLLo WoRLD") == PINNED_HELLO

    assert clause_normalizer("Stra\u00dfe") == clause_normalizer("STRASSE") == "strasse"
    assert clause_hash("Stra\u00dfe") == clause_hash("STRASSE") == PINNED_STRASSE
    # Casefold, not upper/lower: dotted capital I keeps its combining dot.
    assert clause_normalizer(f"{DOTTED_CAPITAL_I}STANBUL") == "i\u0307stanbul"


def test_nfkc_ligatures_full_width_and_combining_accents_normalize_identically() -> None:
    assert clause_normalizer(LIGATURE_FILE) == "file"
    assert clause_normalizer(FULLWIDTH_ABC) == "abc"
    assert clause_normalizer(CIRCLED_ONE) == "1"
    assert clause_normalizer("e\u0301") == clause_normalizer(LOWER_E_ACUTE) == LOWER_E_ACUTE

    folded = f"{LIGATURE_FILE}  caf\u00e9 {FULLWIDTH_ABC}"
    assert clause_hash(folded) == clause_hash("file caf\u00e9 abc") == PINNED_FULLWIDE

    decomposed = "Cafe\u0301\t\r\n  AU   LAIT"
    composed = "caf\u00e9 au lait"
    assert clause_normalizer(decomposed) == composed
    assert clause_hash(decomposed) == clause_hash(composed) == PINNED_CAFE_AU_LAIT


@pytest.mark.parametrize(
    "text",
    [
        "",
        " \t\n ",
        "hello world",
        "  HELLO\t\n world  ",
        f"{LIGATURE_FILE}  caf\u00e9 {FULLWIDTH_ABC}",
        f"{DOTTED_CAPITAL_I}STANBUL",
        "\u00a0\u3000",
        "x\u200by",
    ],
)
def test_clause_normalizer_is_idempotent(text: str) -> None:
    once = clause_normalizer(text)
    assert clause_normalizer(once) == once


def test_empty_string_is_the_empty_normal_form_and_carries_a_stable_hash() -> None:
    assert clause_normalizer("") == ""
    assert clause_hash("") == PINNED_EMPTY
    for blank in (" ", "\t", "\n", "\r\n", "\u00a0", "\u3000", " \t\n \u00a0 "):
        assert clause_normalizer(blank) == "", repr(blank)
        assert clause_hash(blank) == PINNED_EMPTY, repr(blank)


def test_different_text_yields_a_different_hash() -> None:
    assert clause_hash("hello world") != clause_hash("hello world!")
    assert clause_hash("hello world") != clause_hash("hello worlds")
    assert clause_hash("a") != clause_hash("b")
    assert clause_hash("hello world") != clause_hash("")
    assert clause_hash("hello world") != clause_hash("hello  world!")


def test_the_version_prefix_is_a_fixed_separator_not_part_of_the_text() -> None:
    # The payload is version + NUL + normalized, so a NUL inside the text cannot forge the
    # boundary between version and payload.
    assert clause_normalizer("a\x00b") == "a\x00b"
    assert clause_hash("a\x00b") != clause_hash("a")
    assert clause_hash("a\x00b") != clause_hash("b")
    assert clause_hash("hello world\x00") != PINNED_HELLO


@pytest.mark.parametrize(
    "text",
    [
        "",
        "hello world",
        "  HELLO\t\n world  ",
        f"{LIGATURE_FILE}  caf\u00e9 {FULLWIDTH_ABC}",
        f"{DOTTED_CAPITAL_I}STANBUL",
        "\U0001f600",
    ],
)
def test_hash_is_a_versioned_sha256_hex_digest(text: str) -> None:
    digest = clause_hash(text)
    assert HASH_SHAPE.fullmatch(digest), digest
    assert len(digest) == 67
    assert digest.startswith(f"{CLAUSE_HASH_VERSION}:")


def test_zero_width_space_is_not_a_whitespace_run() -> None:
    # Contract boundary: str.split() treats U+200B as a letter, so visually identical rules
    # text with a zero-width space hashes differently. Pinned so a change of either side shows.
    assert clause_normalizer("hello\u200bworld") == "hello\u200bworld"
    assert clause_hash("hello\u200bworld") != PINNED_HELLO


def test_the_three_names_are_reexported_from_the_contract_package() -> None:
    assert contracts.CLAUSE_HASH_VERSION == CLAUSE_HASH_VERSION
    assert contracts.clause_hash is clause_hash
    assert contracts.clause_normalizer is clause_normalizer
    for name in ("CLAUSE_HASH_VERSION", "clause_hash", "clause_normalizer"):
        assert name in contracts.__all__, name


@hyp_settings(max_examples=50, deadline=None)
@given(text=st.text(max_size=64))
def test_any_text_normalizes_idempotently_and_hashes_to_the_versioned_shape(text: str) -> None:
    once = clause_normalizer(text)
    assert clause_normalizer(once) == once
    assert HASH_SHAPE.fullmatch(clause_hash(text)) is not None


@hyp_settings(max_examples=50, deadline=None)
@given(first=st.text(max_size=32), second=st.text(max_size=32))
def test_equal_normal_forms_always_hash_equally(first: str, second: str) -> None:
    if clause_normalizer(first) == clause_normalizer(second):
        assert clause_hash(first) == clause_hash(second)
    else:
        assert clause_hash(first) != clause_hash(second)
