"""A package marker, and only that.

pytest's default `prepend` import mode needs a unique module basename unless the directory
is a package. `tests/venues/kalshi/test_auth.py` and `tests/platform/test_auth.py` are both
`test_auth`, so without this file the second one to be collected shadows the first and the
suite dies at collection. The marker makes the module name `kalshi.test_auth`, which is
unique, and it breaks nothing: `tests/platform/_env.py` is imported as `from _env import`
and that directory deliberately stays a non-package.
"""
