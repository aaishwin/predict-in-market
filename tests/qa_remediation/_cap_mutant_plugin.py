import os

import mutants

_name = os.environ.get("CAP_MUTANT", "")
if _name:
    mutants.apply_cap_mutant(_name)
