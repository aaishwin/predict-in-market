import os

import mutants

_name = os.environ.get("MASK_MUTANT", "")
if _name:
    mutants.apply_mask_mutant(_name)
