"""Record-key helpers. 15->18 character ID normalisation is only used by sources that declare
``normalize_ids`` (the Salesforce connector); every other source keys are only whitespace-trimmed."""
from __future__ import annotations

import re
from typing import Optional

_SUFFIX_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZ012345"
_SF_ID_RE = re.compile(r"^[a-zA-Z0-9]{15}(?:[a-zA-Z0-9]{3})?$")


def to_18_char_id(sf_id: str) -> str:
    """Convert a case-sensitive 15-char Salesforce ID to its 18-char form.

    Reports and some exports give 15-char IDs while Data Loader gives 18-char.
    Normalising everything to 18 chars keeps lookups and de-duplication reliable.
    """
    sf_id = sf_id.strip()
    if len(sf_id) == 18:
        return sf_id
    if len(sf_id) != 15 or not _SF_ID_RE.match(sf_id):
        raise ValueError(f"'{sf_id}' is not a valid 15/18 character Salesforce ID")
    suffix = ""
    for block in range(3):
        flags = 0
        for pos, char in enumerate(sf_id[block * 5:(block + 1) * 5]):
            if "A" <= char <= "Z":
                flags |= 1 << pos
        suffix += _SUFFIX_CHARS[flags]
    return sf_id + suffix


def normalize_sf_id(value: Optional[str]) -> Optional[str]:
    """Return an 18-char ID for Salesforce IDs, the stripped value for other keys."""
    if value is None:
        return None
    value = str(value).strip()
    if not value:
        return None
    if _SF_ID_RE.match(value):
        return to_18_char_id(value)
    return value  # non-Salesforce natural keys (e.g. external IDs) pass through


def normalize_key(value: Optional[str], salesforce_ids: bool = True) -> Optional[str]:
    """Normalise a source key. Non-Salesforce sources only get whitespace stripped, so a
    15/18-character natural key (a hash, a UUID without dashes...) is never rewritten."""
    if salesforce_ids:
        return normalize_sf_id(value)
    if value is None:
        return None
    value = str(value).strip()
    return value or None
