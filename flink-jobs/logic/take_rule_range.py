import time 
import re

# Define environment profiles with acceptable ranges for 
# This is a dict of thresholds for each thing_name defined before setting up the sensor
# used in job 2 to get the corresponding rule. The sensors in the things will inherit this rule.
# If there is a separate rule, this general rule will be overridden.
ENV_PROFILES = {
    "Pharma_Warehouse": {
        "temp_range": (2.0, 8.0), "hum_range": (40.0, 70.0)
    },
    "FreshFood_Container": {
        "temp_range": (2.0, 4.0), "hum_range": (85.0, 95.0)
    },
    "Fruit_ColdStorage": {
        "temp_range": (1.0, 4.0), "hum_range": (90.0, 95.0),
        "co2_range": (5.0, 20.0), "o2_range": (19.0, 22.0), "ethylene_range": (0.0, 0.99)
    },
    "ProcessedFood_Freezer": {
        "temp_range": (-22.0, -18.0), "hum_range": (90.0, 95.0)
    },
    "Seed_MiniWarehouse": {
        "temp_range": (2.0, 8.0), "hum_range": (30.0, 45.0),
        "pressure_range": (101.0, 105.0)
    },
    "Cosmetic_ColdBox": {
        "temp_range": (15.0, 25.0), "hum_range": (50.0, 65.0)
    },
    "A_CCL_Vehicle": {
        "temp_range": (2.0, 8.0)
    },
    "D_CCL_Vehicle": {
        "temp_range": (-5, 0)
    },
    "F_CCL_Vehicle": {
        "temp_range": (-30, -18)
    }
    # Add more profiles as needed if have any scalability afterward
}

# Build a normalized lookup map once for faster matching
def _normalize_key(s: str) -> str:
    # Lowercase, replace non-alphanumeric runs (space, -, _) with single underscore, strip underscores ends
    s = str(s).strip().lower()
    s = re.sub(r'[^0-9a-z]+', '_', s)
    s = re.sub(r'_+', '_', s)
    s = s.strip('_')
    return s

_NORMALIZED_PROFILE_MAP = {
    _normalize_key(k): k for k in ENV_PROFILES.keys()
}

def get_environment_profile(name_thing: str):
    """
    Extract a profile key from name_thing by removing trailing numeric suffix
    (and the underscore/space/dash immediately before it), then match against ENV_PROFILES.
    Returns the profile dict or None if not found.
    """
    if not name_thing:
        return None

    raw = str(name_thing).strip()

    cleaned = re.sub(r'([_\-\s])?\d+\s*$', '', raw)

    cleaned = re.sub(r'[_\-\s]+$', '', cleaned).strip()

    norm = _normalize_key(cleaned)

    matched_key = _NORMALIZED_PROFILE_MAP.get(norm)
    if matched_key:
        return ENV_PROFILES[matched_key]

    for nkey, orig_key in _NORMALIZED_PROFILE_MAP.items():
        if nkey in norm or norm in nkey:
            return ENV_PROFILES[orig_key]

    return None

# # # Example usage:
# profile = get_environment_profile("Seed_miniWarehouse_01")
# print(profile)
# profile = get_environment_profile("Fruit_ColdStorage_112")
# print(profile)
# profile = get_environment_profile("FreshFood_Container_1232")
# print(profile)  # Should return None