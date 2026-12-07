# src/common/config.py
"""Environment configuration. One place that knows the catalog names."""
import os

_HERE = os.path.dirname(os.path.abspath(__file__))
_CONFIG_DIR = os.path.join(os.path.dirname(_HERE), "..", "config")
_DEFAULT_CONFIG = os.path.join(_CONFIG_DIR, "dev.yaml")


def _read_yaml_lite(path):
    """Tiny key: value reader - avoids a PyYAML dependency on serverless."""
    out = {}
    if not os.path.exists(path):
        return out
    with open(path) as fh:
        for line in fh:
            line = line.split("#")[0].rstrip()
            if not line or ":" not in line:
                continue
            k, v = line.split(":", 1)
            v = v.strip().strip('"').strip("'")
            if v.lower() in ("true", "false"):
                out[k.strip()] = v.lower() == "true"
            else:
                try:
                    out[k.strip()] = int(v)
                except ValueError:
                    out[k.strip()] = v
    return out


CFG = _read_yaml_lite(os.environ.get("PIPELINE_CONFIG", _DEFAULT_CONFIG))

CATALOG = CFG.get("catalog", "insurance")
CTL = f"{CATALOG}.control"
AUD = f"{CATALOG}.audit"
BRZ = f"{CATALOG}.bronze"
SLV = f"{CATALOG}.silver"
GLD = f"{CATALOG}.gold"
QRN = f"{CATALOG}.quarantine"

# quality defaults, overridable per environment
DQ_FAIL_ON_CRITICAL = CFG.get("dq_fail_on_critical", False)
DQ_MAX_QUARANTINE_PCT = CFG.get("dq_max_quarantine_pct", 1.0)

# schema drift policy
AUTO_MAP_NEW_COLUMNS = CFG.get("auto_map_new_columns", True)
NEW_COLUMN_CLASSIFICATION = CFG.get("new_column_classification", "UNCLASSIFIED")
