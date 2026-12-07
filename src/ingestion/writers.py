# src/ingestion/writers.py
"""Delta write helpers - one place where tables are written, with a short retry
for transient storage authentication errors (seen on serverless)."""
import time


def save(df, target_fqn, mode="overwrite", attempts=3, backoff=10):
    last = None
    for i in range(attempts):
        try:
            (df.write.format("delta").mode(mode)
               .option("overwriteSchema", True).saveAsTable(target_fqn))
            return target_fqn
        except Exception as exc:                      # storage auth blips, transient IO
            last = exc
            if i < attempts - 1:
                print(f"write to {target_fqn} failed ({type(exc).__name__}) - retry {i+1}/{attempts-1} in {backoff}s")
                time.sleep(backoff)
    raise last


def write_delta(df, target_fqn, mode="overwrite"):
    return save(df, target_fqn, mode)
