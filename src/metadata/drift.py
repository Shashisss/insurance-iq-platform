"""Schema drift: what changed in the source since we last looked.

`ctl_source_schema_history` is the memory. This module reads it and turns it into a
diff; it never deletes anything, and it never decides what to do about a change â
that is the caller's job.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common.config import CTL


def current_schema(spark, object_id):
    """The column set the pipeline last saw, reconstructed from the event log."""
    hist = (spark.table(f"{CTL}.ctl_source_schema_history")
                 .filter(F.col("object_id") == object_id))
    if hist.limit(1).count() == 0:
        return {}
    w = Window.partitionBy("column_name").orderBy(F.col("detected_at").desc())
    latest = (hist.withColumn("_rn", F.row_number().over(w))
                  .filter(F.col("_rn") == 1)
                  .select("column_name", "current_data_type", "event_type")
                  .collect())
    return {r["column_name"]: r["current_data_type"]
            for r in latest if r["event_type"] != "DROP"}


def diff(spark, object_id, fields):
    """Return (events, rename_pairs).

    An event is {column, previous, current, event} where event is
    ADD | DROP | TYPE_CHANGE | RENAME_SUSPECT.
    """
    prev = current_schema(spark, object_id)
    events, seen = [], set()

    for f in fields:
        seen.add(f.name)
        cur = f.dataType.simpleString()
        if f.name not in prev:
            events.append({"column": f.name, "previous": None, "current": cur, "event": "ADD"})
        elif (prev[f.name] or "").lower() != cur.lower():
            events.append({"column": f.name, "previous": prev[f.name],
                           "current": cur, "event": "TYPE_CHANGE"})

    for name, dt in prev.items():
        if name not in seen:
            events.append({"column": name, "previous": dt, "current": None, "event": "DROP"})

    # A rename presents as one ADD and one DROP of the same type. We label the pair
    # so a human sees it â we never re-point a mapping on a guess.
    pairs = []
    for a in [e for e in events if e["event"] == "ADD"]:
        for d in [e for e in events if e["event"] == "DROP"]:
            if (a["current"] or "").lower() == (d["previous"] or "").lower():
                a["event"] = d["event"] = "RENAME_SUSPECT"
                pairs.append((d["column"], a["column"]))
                break

    return events, pairs


def summarise(events, pairs):
    """One printable line per change, for the stage output."""
    if not events:
        return "no schema change"
    counts = {}
    for e in events:
        counts[e["event"]] = counts.get(e["event"], 0) + 1
    lines = ["schema change: " + ", ".join(f"{n} {k.lower()}" for k, n in sorted(counts.items()))]
    for e in events:
        if e["event"] == "ADD":
            lines.append(f"  + {e['column']} ({e['current']})")
        elif e["event"] == "DROP":
            lines.append(f"  - {e['column']} ({e['previous']})")
        elif e["event"] == "TYPE_CHANGE":
            lines.append(f"  ~ {e['column']} {e['previous']} -> {e['current']}")
        else:
            lines.append(f"  ? {e['column']} ({e['current']}) â rename suspected")
    for old, new in pairs:
        lines.append(f"  rename suspected: {old} -> {new} (needs a human)")
    return "\n".join(lines)
