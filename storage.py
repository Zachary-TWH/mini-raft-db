import json
import os
import threading

LOG_FILE = "w2.log"
store = {}
LOG_ENTRIES = []  # [{index, term, key, value}], contiguous from index 1
COMMIT_INDEX = 0
SNAPSHOT_FILE = "snapshot.json"
LAST_INCLUDED_INDEX = 0
LAST_INCLUDED_TERM = 0
COMMIT_CONDITION = threading.Condition()


# Storage API
def recover_from_log():
    global COMMIT_INDEX, LAST_INCLUDED_INDEX, LAST_INCLUDED_TERM

    # Step 1: load snapshot first, if it exists
    if os.path.exists(SNAPSHOT_FILE):
        with open(SNAPSHOT_FILE, "r") as f:
            snapshot_data = json.load(f)

        store.update(snapshot_data["store"])
        LAST_INCLUDED_INDEX = snapshot_data["last_included_index"]
        LAST_INCLUDED_TERM = snapshot_data["last_included_term"]
        COMMIT_INDEX = LAST_INCLUDED_INDEX

        if "old_config" in snapshot_data:
            import cluster

            cluster.OLD_CONFIG = snapshot_data["old_config"]
            cluster.NEW_CONFIG = snapshot_data["new_config"]

        print("Recovered from snapshot at index", LAST_INCLUDED_INDEX)

    # Step 2: replay whatever's left in the log (entries after the snapshot point)
    try:
        with open(LOG_FILE, "r") as f:

            for line in f:
                line = line.strip()
                if not line:
                    continue
                entry = json.loads(line)

                if entry["type"] == "data":
                    store[entry["key"]] = entry["value"]
                elif entry["type"] == "config":
                    import cluster

                    cluster.OLD_CONFIG = entry["old_config"]
                    cluster.NEW_CONFIG = entry["new_config"]

                LOG_ENTRIES.append(entry)

        if LOG_ENTRIES:
            COMMIT_INDEX = LOG_ENTRIES[-1]["index"]

        print("Recovered:", store)
        print("Recovered COMMIT_INDEX:", COMMIT_INDEX)

    except FileNotFoundError:
        print("No log found, starting empty")


def last_log_index():
    if LOG_ENTRIES:
        return LOG_ENTRIES[-1]["index"]
    return LAST_INCLUDED_INDEX


def last_log_term():
    if LOG_ENTRIES:
        return LOG_ENTRIES[-1]["term"]
    return LAST_INCLUDED_TERM


def term_at(index):
    if index == 0:
        return 0
    if index == LAST_INCLUDED_INDEX:
        return LAST_INCLUDED_TERM
    entry = get_entry(index)
    return entry["term"] if entry else 0


def get_entry(index):
    pos = index - 1 - LAST_INCLUDED_INDEX
    if 0 <= pos < len(LOG_ENTRIES) and LOG_ENTRIES[pos]["index"] == index:
        return LOG_ENTRIES[pos]
    return None


def append_entry(term, key, value):
    """Leader-only: append a new uncommitted entry, return it."""

    entry = {
        "index": last_log_index() + 1,
        "term": term,
        "type": "data",
        "key": key,
        "value": value,
    }

    LOG_ENTRIES.append(entry)
    return entry


def append_config_entry(term, old_config, new_config):
    """Leader-only: append a new uncommitted config-change entry, return it."""
    entry = {
        "index": last_log_index() + 1,
        "term": term,
        "type": "config",
        "old_config": old_config,
        "new_config": new_config,
    }
    LOG_ENTRIES.append(entry)
    return entry


def append_entries_from_leader(prev_log_index, prev_log_term, entries, leader_commit):
    """
    Follower-side AppendEntries handling.
    Returns False (leader should back off nextIndex and retry) if our log
    doesn't agree with the leader's at prev_log_index.
    """
    if prev_log_index > 0 and term_at(prev_log_index) != prev_log_term:
        return False

    for entry in entries:
        existing = get_entry(entry["index"])
        # if existing data and its term don't match, delete everything from that index onwards
        if existing and existing["term"] != entry["term"]:

            del LOG_ENTRIES[entry["index"] - 1 - LAST_INCLUDED_INDEX :]

            existing = None
        # and append new entry
        if not existing:
            LOG_ENTRIES.append(entry)

    if leader_commit > COMMIT_INDEX:
        # apply the new entries to the store, up to the minimum of leader_commit and last_log_index, and update COMMIT_INDEX accordingly
        apply_committed(min(leader_commit, last_log_index()))

    return True


def apply_committed(index):
    global COMMIT_INDEX

    for i in range(COMMIT_INDEX + 1, index + 1):
        entry = get_entry(i)
        if entry is None:
            break

        if entry["type"] == "data":
            store[entry["key"]] = entry["value"]
        elif entry["type"] == "config":
            import cluster

            cluster.OLD_CONFIG = entry["old_config"]
            cluster.NEW_CONFIG = entry["new_config"]
            print("CONFIG APPLIED:", entry["old_config"], "->", entry["new_config"])

        with open(LOG_FILE, "a") as f:
            f.write(json.dumps(entry) + "\n")

        COMMIT_INDEX = i
        print("COMMITTED:", i)

        with COMMIT_CONDITION:
            COMMIT_CONDITION.notify_all()

        if COMMIT_INDEX % 5 == 0:
            take_snapshot()


def take_snapshot():
    global LOG_ENTRIES, LAST_INCLUDED_INDEX, LAST_INCLUDED_TERM

    import cluster

    snapshot_data = {
        "store": store,
        "last_included_index": COMMIT_INDEX,
        "last_included_term": term_at(COMMIT_INDEX),
        "old_config": cluster.OLD_CONFIG,
        "new_config": cluster.NEW_CONFIG,
    }

    # Write safely: temp file first, then atomic rename
    tmp_file = SNAPSHOT_FILE + ".tmp"
    with open(tmp_file, "w") as f:
        json.dump(snapshot_data, f)
    os.replace(tmp_file, SNAPSHOT_FILE)

    LAST_INCLUDED_INDEX = COMMIT_INDEX
    LAST_INCLUDED_TERM = term_at(COMMIT_INDEX)

    # Truncate in-memory log: keep only entries after the snapshot point
    LOG_ENTRIES[:] = [e for e in LOG_ENTRIES if e["index"] > LAST_INCLUDED_INDEX]

    with open(LOG_FILE, "w") as f:
        for entry in LOG_ENTRIES:
            f.write(json.dumps(entry) + "\n")

    print("SNAPSHOT TAKEN at index", LAST_INCLUDED_INDEX)


def install_snapshot(last_included_index, last_included_term, incoming_store):
    global LOG_ENTRIES, COMMIT_INDEX, LAST_INCLUDED_INDEX, LAST_INCLUDED_TERM

    if last_included_index <= LAST_INCLUDED_INDEX:
        return

    store.clear()
    store.update(incoming_store)

    LOG_ENTRIES[:] = [e for e in LOG_ENTRIES if e["index"] > last_included_index]

    LAST_INCLUDED_INDEX = last_included_index
    LAST_INCLUDED_TERM = last_included_term
    COMMIT_INDEX = max(COMMIT_INDEX, last_included_index)

    import cluster

    tmp_file = SNAPSHOT_FILE + ".tmp"
    with open(tmp_file, "w") as f:
        json.dump(
            {
                "store": store,
                "last_included_index": last_included_index,
                "last_included_term": last_included_term,
                "old_config": cluster.OLD_CONFIG,
                "new_config": cluster.NEW_CONFIG,
            },
            f,
        )
    os.replace(tmp_file, SNAPSHOT_FILE)

    with open(LOG_FILE, "w") as f:
        for entry in LOG_ENTRIES:
            f.write(json.dumps(entry) + "\n")

    print("INSTALLED SNAPSHOT at index", last_included_index)
