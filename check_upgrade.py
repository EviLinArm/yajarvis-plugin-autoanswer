"""Exercise the plugin's RPC startup and migrations on temporary local database copies."""
import argparse
from contextlib import closing
import json
from pathlib import Path
from queue import Queue, Empty
import shutil
import sqlite3
import struct
import subprocess
import tempfile
from threading import Thread


PRESERVED_TABLES = ("inbox", "tasks", "runs", "snapshots", "seen", "messages", "playback",
                    "daily_usage", "task_confirmations", "task_observations")
OBSOLETE_TABLES = {"drafts", "voice_drafts"}


def contents(path):
    if not path.exists():
        return None, {}
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        if list(db.execute("PRAGMA integrity_check")) != [("ok",)]:
            raise ValueError("integrity_check failed")
        version = db.execute("PRAGMA user_version").fetchone()[0]
        tables = {n for (n,) in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if version == 7 and tables & OBSOLETE_TABLES:
            raise ValueError("obsolete draft tables survived")
        rows = {n: sorted(db.execute(f"SELECT * FROM {n}"), key=repr) for n in PRESERVED_TABLES if n in tables}
        return version, rows


def read_rpc(pipe, inbox):
    while header := pipe.read(4):
        if len(header) != 4:
            break
        size = struct.unpack("<I", header)[0]
        if not 0 < size <= 4 << 20:
            break
        packet = pipe.read(size)
        if len(packet) != size:
            break
        inbox.put(json.loads(packet))


def write_rpc(pipe, packet):
    data = json.dumps(packet).encode()
    pipe.write(struct.pack("<I", len(data)) + data)
    pipe.flush()


def open_inbox(binary, folder):
    inbox = Queue()
    with subprocess.Popen([str(binary)], cwd=folder, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL) as process:
        receiver = Thread(target=read_rpc, args=(process.stdout, inbox), daemon=True)
        receiver.start()
        try:
            for operation in (
                {"id": 1, "method": "init", "params": {"api": 2, "settings": {}, "info": {}}},
                {"id": 2, "method": "panel.action", "params": {"action": "agent-inbox"}},
                {"id": 3, "method": "shutdown", "params": {}},
            ):
                write_rpc(process.stdin, operation)
                while True:
                    reply = inbox.get(timeout=7)
                    if "method" in reply:
                        answers = {"dialog.active": True, "plugins.list": []}
                        if reply["method"] not in answers:
                            raise ValueError("unexpected plugin request")
                        write_rpc(process.stdin, {"id": reply["id"], "result": answers[reply["method"]]})
                    elif reply["id"] == operation["id"]:
                        break
                if "result" not in reply or operation["id"] == 2 and "prompt" not in reply["result"]:
                    raise ValueError("plugin startup or inbox failed")
            process.stdin.close()
            process.wait(timeout=5)
            if process.returncode != 0:
                raise ValueError("plugin exited with an error")
        except Empty as error:
            raise ValueError("plugin RPC timeout") from error
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
            receiver.join(timeout=1)


def check(binary, reference):
    with tempfile.TemporaryDirectory(prefix="agent-upgrade-") as folder:
        path = Path(folder) / "probe.sqlite3"
        if reference is not None:
            shutil.copyfile(reference, path)
        before, rows = contents(path)
        open_inbox(binary, folder)
        after, result = contents(path)
        if after != 7 or any(result.get(name) != data for name, data in rows.items()):
            raise ValueError("schema or preserved rows differ")
        print(json.dumps(dict(schema_before=before, schema_after=after,
                              rows={key: len(data) for key, data in result.items()})))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("reference", nargs="*", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    check(binary, None)
    for source in args.reference:
        check(binary, source.resolve(strict=True))


if __name__ == "__main__":
    main()
