"""Validate a static ARM ELF and build the two-entry YaJarvis installer."""
import argparse
import hashlib
import json
from pathlib import Path
import struct
import zipfile


def validate_elf(data, arch):
    ident = data[:16]
    elf_class, machine = {"arm64": (2, 183), "armv7": (1, 40)}[arch]
    if ident[:7] != b"\x7fELF" + bytes((elf_class, 1, 1)):
        raise ValueError("unexpected ELF class, byte order or version")
    is_64 = elf_class == 2
    header = struct.unpack_from("<HHIQQQIHHHHHH" if is_64 else "<HHIIIIIHHHHHH", data, 16)
    elf_type, actual_machine = header[:2]
    entry, phoff = header[3:5]
    phsize, phnum = header[8:10]
    phformat = "<IIQQQQQQ" if is_64 else "<IIIIIIII"
    if (elf_type not in (2, 3) or machine != actual_machine or not entry
            or phnum == 0 or phsize != struct.calcsize(phformat)
            or phoff + phsize * phnum > len(data)):
        raise ValueError("invalid executable ELF header")
    loadable = False
    for index in range(phnum):
        program = struct.unpack_from(phformat, data, phoff + index * phsize)
        kind = program[0]
        loadable |= kind == 1
        if kind == 3:
            raise ValueError("ELF requires a program interpreter")
        if kind == 2:
            offset, size = (program[2], program[5]) if is_64 else (program[1], program[4])
            dynamic_format = "<qQ" if is_64 else "<iI"
            if offset + size > len(data):
                raise ValueError("dynamic table outside ELF")
            for tag, _ in struct.iter_unpack(dynamic_format, data[offset:offset + size]):
                if tag == 0:
                    break
                if tag == 1:
                    raise ValueError("ELF lists a shared library in DT_NEEDED")
    if not loadable:
        raise ValueError("ELF has no loadable segments")


def write_entry(archive, filename, payload, mode):
    info = zipfile.ZipInfo(filename)
    info.create_system = 3
    info.external_attr = (0o100000 | mode) << 16
    archive.writestr(info, payload, compress_type=zipfile.ZIP_DEFLATED, compresslevel=9)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("arch", choices=("arm64", "armv7"))
    parser.add_argument("binary", type=Path)
    parser.add_argument("output_dir", type=Path)
    args = parser.parse_args()

    binary = args.binary.read_bytes()
    validate_elf(binary, args.arch)
    normalized = binary.lower().replace(b"\\", b"/")
    home = Path.home().as_posix().rstrip("/").lower().encode()
    if home and home + b"/" in normalized:
        raise ValueError("ELF contains a build account path")
    manifest = json.loads(Path(__file__).with_name("plugin.json").read_text(encoding="utf-8"))
    if (manifest["main"], manifest["kind"], manifest["api"]) != ("plugin", "rust", 2):
        raise ValueError("unexpected process manifest")
    if manifest["id"] != "agent-probe" or set(manifest["permissions"]) != {"plugins", "dialog"}:
        raise ValueError("unexpected plugin id or permissions")
    if any("default" in setting for setting in manifest["settings"] if setting["type"] == "password"):
        raise ValueError("installer must have no default password or token")
    manifest["arch"] = args.arch
    encoded = (json.dumps(manifest, ensure_ascii=False, indent=2) + "\n").encode()

    args.output_dir.mkdir(parents=True, exist_ok=True)
    path = args.output_dir / f"jarvis-plugin-{args.arch}.zip"
    with zipfile.ZipFile(path, "w") as archive:
        write_entry(archive, "plugin.json", encoded, 0o644)
        write_entry(archive, "plugin", binary, 0o755)
    with zipfile.ZipFile(path) as archive:
        if archive.testzip() is not None or archive.namelist() != ["plugin.json", "plugin"]:
            raise ValueError("invalid ZIP payload")
        if archive.read("plugin.json") != encoded or archive.read("plugin") != binary:
            raise ValueError("archive payload changed")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    (args.output_dir / "SHA256SUMS").write_text(f"{digest}  {path.name}\n", encoding="ascii", newline="\n")
    print(f"{path} {digest} ({path.stat().st_size} bytes; ELF {len(binary)} bytes)")


if __name__ == "__main__":
    main()
