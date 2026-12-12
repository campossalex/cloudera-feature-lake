#!/usr/bin/env python3
"""Make the Fluss parcel's Iceberg plugin able to change a lake table's schema.

The plugin directory (lib/fluss/plugins/iceberg) holds fluss-lake-iceberg-1.0.0.jar, which
bundles Iceberg 1.10.1 with Jackson relocated to org.apache.iceberg.shaded.com.fasterxml,
and the plain iceberg-hive-metastore-1.10.1.jar, compiled against the unrelocated Jackson.
Creating a lake table works, but any commit that writes table properties through the Hive
catalog (ALTER TABLE ... ADD on a table with table.datalake.enabled, e.g. a new column of a
store's history table) fails in the Fluss coordinator with

    NoSuchMethodError: 'com.fasterxml.jackson.databind.ObjectMapper org.apache.iceberg.util.JsonUtil.mapper()'

This script rewrites the Jackson references of the hive-metastore classes to the relocated
package, as Iceberg's own shading does (the classes are otherwise unchanged), and writes the
patched jar. Pure Python: it edits the class files' constant pools.

    python3 patch_fluss_iceberg.py <iceberg-hive-metastore.jar> <out.jar>
    sudo bin/patch_fluss_iceberg.sh                       # on the node: patch in place, keep a backup

Restart the Fluss service (Cloudera Manager) afterwards: the plugin is loaded at start.
"""
import struct
import sys
import zipfile

OLD, NEW = b"com/fasterxml/jackson/", b"org/apache/iceberg/shaded/com/fasterxml/jackson/"

# Constant pool tags -> size of the entry after the tag (Utf8 is variable).
SIZES = {3: 4, 4: 4, 5: 8, 6: 8, 7: 2, 8: 2, 9: 4, 10: 4, 11: 4, 12: 4, 15: 3, 16: 2, 17: 4, 18: 4, 19: 2, 20: 2}


def relocate(cls: bytes) -> bytes:
    """The class file with every Utf8 constant's com/fasterxml/jackson/ relocated (this
    covers class names and the descriptors of fields and methods)."""
    if cls[:4] != b"\xca\xfe\xba\xbe":
        raise ValueError("not a class file")
    count = struct.unpack(">H", cls[8:10])[0]
    out, i, idx = [cls[:10]], 10, 1
    while idx < count:
        tag = cls[i]
        if tag == 1:
            n = struct.unpack(">H", cls[i + 1:i + 3])[0]
            s = cls[i + 3:i + 3 + n]
            s = s.replace(b"L" + OLD, b"L" + NEW)                      # descriptors: Lcom/...;
            if s.startswith(OLD):                                       # class names
                s = NEW + s[len(OLD):]
            s = s.replace(b"[" + OLD, b"[" + NEW)
            out.append(b"\x01" + struct.pack(">H", len(s)) + s)
            i += 3 + n
            idx += 1
            continue
        size = SIZES.get(tag)
        if size is None:
            raise ValueError(f"unknown constant pool tag {tag} at entry {idx}")
        out.append(cls[i:i + 1 + size])
        i += 1 + size
        idx += 2 if tag in (5, 6) else 1                                # long and double take two slots
    out.append(cls[i:])
    return b"".join(out)


def patch(src, dst):
    changed = []
    with zipfile.ZipFile(src) as zin, zipfile.ZipFile(dst, "w", zipfile.ZIP_DEFLATED) as zout:
        for info in zin.infolist():
            data = zin.read(info.filename)
            if info.filename.endswith(".class") and OLD in data:
                new = relocate(data)
                if OLD in new.replace(NEW, b""):
                    raise ValueError(f"{info.filename}: a Jackson reference was left unrelocated")
                if new != data:
                    changed.append(info.filename)
                data = new
            zout.writestr(info, data)
    return changed


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    done = patch(sys.argv[1], sys.argv[2])
    print("relocated Jackson in: " + (", ".join(done) if done else "nothing (already patched)"))
