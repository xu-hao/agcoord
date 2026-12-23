"""Check, from inside a local-image sandbox, all a job can do with its attribution file (#648).

The argument ``read-only-root`` also requires a read-only ``/``.
"""

import errno
import os
import sys

path = os.environ["AGCOORD_BATCH_ATTRIBUTION_FILE"]
assert path == "/run/agcoord/batch-attribution.json", path
names = [name for name in os.environ if name.lstrip("_").startswith("AGCOORD_")]
assert names == ["AGCOORD_BATCH_ATTRIBUTION_FILE"], names
assert os.listdir("/run/agcoord") == ["batch-attribution.json"], os.listdir("/run/agcoord")
assert os.path.getsize(path) == 0


def refused(operation, *arguments):
    try:
        operation(*arguments)
    except OSError as error:
        assert error.errno in (errno.EROFS, errno.EBUSY, errno.EXDEV), (operation, arguments, error)
    else:
        sys.exit(f"allowed: {operation.__name__}{arguments}")


if sys.argv[1:] == ["read-only-root"]:
    refused(os.mkdir, "/root-sibling")
    refused(os.mkdir, "/run/sibling")
with open("/tmp/replacement", "w") as handle:
    handle.write("replaced")
refused(os.unlink, path)
refused(os.rename, path, "/run/agcoord/moved")
refused(os.rename, path, "/tmp/moved")
refused(os.rename, "/tmp/replacement", path)
refused(os.link, path, "/tmp/linked")
refused(os.symlink, "/etc/passwd", "/run/agcoord/sibling-link")
refused(os.mkdir, "/run/agcoord/sibling-directory")
refused(os.open, "/run/agcoord/sibling", os.O_WRONLY | os.O_CREAT, 0o600)
refused(os.rename, "/run/agcoord", "/run/moved")
refused(os.rmdir, "/run/agcoord")
assert open("/run/shipped/file").read() == "shipped"
assert os.readlink("/run/shipped-link") == "shipped/file"

with open(path, "w") as handle:
    handle.write("a longer first receipt")
with open(path, "w") as handle:
    handle.write("receipt")
print("ATTRIBUTION_OK")
