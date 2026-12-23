"""Check, from inside a local-image sandbox, all a job can do with its attribution file (#648).

The argument ``read-only-root`` also requires a read-only ``/``.  The argument
``result-cache-key`` also requires the workstation's result-cache client key beside the
attribution file (#647), holding ``probe-key`` and read-only in every way.
"""

import errno
import os
import sys

path = os.environ["AGCOORD_BATCH_ATTRIBUTION_FILE"]
assert path == "/run/agcoord/batch-attribution.json", path
names = [name for name in os.environ if name.lstrip("_").startswith("AGCOORD_")]
assert names == ["AGCOORD_BATCH_ATTRIBUTION_FILE"], names
modes = set(sys.argv[1:])
assert modes <= {"read-only-root", "result-cache-key"}, modes
key = "/run/agcoord/result-cache-client.json"
provided = ["batch-attribution.json"]
if "result-cache-key" in modes:
    provided.append("result-cache-client.json")
    assert os.environ["GOOGLE_APPLICATION_CREDENTIALS"] == key, os.environ
else:
    assert "GOOGLE_APPLICATION_CREDENTIALS" not in os.environ, os.environ
assert sorted(os.listdir("/run/agcoord")) == provided, os.listdir("/run/agcoord")
assert os.path.getsize(path) == 0


def refused(operation, *arguments):
    try:
        operation(*arguments)
    except OSError as error:
        assert error.errno in (errno.EROFS, errno.EBUSY, errno.EXDEV), (operation, arguments, error)
    else:
        sys.exit(f"allowed: {operation.__name__}{arguments}")


if "read-only-root" in modes:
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

if "result-cache-key" in modes:
    # The key is readable and nothing else: not written, cut short, removed, moved, replaced,
    # linked, or given other permissions, by a job that may write the file beside it.
    assert open(key).read() == "probe-key\n"
    for flags in (os.O_WRONLY, os.O_RDWR, os.O_WRONLY | os.O_TRUNC, os.O_WRONLY | os.O_APPEND):
        refused(os.open, key, flags)
    refused(os.truncate, key, 0)
    refused(os.chmod, key, 0o666)
    refused(os.unlink, key)
    refused(os.rename, key, "/run/agcoord/moved-key")
    refused(os.rename, key, "/tmp/moved-key")
    refused(os.rename, "/tmp/replacement", key)
    refused(os.rename, path, key)
    refused(os.link, key, "/tmp/linked-key")
    assert open(key).read() == "probe-key\n"
    assert sorted(os.listdir("/run/agcoord")) == provided

with open(path, "w") as handle:
    handle.write("a longer first receipt")
with open(path, "w") as handle:
    handle.write("receipt")
print("ATTRIBUTION_OK")
