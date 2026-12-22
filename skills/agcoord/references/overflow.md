# Portable overflow checks

For initial setup, follow the [repository preparation guide](https://agcoord.readthedocs.io/en/latest/overflow.html),
then the [SSH pool guide](https://agcoord.readthedocs.io/en/latest/overflow_ssh.html) or
[Google Cloud pool guide](https://agcoord.readthedocs.io/en/latest/overflow_gcp.html).

## Eligibility and runtime requirements

A valid `.agcoord/overflow.json` makes a checkout eligible for overflow by default.
In `agcoord.toml`, `no_overflow = true` in `[run]` or `[gate]` keeps the corresponding
jobs local. Pass `--overflow` to override that default for one submission and require a
valid declaration. Use `--no-overflow` to keep an individual check local.

The broker prefers local capacity. Use `--runtime <name>` to select `local` or a
configured pool and `--require-capability <name>` to request a capability (for example
`bwrap` for Bubblewrap across opted-in `--local-image` hosts and capable pools, or
`userns` for raw unprivileged user namespaces). Both flags are repeatable. A single
allowed runtime must offer the complete resource claim and every required capability.

## Write portable commands

Overflow workers receive a working-tree snapshot, not your host environment. Use repository-relative paths, bare executable names, and scratch under `$TMPDIR`. Declare scratch needs with `--resource tmpfs=<bytes>` and, when relevant, `--resource tmpfs_inodes=<count>`. Do not depend on host `/var/tmp` or create wrapper scripts there.

Pass a multi-line script already in the checkout with `--script <file>`, or use an
inline `bash -ec '...'` command for a short script. The source snapshot includes
tracked files even when they match `.gitignore`, plus untracked files allowed by
Git's ignore rules. It omits ignored untracked files, `.git`, and submodule contents.
Provide dependencies in the toolchain image and keep checks that need host services
or daemons local.

Keep tiny checks that inspect `.git` or need host state separate and local, for example `agc run --label "validate plugin manifests" --no-overflow --resource cpu=1 -- <check>`. Submit heavy portable test suites separately so they can overflow when local capacity is full.
