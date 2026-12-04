"""The key of the service account a Google Cloud executor acts as.

A pool whose executor acts through a person's ``gcloud`` login stops when that login lapses,
for example under an organization's reauthentication policy: every job placed on it then ends
without a verdict.  The ``packaging/terraform/gcp-overflow-executor`` module creates a service
account for executors instead, and each overflow project that lists it grants it what an
executor needs.  ``agc overflow-gcp-batch create-executor-key`` (the same command exists under
``overflow-gcp-run``) creates its key through the operator's own ``gcloud``, readable only by
this user, by default at ``~/.config/agcoord/overflow-executor.json``, and never prints its
private material.

The operator then signs ``gcloud`` in as the account with ``gcloud auth activate-service-account``
and names it with ``--account`` in each pool's executor.  A key-file login does not lapse; the
key is a long-lived secret instead, kept private and rotated with ``--replace``.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import shlex
import sys
from typing import Sequence

from agcoord.overflow_gcp import ACCOUNT_HELP, ACCOUNT_OPTION, Gcloud
from agcoord.overflow_gcp_key import mint_key, revoke_command
from agcoord.overflow_image import ExecutorError


#: The subcommand of each Google Cloud executor that creates the key.
CREATE_EXECUTOR_KEY_COMMAND = "create-executor-key"
#: Where this workstation keeps the key, relative to its home directory.
DEFAULT_EXECUTOR_KEY = Path(".config", "agcoord", "overflow-executor.json")


def create_executor_key(
    gcloud: Gcloud,
    account: str,
    output: Path,
    *,
    replace: bool = False,
) -> list[str]:
    """Create a new key for the executor ``account`` at ``output``, readable only by this user.

    Returns the lines that report what was done and what the operator does next; none of
    them contains private key material.  A replaced key stays valid until it is revoked, and
    ``gcloud`` keeps using it until the new key is activated, so the activation comes first.
    """
    created, replaced = mint_key(gcloud, account, output, replace=replace)
    lines = [
        f"created key {created or '(unknown ID)'} for {account} at {output}, "
        "readable only by you",
        "sign gcloud in as the account: "
        + shlex.join(
            ["gcloud", "auth", "activate-service-account", account, f"--key-file={output}"]
        ),
        "that also makes it gcloud's active account; switch back to your own with: "
        "gcloud config set account YOUR_ACCOUNT",
        f"then act as it in each Google Cloud pool by giving its executor --account {account}",
    ]
    if replaced is not None:
        lines.append(
            f"after activating the new key, revoke the key it replaced, {replaced}, which "
            f"stays valid until then: {revoke_command(replaced, account, gcloud.project)}"
        )
    return lines


def _parser(executor: str) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog=f"agc {executor} {CREATE_EXECUTOR_KEY_COMMAND}",
        description=(
            "Create a key for the service account this executor acts as, through your gcloud "
            "login, readable only by you. A pool that acts as that account keeps running when "
            "a person's login lapses. The private key is never printed."
        ),
    )
    parser.add_argument(
        "--project",
        required=True,
        help="the project that holds the executor service account (the project_id given to "
        "the gcp-overflow-executor module)",
    )
    parser.add_argument(ACCOUNT_OPTION, metavar="ACCOUNT", help=ACCOUNT_HELP)
    parser.add_argument(
        "--iam-account",
        required=True,
        metavar="EMAIL",
        help="the executor service account (the gcp-overflow-executor module's email output)",
    )
    parser.add_argument(
        "--output",
        metavar="PATH",
        help=f"where to write the key (default: ~/{DEFAULT_EXECUTOR_KEY})",
    )
    parser.add_argument(
        "--replace",
        action="store_true",
        help="put a new key in place of an existing key file, to rotate it; the old key stays "
        "valid until you revoke it",
    )
    return parser


def create_executor_key_main(executor: str, arguments: Sequence[str]) -> int:
    """Run ``agc EXECUTOR create-executor-key``; exit 1 when it refuses or fails."""
    args = _parser(executor).parse_args(arguments)
    try:
        if args.output == "-":
            raise ExecutorError("the key is never written to standard output")
        output = (
            Path.home() / DEFAULT_EXECUTOR_KEY
            if args.output is None
            else Path(os.path.expanduser(args.output)).absolute()
        )
        lines = create_executor_key(
            Gcloud(args.project, args.account), args.iam_account, output, replace=args.replace
        )
    except (ExecutorError, OSError) as error:
        print(f"agc {executor} {CREATE_EXECUTOR_KEY_COMMAND}: error: {error}", file=sys.stderr)
        return 1
    for line in lines:
        print(line)
    return 0
