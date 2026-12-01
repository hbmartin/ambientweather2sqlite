"""Render operator guidance with the configuration selected by the caller."""

from __future__ import annotations

import os
import shlex
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

    from .exceptions import ReceiverIdentityMismatch


def format_receiver_mismatch(
    error: ReceiverIdentityMismatch,
    config_path: Path | None = None,
    *,
    include_guidance: bool = True,
) -> str:
    """Add conditional reset instructions without guessing a configuration path."""
    if not include_guidance:
        return str(error)
    if config_path is None:
        action = "reset receiver identity using the collector's configuration"
    else:
        path = str(config_path)
        if os.name == "nt":
            # PowerShell also recognizes typographic single-quote delimiters.
            quoted_path = path.translate(
                str.maketrans(
                    {quote: quote * 2 for quote in "'\u2018\u2019\u201a\u201b"}
                )
            )
            action = (
                "run in PowerShell: & aw2sqlite receiver reset --config "
                f"'{quoted_path}'"
            )
        else:
            command = shlex.join(["aw2sqlite", "receiver", "reset", "--config", path])
            action = f"run {command}"
    return (
        f"{error} If you intentionally replaced the receiver, confirm its configured "
        f"URL, stop collection, {action}, then restart collection."
    )
