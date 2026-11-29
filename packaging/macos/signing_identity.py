"""Select a persistent signing identity without logging certificate details."""

import os
import re
import subprocess
import sys


def select_identity(output: str, requested: str) -> str:
    identities = {
        fingerprint.upper(): name
        for fingerprint, name in re.findall(
            r'^\s*\d+\)\s+([0-9a-fA-F]{40})\s+"([^"\n]+)"\s*$', output, re.MULTILINE
        )
    }
    matches = [
        fingerprint
        for fingerprint, name in identities.items()
        if (
            requested.upper() == fingerprint or requested == name
            if requested
            else name.startswith("Apple Development: ")
        )
    ]
    if len(matches) != 1:
        if requested:
            raise ValueError("CODESIGN_IDENTITY must identify exactly one valid signing identity.")
        raise ValueError(
            "Expected one valid Apple Development identity. Set CODESIGN_IDENTITY "
            "to an exact valid identity name or full fingerprint."
        )
    return matches[0]


def main() -> int:
    try:
        output = subprocess.run(
            ["/usr/bin/security", "find-identity", "-v", "-p", "codesigning"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout
        identity = select_identity(output, os.environ.get("CODESIGN_IDENTITY", ""))
    except (OSError, subprocess.CalledProcessError):
        print("Cannot list valid macOS signing identities.", file=sys.stderr)
        return 1
    except ValueError as error:
        print(error, file=sys.stderr)
        return 1
    print(identity)
    return 0


if __name__ == "__main__":
    sys.exit(main())
