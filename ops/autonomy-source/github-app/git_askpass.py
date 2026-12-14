#!/usr/bin/env python3
"""Git askpass adapter. Reads only the temporary token file named in its environment."""

import os
from pathlib import Path
import sys

from gh_app_git import askpass_response


def main() -> int:
    token_file = os.environ.get("GITHUB_APP_TOKEN_FILE")
    if not token_file:
        return 1
    try:
        token = Path(token_file).read_text(encoding="ascii").strip()
    except OSError:
        return 1
    print(askpass_response(sys.argv[1] if len(sys.argv) > 1 else "password", token))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
