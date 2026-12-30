"""Look up SDK contracts without a network connection or API credentials."""

import argparse
from pathlib import Path
import re


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "topic",
        nargs="?",
        default="guide",
        help="guide, api, list, class or method name",
    )
    topic = parser.parse_args().topic.casefold()
    root = Path(__file__).parent
    if topic == "guide":
        print((root / "GUIDE.md").read_text(encoding="utf-8"))
        return
    api = (root / "API.md").read_text(encoding="utf-8")
    if topic == "api":
        print(api)
        return
    sections = re.split(r"(?m)(?=^#{2,3} )", api)[1:]
    entries = {s.splitlines()[0].split(" ", 1)[1]: s for s in sections}
    if topic == "list":
        print("\n".join(entries))
        return
    matches = [
        s
        for name, s in entries.items()
        if topic in (name.casefold(), name.split(".")[-1].casefold())
        or name.casefold().startswith(topic + ".")
    ]
    if not matches:
        matches = [name for name in entries if topic in name.casefold()]
    if not matches:
        parser.error("Unknown topic. Run python -m foundry_sdk list")
    print("\n".join(matches).rstrip())


if __name__ == "__main__":
    main()
