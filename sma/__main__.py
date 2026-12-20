"""Entry point: ``python -m sma {serve,health}``."""

import argparse
import sys


def serve() -> int:
    """Run the service (receiver, uploader, groups, web)."""
    print("sma serve: not implemented yet", file=sys.stderr)
    return 1


def health() -> int:
    """Docker healthcheck: exit 0 when healthy, 1 otherwise."""
    print("sma health: not implemented yet", file=sys.stderr)
    return 1


COMMANDS = {"serve": serve, "health": health}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="sma", description="Signal Media Archive")
    parser.add_argument("command", choices=sorted(COMMANDS))
    args = parser.parse_args(argv)
    return COMMANDS[args.command]()


if __name__ == "__main__":
    sys.exit(main())
