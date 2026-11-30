"""Docker container names of the soak stack, derived from the compose project name.

`CA_SOAK_PROJECT` (default `ca-soak`) must equal the compose project the stack runs under
(`COMPOSE_PROJECT_NAME`), so that cards and the driver address `<project>-ch1-1` and not a fixed name.
"""
import os

PROJECT = os.environ.get("CA_SOAK_PROJECT", "ca-soak")


def ch(i: int) -> str:
    return f"{PROJECT}-ch{i}-1"


def rustfs() -> str:
    return f"{PROJECT}-rustfs1-1"
