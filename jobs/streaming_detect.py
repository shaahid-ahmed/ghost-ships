"""Unavailable replay entrypoint; GS-09 implements gap/spoof lifecycle first.

File replay is required; Kafka and streaming encounters are gated extensions.
Measure acquisition, processing and finalization delay separately. See PLAN.md.
"""
from __future__ import annotations
import argparse


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", required=True)
    p.add_argument("--source", default="files", choices=["files", "kafka"])
    return p.parse_args(argv)


def main(argv=None):
    parse_args(argv)
    raise SystemExit("Not implemented (GS-09): lifecycle, clock mapping and state parity required")


if __name__ == "__main__":
    main()
