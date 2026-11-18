"""Unavailable batch entrypoint; GS-02/05/06/07/08 implement the pipeline.

Partition by date; retain identity evidence before cleaning; publish versioned
snapshots. Help works, but no ingestion, Spark job or publishing exists yet.
"""
from __future__ import annotations
import argparse


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", required=True)
    p.add_argument("--date", required=True, help="YYYY-MM or YYYY-MM-DD")
    p.add_argument("--stages", default="all")
    return p.parse_args(argv)


def main(argv=None):
    parse_args(argv)
    raise SystemExit("Not implemented: complete the dependency gates in docs/execution_board.md")


if __name__ == "__main__":
    main()
