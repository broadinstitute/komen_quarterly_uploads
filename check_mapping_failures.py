"""
Run by the CheckMappingFailures WDL task after everything else in IngestKomenSamples.

Reads the two files written by create_and_upload_metadata_to_workspaces.py:
  - mapping_check_status.txt: "ran" or "skipped" (skipped when every workspace already had all
    its tables, so no onyx/researcher mapping was checked).
  - mapping_failures.txt: one mapping failure per line; empty if none were found or the check
    was skipped.

Logs (to stderr) whether the check ran or was skipped, logs each failure, and exits non-zero if
any failures were recorded so the workflow run fails.
"""

import logging
import sys
from argparse import ArgumentParser, Namespace

from constants import MAPPING_CHECK_RAN, MAPPING_CHECK_SKIPPED

logging.basicConfig(
    format="%(levelname)s: %(asctime)s : %(message)s", level=logging.INFO
)


def get_args() -> Namespace:
    parser = ArgumentParser(description="Report and fail on recorded participant/researcher mapping failures")
    parser.add_argument("--mapping_failures_file", required=True, help="Path to mapping_failures.txt")
    parser.add_argument("--mapping_check_status_file", required=True, help="Path to mapping_check_status.txt")
    return parser.parse_args()


def main() -> None:
    args = get_args()

    with open(args.mapping_check_status_file) as f:
        status = f.read().strip()
    with open(args.mapping_failures_file) as f:
        failures = [line.rstrip("\n") for line in f if line.strip()]

    if status == MAPPING_CHECK_SKIPPED:
        logging.warning(
            "Mapping check was SKIPPED: CreateWorkspacesAndUploadMetadata found every workspace already "
            "had all its tables, so no onyx/researcher mapping was checked. Passing, but mapping failures "
            "may still exist. Rerun with force = true to run the mapping check."
        )
    elif status == MAPPING_CHECK_RAN:
        logging.info("Mapping check ran in CreateWorkspacesAndUploadMetadata.")
    else:
        logging.warning(f"Unexpected mapping check status {status!r} in {args.mapping_check_status_file}")

    if failures:
        logging.error(
            f"CreateWorkspacesAndUploadMetadata recorded {len(failures)} participant/researcher mapping failure(s):"
        )
        for failure in failures:
            logging.error(failure)
        sys.exit(1)

    if status == MAPPING_CHECK_RAN:
        logging.info("No mapping failures recorded.")


if __name__ == "__main__":
    main()
