#!/usr/bin/env python3
"""Run the PySpark job test suite.

Usage:
    python scripts/run_tests.py
    python scripts/run_tests.py --verbose
    python scripts/run_tests.py --test test_player_scd
    python scripts/run_tests.py --help
"""

import argparse
import logging
import subprocess
import sys
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run PySpark transformation job tests using pytest.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help="Enable verbose pytest output.",
    )
    parser.add_argument(
        "--test", "-t",
        type=str,
        default=None,
        help="Run a specific test module (e.g., test_player_scd).",
    )
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parent.parent
    test_dir = project_root / "src" / "tests"

    cmd = [sys.executable, "-m", "pytest", str(test_dir)]

    if args.verbose:
        cmd.append("-v")

    if args.test:
        test_file = test_dir / f"{args.test}.py"
        if not test_file.exists():
            logger.error("Test file not found: %s", test_file)
            sys.exit(1)
        cmd = [sys.executable, "-m", "pytest", str(test_file)]
        if args.verbose:
            cmd.append("-v")

    logger.info("Running tests: %s", " ".join(cmd))
    result = subprocess.run(cmd, cwd=str(project_root))

    if result.returncode == 0:
        logger.info("All tests passed.")
    else:
        logger.error("Some tests failed (exit code %d).", result.returncode)

    sys.exit(result.returncode)


if __name__ == "__main__":
    main()
