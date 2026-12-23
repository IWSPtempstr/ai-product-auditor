"""Make the repository root importable and support strict verification runs."""

import os
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

_SKIPPED: list[str] = []


def pytest_addoption(parser) -> None:  # noqa: ANN001
    parser.addoption(
        "--require-postgres",
        action="store_true",
        default=False,
        help="fail when PostgreSQL verification is missing or any test is skipped",
    )
    parser.addoption(
        "--require-redis",
        action="store_true",
        default=False,
        help="fail when Redis verification is missing or any test is skipped",
    )


def _strict_postgres(config) -> bool:  # noqa: ANN001
    if config.getoption("--require-postgres", default=False):
        return True
    for name in ("TEST_POSTGRES_REQUIRED", "AUDIT_REQUIRE_POSTGRES", "REQUIRE_POSTGRES"):
        value = os.environ.get(name, "").strip().lower()
        if value in {"1", "true", "yes", "on"}:
            return True
    return False


def _strict_redis(config) -> bool:  # noqa: ANN001
    if config.getoption("--require-redis", default=False):
        return True
    for name in ("TEST_REDIS_REQUIRED", "AUDIT_REQUIRE_REDIS", "REQUIRE_REDIS"):
        value = os.environ.get(name, "").strip().lower()
        if value in {"1", "true", "yes", "on"}:
            return True
    return False


def pytest_configure(config) -> None:  # noqa: ANN001
    _SKIPPED.clear()
    config._audit_strict_postgres = _strict_postgres(config)
    config._audit_strict_redis = _strict_redis(config)


def pytest_runtest_logreport(report) -> None:  # noqa: ANN001
    if report.skipped:
        _SKIPPED.append(f"{report.nodeid}: {getattr(report, 'wasxfail', '')}")


def pytest_sessionfinish(session, exitstatus) -> None:  # noqa: ANN001
    config = session.config
    strict_postgres = getattr(config, "_audit_strict_postgres", False)
    strict_redis = getattr(config, "_audit_strict_redis", False)
    strict = strict_postgres or strict_redis
    if strict and _SKIPPED:
        reporter = config.pluginmanager.get_plugin("terminalreporter")
        mode = "PostgreSQL" if strict_postgres else "Redis"
        message = (
            f"strict {mode} run failed: skipped tests are not allowed "
            f"({len(_SKIPPED)} skipped): " + "; ".join(_SKIPPED[:10])
        )
        if reporter is not None:
            reporter.write_line(message)
        session.exitstatus = 1
