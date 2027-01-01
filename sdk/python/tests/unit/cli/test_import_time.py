import subprocess
import sys


def test_cli_does_not_load_slow_libraries() -> None:
    """Every CLI command pays for what the CLI imports, so keep these out."""
    slow = ["torch", "bigtree", "matplotlib", "IPython", "sqlalchemy", "fastapi"]
    code = f"import sys, feast.cli.cli; print([m for m in {slow} if m in sys.modules])"

    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=120
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines()[-1] == "[]"
