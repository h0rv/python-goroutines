import subprocess
import sys


def test_optional_modules_load_on_first_use() -> None:
    subprocess.run(
        [
            sys.executable,
            "-B",
            "-c",
            """
import sys
import goroutines as go
assert 'goroutines._runtime' in sys.modules
for name in ('_batcher', '_channel', '_groups', '_net', '_pool', '_reader', '_select'):
    assert 'goroutines.' + name not in sys.modules, name
assert 'goroutines_monkey' not in sys.modules
assert callable(go.serve)
assert 'goroutines._net' in sys.modules
assert 'goroutines._batcher' not in sys.modules
assert go.Batcher is go.Batcher
assert 'goroutines._batcher' in sys.modules
assert callable(go.go)
""",
        ],
        check=True,
    )
