import asyncio
import os
import sys
import time

import pytest

from jobscheduler.executor import ExecSpec, execute
from jobscheduler.output import tail_file

LIMIT = 8192


@pytest.fixture(autouse=True)
def _out_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(sys.modules[__name__], "OUT", tmp_path / "out", raising=False)
    (tmp_path / "out").mkdir()


async def run(cmd: str, **kw) -> object:
    return await execute(
        ExecSpec(command=cmd, **kw),
        stdout_path=OUT / "1.stdout",  # noqa: F821 (set by the autouse fixture)
        stderr_path=OUT / "1.stderr",  # noqa: F821
        output_limit=LIMIT,
    )


async def test_success_captures_stdout_stderr_env_cwd(tmp_path):
    r = await run('echo "out $FOO"; echo err >&2; pwd', env={"FOO": "bar"}, cwd=str(tmp_path))
    assert r.status == "succeeded" and r.success and r.exit_code == 0
    assert r.stdout.splitlines() == ["out bar", os.path.realpath(tmp_path)]
    assert r.stderr == "err\n"
    assert not r.stdout_truncated and r.pid and r.duration_ms >= 0


async def test_nonzero_exit_is_failure():
    r = await run("exit 3")
    assert r.status == "failed" and not r.success and r.exit_code == 3


async def test_only_tail_is_kept():
    # ~100 KB of output, last line is a marker
    r = await run(
        "i=0; while [ $i -lt 2000 ]; do echo 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'; "
        "i=$((i+1)); done; echo END-MARKER"
    )
    assert r.status == "succeeded"
    assert r.stdout_truncated and len(r.stdout.encode()) <= LIMIT
    assert r.stdout.endswith("END-MARKER\n")


def test_tail_does_not_split_utf8(tmp_path):
    p = tmp_path / "f"
    p.write_bytes("ééé".encode())  # 6 bytes -> last 5 start mid-sequence
    t = tail_file(p, 5)
    assert t.truncated and t.text == "éé"
    assert tail_file(tmp_path / "missing", 5).text == ""


async def test_output_goes_to_files_not_memory():
    await run("echo to-file; echo err >&2")
    assert (OUT / "1.stdout").read_text() == "to-file\n"  # noqa: F821
    assert (OUT / "1.stderr").read_text() == "err\n"  # noqa: F821


async def test_background_child_holding_output_does_not_block():
    t0 = time.monotonic()
    r = await run("(sleep 5) & echo quick")
    assert r.status == "succeeded" and r.stdout == "quick\n"
    assert time.monotonic() - t0 < 2  # no pipe to drain


async def test_timeout_kills_process_group(tmp_path):
    marker = tmp_path / "grandchild"
    t0 = time.monotonic()
    # background grandchild would write the marker after 2s if it survived the group kill
    r = await run(f"(sleep 2; touch {marker}) & sleep 30", timeout_seconds=0.5)
    assert r.status == "timed_out" and r.exit_code is None and not r.success
    assert time.monotonic() - t0 < 5
    await asyncio.sleep(2.5)
    assert not marker.exists()


async def test_spawn_failure_bad_cwd():
    r = await run("echo hi", cwd="/definitely/not/here")
    assert r.status == "failed" and r.exit_code is None and r.reason.startswith("spawn failed")


async def test_cancellation_kills_process(tmp_path):
    marker = tmp_path / "survived"
    task = asyncio.create_task(run(f"sleep 1.5; touch {marker}"))
    await asyncio.sleep(0.3)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(1.8)
    assert not marker.exists()
