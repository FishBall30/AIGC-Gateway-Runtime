"""The experiment harness must also release descendant processes on deadlines."""
import importlib.util
import os
from pathlib import Path
import subprocess
import sys


def test_experiment_timeout_terminates_child_and_grandchild(tmp_path):
    path = Path(__file__).resolve().parents[1] / "scripts/run_day2_acceptance.py"
    spec = importlib.util.spec_from_file_location("day2_evidence", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    script = tmp_path / "process_tree.py"
    marker = tmp_path / "grandchild.pid"
    script.write_text(
        "import subprocess, sys, time\n"
        "from pathlib import Path\n"
        "if len(sys.argv) == 2:\n"
        "    child = subprocess.Popen([sys.executable, __file__])\n"
        "    Path(sys.argv[1]).write_text(str(child.pid))\n"
        "time.sleep(60)\n", encoding="utf-8")
    result = module.run_process_tree([sys.executable, str(script), str(marker)],
                                    cwd=tmp_path, env=os.environ.copy(), timeout=2)
    assert result.returncode == 124
    assert "Deadline exceeded" in result.stderr
    pid = int(marker.read_text())
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel.OpenProcess.restype = wintypes.HANDLE
        kernel.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        handle = kernel.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if handle:
            try:
                code = wintypes.DWORD()
                assert kernel.GetExitCodeProcess(handle, ctypes.byref(code))
                assert code.value != 259  # STILL_ACTIVE
            finally:
                kernel.CloseHandle(handle)
    else:
        # A killed orphan may briefly remain a zombie until init reaps it.
        check = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True)
        assert not check.stdout.strip() or check.stdout.strip().startswith("Z")
