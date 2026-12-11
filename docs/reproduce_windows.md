# Windows / PowerShell reproduction

Use Python 3.12. The original experiment used 3.12.10. The repository now has
its own ignored `.venv`, rather than relying on a separate deep-learning project.

```powershell
py -3.12 -m venv .venv
& .\.venv\Scripts\python.exe -m pip install -r requirements-repro.txt
& .\.venv\Scripts\python.exe -m pip install --no-build-isolation -e .
& .\.venv\Scripts\python.exe -m pytest -q
& .\.venv\Scripts\python.exe scripts\run_day3_load_200.py
```

For the bridge, clone `CutFlow-Agent` next to this checkout and install its
`requirements-repro.txt` into the interpreter used to launch the bridge. Its
media libraries are required to create an actual local preview file:

```powershell
& ..\CutFlow-Agent\.venv\Scripts\python.exe scripts\run_day2_e2e_bridge.py
```

This launches three separate local processes and checks request options,
fixture-specific shot IDs, explicit HTTP planner provenance, quality rules,
generated AVI/WAV/PNG hashes, metrics and incremental SSE arrival timing.
It needs no API key and makes no calls to a commercial model. Temporary media
is verified and removed; JSON and logs remain under a new timestamped run.
The 200-connection test measures a short local burst, not production capacity.

GitHub Actions installs the pinned dependencies in a fresh Windows runner and
runs the contract suite. The fixed action revisions were resolved from the
official [checkout](https://github.com/actions/checkout) and
[setup-python](https://github.com/actions/setup-python) repositories on 2026-12-11.
Successful CI proves only the checked suite in that environment.
