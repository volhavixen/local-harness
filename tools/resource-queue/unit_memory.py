"""Fail-closed memory admission for short, worker-one unit checks.

Darwin headroom counts free and speculative pages plus the larger of purgeable
pages or the smaller of inactive and file-backed pages. This is conservative
about cache reclamation and avoids counting purgeable pages twice. Pressure level
comes from the kernel's `kern.memorystatus_vm_pressure_level` sysctl.
Linux counts MemFree plus file cache (Cached minus Shmem) and SReclaimable. Swap
pressure is based on the *change* in cumulative swap-out pages over a monotonic
sample interval; historical swap use alone never blocks admission. Linux PSI
`some avg10` at 10% is warning and at 25% is critical.
"""

from dataclasses import dataclass
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import threading
import time


GIB = 1024 ** 3
MIB = 1024 ** 2
DEFAULT_POLICY = {
    "first_unit_headroom_bytes": GIB,
    "second_unit_headroom_bytes": 3 * GIB,
    "max_swap_out_bytes_per_second": 8 * MIB,
    "swap_sample_min_seconds": 1.0,
}
POLICY_FILE = "unit-memory-policy.json"


class TelemetryError(RuntimeError):
    """Raised when safe memory telemetry cannot be obtained or parsed."""


@dataclass(frozen=True)
class MemorySnapshot:
    headroom_bytes: int
    pressure: str
    swap_out_pages: int
    page_size: int


_swap_baselines = {}
_baseline_lock = threading.Lock()


def _read_text(path):
    try:
        return Path(path).read_text(encoding="ascii")
    except (OSError, UnicodeError) as exc:
        raise TelemetryError(f"cannot read {path}: {exc}") from exc


def _parse_vm_stat(output):
    page_match = re.search(r"page size of (\d+) bytes", output)
    if not page_match:
        raise TelemetryError("vm_stat omitted page size")
    page_size = int(page_match.group(1))
    values = {}
    for name in ("Pages free", "Pages speculative", "Pages purgeable", "Pages inactive",
                 "File-backed pages", "Pageouts", "Swapouts"):
        match = re.search(rf"^{re.escape(name)}:\s*([\d,]+)\.?\s*$", output, re.MULTILINE)
        if match:
            values[name] = int(match.group(1).replace(",", ""))
    needed = ("Pages free", "Pages speculative", "Pages purgeable", "Pages inactive", "File-backed pages")
    if page_size <= 0 or any(name not in values for name in needed):
        raise TelemetryError("vm_stat omitted required page counts")
    swap_pages = values.get("Swapouts")
    if swap_pages is None:
        raise TelemetryError("vm_stat omitted cumulative Swapouts")
    reclaimable_cache = min(values["Pages inactive"], values["File-backed pages"])
    headroom_pages = (values["Pages free"] + values["Pages speculative"] +
                      max(values["Pages purgeable"], reclaimable_cache))
    headroom = headroom_pages * page_size
    return headroom, swap_pages, page_size


def _darwin_pressure(output):
    try:
        level = int(output.strip())
    except (ValueError, AttributeError) as exc:
        raise TelemetryError("kernel memory pressure level was not an integer") from exc
    levels = {1: "normal", 2: "warning", 4: "critical"}
    if level not in levels:
        raise TelemetryError(f"unknown kernel memory pressure level: {level}")
    return levels[level]


def _linux_pressure(output):
    match = re.search(r"^some\s+.*?\bavg10=([0-9]+(?:\.[0-9]+)?)", output, re.MULTILINE)
    if not match:
        raise TelemetryError("Linux memory PSI omitted some avg10")
    avg10 = float(match.group(1))
    if not 0 <= avg10 <= 100:
        raise TelemetryError("Linux memory PSI avg10 is out of range")
    if avg10 >= 25:
        return "critical"
    if avg10 >= 10:
        return "warning"
    return "normal"


def _parse_linux_meminfo(output):
    values = {}
    for line in output.splitlines():
        match = re.match(r"^(MemFree|Cached|Shmem|SReclaimable):\s+(\d+)\s+kB\s*$", line)
        if match:
            values[match.group(1)] = int(match.group(2))
    if any(name not in values for name in ("MemFree", "Cached", "Shmem", "SReclaimable")):
        raise TelemetryError("/proc/meminfo omitted required reclaimable memory fields")
    file_cache_kib = max(0, values["Cached"] - values["Shmem"])
    return (values["MemFree"] + file_cache_kib + values["SReclaimable"]) * 1024


def _read_darwin_snapshot():
    try:
        vm_stat = subprocess.run(["/usr/bin/vm_stat"], capture_output=True, text=True, timeout=2, check=True)
        pressure_level = subprocess.run(
            ["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"],
            capture_output=True, text=True, timeout=2, check=True,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise TelemetryError(f"Darwin memory telemetry failed: {exc}") from exc
    headroom, swapouts, page_size = _parse_vm_stat(vm_stat.stdout)
    return MemorySnapshot(headroom, _darwin_pressure(pressure_level.stdout), swapouts, page_size)


def _read_linux_snapshot():
    headroom = _parse_linux_meminfo(_read_text("/proc/meminfo"))
    vmstat = _read_text("/proc/vmstat")
    match = re.search(r"^pswpout\s+(\d+)\s*$", vmstat, re.MULTILINE)
    if not match:
        raise TelemetryError("/proc/vmstat omitted cumulative pswpout")
    try:
        page_size = os.sysconf("SC_PAGE_SIZE")
    except (AttributeError, OSError, ValueError) as exc:
        raise TelemetryError(f"system page size unavailable: {exc}") from exc
    if not isinstance(page_size, int) or page_size <= 0:
        raise TelemetryError("system page size is invalid")
    pressure = _linux_pressure(_read_text("/proc/pressure/memory"))
    return MemorySnapshot(headroom, pressure, int(match.group(1)), page_size)


def _read_snapshot():
    system = platform.system()
    if system == "Darwin":
        return _read_darwin_snapshot()
    if system == "Linux":
        return _read_linux_snapshot()
    raise TelemetryError(f"unsupported operating system: {system}")


def _policy(state):
    policy = dict(DEFAULT_POLICY)
    path = Path(state) / POLICY_FILE
    if not path.exists():
        return policy
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"cannot load {path.name}: {exc}") from exc
    if not isinstance(data, dict) or set(data) - set(DEFAULT_POLICY):
        raise ValueError("policy must be an object containing only supported numeric fields")
    for key, value in data.items():
        if key == "swap_sample_min_seconds":
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not 1 <= value <= 60:
                raise ValueError(f"{key} must be between 1 and 60 seconds")
        elif isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise ValueError(f"{key} must be a positive integer")
        policy[key] = value
    return policy


def _blocked(reason, measurements):
    return {"reason": reason, "measurements": measurements}


def unit_memory_admission(state: Path, running_units: int):
    """Return None to admit, or a reason and measurements to block admission.

    This function only reads telemetry/configuration and updates an in-process
    swap-rate baseline. It never signals, kills, or reorders any process.
    """
    if isinstance(running_units, bool) or not isinstance(running_units, int) or running_units < 0:
        return _blocked("invalid_running_unit_count", {"running_units": running_units})
    if running_units >= 2:
        return _blocked("unit_capacity_reached", {"running_units": running_units})
    try:
        policy = _policy(state)
    except ValueError as exc:
        return _blocked("invalid_memory_policy", {"detail": str(exc)})
    try:
        sample = _read_snapshot()
        if (not isinstance(sample, MemorySnapshot) or sample.headroom_bytes < 0 or
                sample.swap_out_pages < 0 or sample.page_size <= 0 or
                sample.pressure not in ("normal", "warning", "critical")):
            raise TelemetryError("memory snapshot has invalid fields")
    except (TelemetryError, OSError, ValueError) as exc:
        return _blocked("memory_telemetry_unavailable", {"detail": str(exc)})

    required = policy["first_unit_headroom_bytes"] if running_units == 0 else policy["second_unit_headroom_bytes"]
    measurements = {
        "pressure": sample.pressure,
        "headroom_bytes": sample.headroom_bytes,
        "required_headroom_bytes": required,
        "swap_out_bytes_per_second": None,
    }
    if sample.pressure in ("warning", "critical"):
        return _blocked("memory_pressure", measurements)
    if sample.headroom_bytes < required:
        return _blocked("insufficient_memory_headroom", measurements)

    key = str(Path(state).resolve())
    now = time.monotonic()
    with _baseline_lock:
        previous = _swap_baselines.get(key)
        elapsed = None if previous is None else now - previous[0]
        if previous is None:
            _swap_baselines[key] = (now, sample.swap_out_pages)
        elif elapsed >= policy["swap_sample_min_seconds"]:
            prior_time, prior_pages = previous
            _swap_baselines[key] = (now, sample.swap_out_pages)
        else:
            prior_time, prior_pages = previous
    if previous is None or elapsed < policy["swap_sample_min_seconds"]:
        if elapsed is not None:
            measurements["swap_sample_age_seconds"] = max(0.0, elapsed)
        if running_units:
            return _blocked("swap_sample_too_soon", measurements)
        return None
    if elapsed <= 0 or sample.swap_out_pages < prior_pages:
        return _blocked("invalid_swap_counter_sample", measurements)
    rate = ((sample.swap_out_pages - prior_pages) * sample.page_size) / elapsed
    measurements["swap_out_bytes_per_second"] = rate
    measurements["swap_sample_age_seconds"] = elapsed
    if running_units and rate > policy["max_swap_out_bytes_per_second"]:
        return _blocked("high_swap_out_rate", measurements)
    return None
