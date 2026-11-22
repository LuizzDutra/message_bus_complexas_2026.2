"""Mede CPU/memoria do processo do Locust durante N segundos (results/ e ignorado)."""

from __future__ import annotations

import sys
import time

import psutil

duration = float(sys.argv[1]) if len(sys.argv) > 1 else 10.0
handles = {}
for proc in psutil.process_iter(["pid", "cmdline"]):
    try:
        cmd = " ".join(proc.info["cmdline"] or [])
    except psutil.Error:
        continue
    if "locust" in cmd and "locustfile" in cmd:
        handles[proc.pid] = proc

if not handles:
    print("nenhum processo do Locust encontrado")
    raise SystemExit(1)

for proc in handles.values():
    proc.cpu_percent(interval=None)  # primeira leitura vira baseline

samples = []
end = time.monotonic() + duration
while time.monotonic() < end:
    time.sleep(1)
    cpu = 0.0
    mem = 0
    for pid, proc in list(handles.items()):
        try:
            cpu += proc.cpu_percent(interval=None)
            mem += proc.memory_info().rss
        except psutil.NoSuchProcess:
            handles.pop(pid, None)
    samples.append((cpu, mem))

if not samples:
    print("sem amostras")
    raise SystemExit(1)

cpus = [sample[0] for sample in samples]
mems = [sample[1] for sample in samples]
print(
    f"amostras={len(samples)} cpu_media={sum(cpus) / len(cpus):.1f}% "
    f"cpu_pico={max(cpus):.1f}% mem_media={sum(mems) / len(mems) / 1024 / 1024:.1f}MB"
)
