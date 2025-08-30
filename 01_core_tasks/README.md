# Lab: Ray Tasks vs Plain Python


**What you’ll learn**
- How to turn a slow loop into parallel Ray tasks.
- How to measure speedup and verify correctness.


## Run it
From your project root (`ray-labs`) with your venv active:


```bash
mkdir -p 01_core_tasks
# (Save main.py into 01_core_tasks/)
python 01_core_tasks/main.py -n 30 --delay 0.2 --repeats 3

## Try these tweaks

1. **CPU-bound work:** replace time.sleep(delay) with a small CPU task (e.g., compute primes up to 50_000) and observe smaller speedups (Python GIL!).

2. **Bigger concurrency:** increase -n.

3. **Overhead demo:** set --delay 0.01 and see Ray overhead dominate — a great lesson in grain size.

4. **Dashboard (optional):** in another terminal, run ray start --head and rerun the script to watch tasks in your browser at http://127.0.0.1:8265
