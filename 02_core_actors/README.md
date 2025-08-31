# Lab: Ray Actors — Shared State & Caching


**What you’ll learn**
- Why **actors** exist: to keep state (e.g., caches, connections) across calls.
- The difference between stateless tasks vs. a stateful service.
- How to use an **actor pool** to get concurrency *and* keep cache benefits (by sharding keys).


## Run it
From `ray-labs` with your venv active:


```bash
python 02_core_actors/main.py --total 400 --unique 20 --delay 0.05 --actors 4
