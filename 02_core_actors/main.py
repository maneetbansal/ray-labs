import argparse
import random
import time
from dataclasses import dataclass
from statistics import mean
from typing import List, Tuple


import ray




# -----------------------------
# Workload generator
# -----------------------------


def make_workload(total: int, unique_keys: int, seed: int = 0) -> List[int]:
    """Create a list of integers with repeats to exercise caching.
    E.g., total=100, unique_keys=10 → 10% unique, 90% repeats.
    """
    rng = random.Random(seed)
    keys = list(range(unique_keys))
    return [rng.choice(keys) for _ in range(total)]


# -----------------------------
# Baseline: stateless tasks (no shared cache)
# -----------------------------


@ray.remote
def slow_square(i: int, delay: float) -> Tuple[str, int]:
    # Always pay the delay; no shared cache across workers
    time.sleep(delay)
    return ("miss", i * i)




def run_tasks(workload: List[int], delay: float) -> Tuple[List[int], float, int, int]:
    t0 = time.perf_counter()
    futures = [slow_square.remote(i, delay) for i in workload]
    results = ray.get(futures)
    hits = sum(1 for tag, _ in results if tag == "hit")
    misses = len(results) - hits
    values = [v for _, v in results]
    dt = time.perf_counter() - t0
    return values, dt, hits, misses


# -----------------------------
# Actors: stateful cache
# -----------------------------


@ray.remote
class SquareService:
    def __init__(self, delay: float):
        self.delay = delay
        self.cache = {}


    def get(self, i: int) -> Tuple[str, int]:
        if i in self.cache:
            return ("hit", self.cache[i])
        time.sleep(self.delay)
        val = i * i
        self.cache[i] = val
        return ("miss", val)




def run_single_actor(workload: List[int], delay: float) -> Tuple[List[int], float, int, int]:
    svc = SquareService.remote(delay)
    t0 = time.perf_counter()
    futures = [svc.get.remote(i) for i in workload]
    results = ray.get(futures)
    hits = sum(1 for tag, _ in results if tag == "hit")
    misses = len(results) - hits
    values = [v for _, v in results]
    dt = time.perf_counter() - t0
    return values, dt, hits, misses




def run_actor_pool(workload: List[int], delay: float, num_actors: int) -> Tuple[List[int], float, int, int]:
    # Shard cache by key → actor index = key % num_actors
    actors = [SquareService.remote(delay) for _ in range(num_actors)]
    t0 = time.perf_counter()
    futures = [actors[i % num_actors].get.remote(i) for i in workload]
    results = ray.get(futures)
    hits = sum(1 for tag, _ in results if tag == "hit")
    misses = len(results) - hits
    values = [v for _, v in results]
    dt = time.perf_counter() - t0
    return values, dt, hits, misses


# -----------------------------
# Benchmark harness
# -----------------------------


@dataclass
class Row:
    mode: str
    total: int
    unique: int
    delay: float
    sec: float
    hits: int
    misses: int




def pretty(row: Row) -> str:
    hit_rate = (row.hits / row.total * 100) if row.total else 0
    return (
    f"{row.mode:>14} | total={row.total:<6} unique={row.unique:<5} "
    f"delay={row.delay:.3f}s | time={row.sec:.3f}s | hits={row.hits:<5} "
    f"misses={row.misses:<5} | hit_rate={hit_rate:5.1f}%"
    )




def main():
    ap = argparse.ArgumentParser(description="Ray actors vs tasks: caching benchmark")
    ap.add_argument("--total", type=int, default=200, help="total requests")
    ap.add_argument("--unique", type=int, default=20, help="distinct keys in workload")
    ap.add_argument("--delay", type=float, default=0.05, help="simulated latency per miss")
    ap.add_argument("--actors", type=int, default=1, help="number of actors for the pool mode")
    args = ap.parse_args()


    ray.init(ignore_reinit_error=True)


    workload = make_workload(args.total, args.unique, seed=42)


    rows = []


    # 1) Stateless tasks baseline (no cache): expect zero hits
    _, t_tasks, h_tasks, m_tasks = run_tasks(workload, args.delay)
    rows.append(Row("tasks", args.total, args.unique, args.delay, t_tasks, h_tasks, m_tasks))


    # 2) Single actor (shared cache): expect many hits
    _, t_actor, h_actor, m_actor = run_single_actor(workload, args.delay)
    rows.append(Row("actor(1)", args.total, args.unique, args.delay, t_actor, h_actor, m_actor))


    # 3) Actor pool (sharded cache): parallel + cache, preserves hits via sharding
    if args.actors > 1:
        _, t_pool, h_pool, m_pool = run_actor_pool(workload, args.delay, args.actors)
        rows.append(Row(f"actor({args.actors})", args.total, args.unique, args.delay, t_pool, h_pool, m_pool))


    # Print table
    print("\nMode | Config | Results")
    print("-" * 86)
    for r in rows:
        print(pretty(r))


    # Quick sanity checks
    assert rows[0].hits == 0, "Stateless tasks shouldn't have cache hits"
    assert rows[1].hits >= rows[0].hits, "Actor should have >= hits than tasks"




if __name__ == "__main__":
    main()
