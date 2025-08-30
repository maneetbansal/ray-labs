import argparse
import time
from statistics import mean


import ray


def cpu_work(limit: int = 50_000) -> int:
    # simple prime check up to `limit`
    primes = []
    for n in range(2, limit):
        is_prime = True
        for p in primes:
            if n % p == 0:
                is_prime = False
                break
            if p * p > n:
                break
        if is_prime:
            primes.append(n)
    return len(primes)

def serial_run(n: int, delay: float) -> tuple[list[int], float]:
    t0 = time.perf_counter()
    out = []
    for i in range(n):
        time.sleep(delay) # simulate I/O
        out.append(i * i)
        # out.append(cpu_work())
    dt = time.perf_counter() - t0
    return out, dt

@ray.remote
def slow_square(i: int, delay: float) -> int:
    time.sleep(delay) # simulate I/O
    return i * i
    # return cpu_work()




def ray_run(n: int, delay: float, num_concurrent: int | None = None) -> tuple[list[int], float]:
    # num_concurrent is optional; Ray will schedule as many as cores by default
    t0 = time.perf_counter()
    futures = [slow_square.remote(i, delay) for i in range(n)]
    results = ray.get(futures)
    dt = time.perf_counter() - t0
    return results, dt




def bench_once(n: int, delay: float) -> dict:
    serial_out, serial_t = serial_run(n, delay)
    ray_out, ray_t = ray_run(n, delay)
    assert serial_out == ray_out, "Serial and Ray results differ!"
    speedup = serial_t / ray_t if ray_t > 0 else float("inf")
    return {
        "n": n,
        "delay": delay,
        "serial_sec": round(serial_t, 3),
        "ray_sec": round(ray_t, 3),
        "speedup_x": round(speedup, 2),
    }


def main():
    parser = argparse.ArgumentParser(description="Ray tasks speedup demo")
    parser.add_argument("-n", type=int, default=20, help="number of tasks")
    parser.add_argument("--delay", type=float, default=0.2, help="seconds per task (simulated I/O)")
    parser.add_argument("--repeats", type=int, default=3, help="repeat the benchmark and average")
    args = parser.parse_args()


    # Start Ray locally
    ray.init(ignore_reinit_error=True)


    rows = []
    for _ in range(args.repeats):
        rows.append(bench_once(args.n, args.delay))


    avg_serial = mean(r["serial_sec"] for r in rows)
    avg_ray = mean(r["ray_sec"] for r in rows)
    speedup = avg_serial / avg_ray if avg_ray > 0 else float("inf")


    print("\nResults (averaged):")
    print(f" tasks : {args.n}")
    print(f" per-task delay : {args.delay:.3f}s")
    print(f" serial time : {avg_serial:.3f}s")
    print(f" ray time : {avg_ray:.3f}s")
    print(f" speedup : {speedup:.2f}x")


    # Quick correctness check
    assert speedup >= 1.0 or args.delay < 0.02, "Expected some speedup for I/O-like delays"




if __name__ == "__main__":
    main()
