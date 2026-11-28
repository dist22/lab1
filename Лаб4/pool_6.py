#!/usr/bin/env python3
"""Лабораторна робота 4, крок 6: пропускна здатність пулу X(W) для W = 1, 2, R.

Запуск (поруч зі step_4.py, з папки проєкту):
    python .\\Лаб4\\pool_6.py --workers 1
    python .\\Лаб4\\pool_6.py --workers 2
    python .\\Лаб4\\pool_6.py --workers 5

Що вимірює (одна серія = один прогін):
  * у чергу одним INSERT кладеться --tasks задач (за замовчуванням залежить від W, див. DEFAULT_TASKS);
  * X(W) = середня кількість задач, завершених за секунду, за останні 30 с до спорожнення черги
    (за finished_at, мінус остання неповна секунда); розкид = стандартне відхилення посекундної кількості;
  * p99 часу захоплення за гістограмою воркерів (різниця знімків метрик на початку й наприкінці);
  * транзакцій за секунду бази (pg_stat_database) і використання CPU пода бази (cgroup)
    за те саме 30-секундне вікно.
"""
import argparse, csv, math, os, re, statistics, time
from step_4 import sh, psql, worker_pods, wait_workers, snapshot, quantile, diff

DEFAULT_TASKS = {1: 6500, 2: 12000, 5: 22000}
WINDOW = 30


def window_stats(per_sec, window=WINDOW):
    """per_sec: {секунда_epoch: кількість}. Повертає (X, std, n_секунд, перша, остання)."""
    secs = sorted(per_sec)
    last = secs[-1]                    # остання секунда неповна: відкидаємо
    hi = last - 1
    lo = max(hi - window + 1, secs[0] + 1)  # першу неповну секунду теж відкидаємо
    vals = [per_sec.get(s, 0) for s in range(lo, hi + 1)]
    if len(vals) < 2:
        raise RuntimeError("Прогін закороткий для вікна вимірювання: збільште --tasks")
    return statistics.mean(vals), statistics.stdev(vals), len(vals), lo, hi


def rate_in_window(samples, key, lo, hi):
    """Середня швидкість зміни лічильника key за вікном [lo, hi] (epoch, секунди БД)."""
    pts = [s for s in samples if lo <= s["t"] <= hi + 1]
    if len(pts) < 2:
        return float("nan")
    return (pts[-1][key] - pts[0][key]) / (pts[-1]["t"] - pts[0]["t"])


STEP = re.compile(r'^worker_task_duration_seconds_(sum|count)\{step="(\w+)"\}\s+(\S+)$')


def step_totals(pods):
    """Сума й кількість спостережень гістограми за кроками, по всіх воркерах."""
    tot = {}
    for p in pods:
        txt = sh(["kubectl", "get", "--raw", f"/api/v1/namespaces/default/pods/{p}:8000/proxy/metrics"])
        for line in txt.splitlines():
            m = STEP.match(line.strip())
            if m:
                kind, step, val = m.groups()
                tot.setdefault(step, {"sum": 0.0, "count": 0.0})[kind] += float(val)
    return tot


def step_means_ms(t1, t0):
    out = {}
    for step in ("claim", "fetch", "process", "store"):
        if step in t1:
            ds = t1[step]["sum"] - t0.get(step, {"sum": 0.0})["sum"]
            dc = t1[step]["count"] - t0.get(step, {"count": 0.0})["count"]
            out[step] = round(1000 * ds / dc, 3) if dc > 0 else float("nan")
    return out


SAMPLE_SQL = (
    "SELECT extract(epoch from clock_timestamp()), "
    "count(*) FILTER (WHERE status='queued'), count(*) FILTER (WHERE status='running'), "
    "count(*) FILTER (WHERE status='done'), "
    "(SELECT xact_commit + xact_rollback FROM pg_stat_database WHERE datname = current_database()) "
    "FROM tasks;"
)
SAMPLE_CMD = ('psql -U $POSTGRES_USER -d $POSTGRES_DB -tAF"|"; '
              'grep usage_usec /sys/fs/cgroup/cpu.stat || '
              '(printf "usage_ns "; cat /sys/fs/cgroup/cpuacct/cpuacct.usage)')


def sample():
    out = sh(["kubectl", "exec", "-i", "postgres-0", "--", "sh", "-c", SAMPLE_CMD], inp=SAMPLE_SQL).strip().splitlines()
    t, q, r, d, x = out[0].split("|")
    kind, val = out[1].split()
    cpu_s = float(val) / (1e6 if kind == "usage_usec" else 1e9)  # секунд CPU
    return {"t": float(t), "queued": int(q), "running": int(r), "done": int(d), "xact": int(x), "cpu_s": cpu_s}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, required=True)
    ap.add_argument("--tasks", type=int, default=None)
    a = ap.parse_args()
    W = a.workers
    n_tasks = a.tasks or DEFAULT_TASKS.get(W, 3000 * W)

    psql("TRUNCATE tasks, task_results RESTART IDENTITY;")
    sh(["kubectl", "set", "env", "deployment/worker", "CLAIM_MODE=skip", "T_POLL_MS=10", "LEASE_SECONDS=15", "FAIL_RATE=0"])
    sh(["kubectl", "scale", "deployment/worker", f"--replicas={W}"])
    sh(["kubectl", "rollout", "status", "deployment/worker", "--timeout=180s"])
    sh(["kubectl", "rollout", "restart", "deployment/worker"])
    sh(["kubectl", "rollout", "status", "deployment/worker", "--timeout=180s"])
    pods = wait_workers(W)
    time.sleep(5)

    snap0 = snapshot(pods)
    steps0 = step_totals(pods)
    reps = max(1, math.ceil(n_tasks / 100))
    sql = ('INSERT INTO tasks (record_id, seed) SELECT r."Id", (random()*2000000000)::int + 1 '
           f'FROM (SELECT "Id" FROM "Implants" LIMIT 100) r, generate_series(1,{reps});')
    samples = [sample()]
    psql(sql)
    t0 = time.time()
    total = int(psql("SELECT count(*) FROM tasks;"))
    snap1 = None
    while time.time() - t0 < 600:
        ts = time.time()
        s = sample()
        samples.append(s)
        if snap1 is None and s["queued"] == 0:
            snap1 = snapshot(pods)
        if s["queued"] == 0 and s["running"] == 0:
            break
        time.sleep(max(0.0, 1.0 - (time.time() - ts)))
    steps1 = step_totals(pods)
    time.sleep(1)

    rows = psql("SELECT floor(extract(epoch from finished_at))::bigint, count(*) FROM tasks "
                "WHERE status='done' GROUP BY 1 ORDER BY 1;").splitlines()
    per_sec = {int(r.split("|")[0]): int(r.split("|")[1]) for r in rows}
    x, std, nsec, lo, hi = window_stats(per_sec)
    tx = rate_in_window(samples, "xact", lo, hi)
    cpu = rate_in_window(samples, "cpu_s", lo, hi) * 100  # % одного ядра
    n_done = int(psql("SELECT count(*) FROM tasks WHERE status='done';"))
    n_res = int(psql("SELECT count(*) FROM task_results;"))
    n_dup = int(psql("SELECT count(*) FROM (SELECT task_id FROM task_results GROUP BY task_id HAVING count(*)>1) t;"))
    n_a = int(psql("SELECT count(*) FROM tasks WHERE attempts > 1;"))

    res = {"W": W, "tasks": total, "done": n_done, "results": n_res, "dup": n_dup, "attempts_gt1": n_a,
           "window_s": nsec, "X": round(x, 2), "std": round(std, 2),
           "tx_per_s": round(tx, 1), "db_cpu_pct": round(cpu, 1),
           "run_s": round(max(per_sec) - min(per_sec) + 1, 1)}
    if snap1:
        d = diff(snap1[1], snap0[1])
        res["claim_p99_ms"] = round(quantile(0.99, d) * 1000, 2)
        res["claim_p50_ms"] = round(quantile(0.50, d) * 1000, 2)
    for k, v in step_means_ms(steps1, steps0).items():
        res[f"mean_{k}_ms"] = v
    print("\n=== Результат прогону W =", W, "===")
    for k, v in res.items():
        print(f"{k:14} {v}")
    print(f"\nПосекундні завершення у вікні ({lo}..{hi}): мін {min(per_sec.get(s,0) for s in range(lo,hi+1))}, "
          f"макс {max(per_sec.get(s,0) for s in range(lo,hi+1))}")
    new = not os.path.exists("step6_results.csv")
    with open("step6_results.csv", "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(res))
        if new:
            w.writeheader()
        w.writerow(res)
    with open(f"step6_W{W}_persec.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["epoch_s", "completed"])
        w.writerows(sorted(per_sec.items()))


if __name__ == "__main__":
    main()