#!/usr/bin/env python3
"""Лабораторна робота 4, крок 4: серія захоплення задач у режимах skip / forupdate.

Запуск (з папки, де лежить step_6.py):
    python step4.py --mode skip      --tag s4_skip_a
    python step4.py --mode forupdate --tag s4_fu_a

Що робить (повторює Run-Series з кроку 3 і додає вимірювання кроку 4):
  1. TRUNCATE tasks, task_results; CLAIM_MODE і T_POLL_MS у Deployment; 5 свіжих подів.
  2. Знімає метрики воркерів (через API-сервер кластера, без Prometheus) ДО серії.
  3. Запускає генератор (300 задач, 100/с) і щосекунди знімає з бази:
     кількість queued/running/done і кількість сесій з wait_event_type = 'Lock'.
  4. У момент, коли черга стала порожньою, знімає метрики воркерів ще раз.
  5. Рахує D за таблицею і за журналами, p99 часу захоплення та кількість порожніх
     захоплень за різницею знімків (тобто лише за час від старту до спорожнення черги).
"""
import argparse, csv, json, os, re, subprocess, sys, time

NS = "default"
N_WORKERS = 5


def sh(args, inp=None, check=True):
    r = subprocess.run(args, input=inp, capture_output=True, text=True, encoding="utf-8")
    if check and r.returncode != 0:
        raise RuntimeError(f"{' '.join(args)}\n{r.stderr}")
    return r.stdout


def psql(sql):
    return sh(["kubectl", "exec", "-i", "postgres-0", "--", "sh", "-c",
               "psql -U $POSTGRES_USER -d $POSTGRES_DB -tA"], inp=sql).strip()


def worker_pods():
    return json.loads(sh(["kubectl", "get", "pods", "-l", "app=worker", "-o", "json"]))["items"]


def wait_workers(count):
    deadline = time.time() + 180
    while True:
        time.sleep(2)
        pods = worker_pods()
        term = sum(1 for p in pods if p["metadata"].get("deletionTimestamp"))
        ready = sum(1 for p in pods
                    if p["status"].get("containerStatuses") and p["status"]["containerStatuses"][0]["ready"])
        if len(pods) == count and term == 0 and ready == count:
            return [p["metadata"]["name"] for p in pods]
        if time.time() > deadline:
            raise RuntimeError(f"Очікувалось {count} готових подів, а є {len(pods)} (завершуються {term}, готові {ready})")


# ---------- метрики воркерів ----------
LINE = re.compile(r'^(\w+)(\{[^}]*\})?\s+([0-9.eE+\-]+|NaN|\+Inf)$')


def parse_metrics(text):
    """Повертає (порожні_захоплення, {le: накопичена_кількість}) для кроку claim."""
    empty = 0.0
    buckets = {}
    for line in text.splitlines():
        m = LINE.match(line.strip())
        if not m:
            continue
        name, labels, val = m.group(1), m.group(2) or "", float(m.group(3))
        if name == "worker_claims_total" and 'result="empty"' in labels:
            empty += val
        elif name == "worker_task_duration_seconds_bucket" and 'step="claim"' in labels:
            le = re.search(r'le="([^"]+)"', labels).group(1)
            le = float("inf") if le in ("+Inf", "Inf") else float(le)
            buckets[le] = buckets.get(le, 0.0) + val
    return empty, buckets


def snapshot(pods):
    empty, buckets = 0.0, {}
    for p in pods:
        txt = sh(["kubectl", "get", "--raw", f"/api/v1/namespaces/{NS}/pods/{p}:8000/proxy/metrics"])
        e, b = parse_metrics(txt)
        empty += e
        for le, v in b.items():
            buckets[le] = buckets.get(le, 0.0) + v
    return empty, buckets


def quantile(q, cum):
    """Як histogram_quantile у Prometheus: лінійна інтерполяція всередині кошика."""
    les = sorted(cum)
    total = cum[les[-1]]
    if total <= 0:
        return float("nan")
    rank = q * total
    prev_le, prev_c = 0.0, 0.0
    for le in les:
        if cum[le] >= rank:
            if le == float("inf"):
                return prev_le
            span = cum[le] - prev_c
            return le if span == 0 else prev_le + (le - prev_le) * (rank - prev_c) / span
        prev_le, prev_c = le, cum[le]
    return prev_le


def diff(b1, b0):
    return {le: b1.get(le, 0.0) - b0.get(le, 0.0) for le in b1}


# ---------- серія ----------
def run_series(a):
    psql("TRUNCATE tasks, task_results RESTART IDENTITY;")
    sh(["kubectl", "set", "env", "deployment/worker", f"CLAIM_MODE={a.mode}", f"T_POLL_MS={a.tpoll}"])
    sh(["kubectl", "scale", "deployment/worker", f"--replicas={N_WORKERS}"])
    sh(["kubectl", "rollout", "status", "deployment/worker", "--timeout=180s"])
    sh(["kubectl", "rollout", "restart", "deployment/worker"])
    sh(["kubectl", "rollout", "status", "deployment/worker", "--timeout=180s"])
    pods = wait_workers(N_WORKERS)
    time.sleep(5)

    snap0 = snapshot(pods)
    watcher, gen = None, None
    if a.preload:
        # 300 задач одним INSERT: черга одразу глибока, усі 5 воркерів змагаються за рядки.
        # Окремий сеанс psql з \watch 0.05 опитує pg_stat_activity ~20 разів за секунду.
        watcher = subprocess.Popen(
            ["kubectl", "exec", "-i", "postgres-0", "--", "sh", "-c",
             "psql -U $POSTGRES_USER -d $POSTGRES_DB -tA"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, encoding="utf-8")
        watcher.stdin.write("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock';\n\\watch 0.05\n")
        watcher.stdin.flush()
        time.sleep(2)
        psql('INSERT INTO tasks (record_id, seed) SELECT r."Id", (random()*2000000000)::int + 1 '
             'FROM (SELECT "Id" FROM "Implants" LIMIT 100) r, generate_series(1,3);')
    else:
        gen = subprocess.Popen([sys.executable, a.gen, "--mode", "tasks", "--rate", "100", "--duration", "3",
                                "--csv", f"{a.tag}.csv"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    t0 = time.time()
    samples, snap1, t_empty = [], None, None
    q = ("SELECT count(*) FILTER (WHERE status='queued'), count(*) FILTER (WHERE status='running'), "
         "count(*) FILTER (WHERE status='done'), count(*), "
         "(SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND pid <> pg_backend_pid()) FROM tasks;")
    while time.time() - t0 < 120:
        ts = time.time()
        queued, running, done, total, lock = (int(x) for x in psql(q).split("|"))
        samples.append((round(ts - t0, 1), queued, running, done, lock))
        if snap1 is None and queued == 0 and total == 300:
            snap1 = snapshot(pods)
            t_empty = ts - t0
        if total == 300 and queued == 0 and running == 0:
            break
        time.sleep(max(0.0, 1.0 - (time.time() - ts)))
    if gen:
        gen.wait(timeout=30)
    fast_lock = None
    if watcher:
        watcher.kill()
        out = watcher.stdout.read()
        vals = [int(x) for x in re.findall(r"^(\d+)$", out, flags=re.M)]
        fast_lock = (max(vals), len(vals)) if vals else (0, 0)
    time.sleep(2)

    n = int(psql("SELECT count(*) FROM tasks;"))
    rows = int(psql("SELECT count(*) FROM task_results;"))
    dup_tab = int(psql("SELECT count(*) FROM (SELECT task_id FROM task_results GROUP BY task_id HAVING count(*)>1) t;"))
    seen = int(psql("SELECT count(DISTINCT worker_id) FROM task_results;"))
    pods_end = len(worker_pods())
    logs = sh(["kubectl", "logs", "-l", "app=worker", "--tail=-1", "--max-log-requests=10"], check=False)
    ids = re.findall(r"^DONE task=(\d+)", logs, flags=re.M)
    counts = {}
    for i in ids:
        counts[i] = counts.get(i, 0) + 1
    dup_log = sum(1 for c in counts.values() if c > 1)
    lost = len(re.findall(r"^LOST task=", logs, flags=re.M))

    res = {
        "tag": a.tag, "mode": a.mode, "T_poll_ms": a.tpoll, "n": n, "rows_in_results": rows,
        "n_dup_table": dup_tab, "D_table": round(dup_tab / n, 4) if n else None,
        "DONE_in_logs": len(ids), "n_dup_logs": dup_log, "D_logs": round(dup_log / n, 4) if n else None,
        "LOST_in_logs": lost, "workers_seen": seen, "pods_at_end": pods_end,
        "VALID": seen <= N_WORKERS and pods_end == N_WORKERS and rows == len(ids) + 0 and n == 300,
        "max_lock_waiters": max((s[4] for s in samples), default=0),
        "queue_empty_after_s": round(t_empty, 1) if t_empty is not None else None,
    }
    if fast_lock:
        res["max_lock_fast"] = fast_lock[0]
        res["lock_samples"] = fast_lock[1]
    if snap1:
        e1, b1 = snap1
        d = diff(b1, snap0[1])
        res["claims_total"] = int(d[float("inf")])
        res["empty_claims"] = int(e1 - snap0[0])
        res["claim_p99_ms"] = round(quantile(0.99, d) * 1000, 2)
        res["claim_p50_ms"] = round(quantile(0.50, d) * 1000, 2)
    return res, samples


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["skip", "forupdate"], required=True)
    ap.add_argument("--tpoll", type=int, default=1)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--preload", action="store_true", help="300 задач одним INSERT замість генератора + швидкий семплер Lock")
    ap.add_argument("--gen", default=os.path.join("Лаб4", "step_6.py"))
    a = ap.parse_args()
    res, samples = run_series(a)
    print("\n=== Знімки щосекунди: t_с, queued, running, done, сесій_Lock ===")
    for s in samples:
        print(*s, sep="\t")
    print("\n=== Результат серії ===")
    for k, v in res.items():
        print(f"{k:20} {v}")
    new = not os.path.exists("step4_results.csv")
    with open("step4_results.csv", "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(res))
        if new:
            w.writeheader()
        w.writerow(res)
    with open(f"{a.tag}_samples.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["t_s", "queued", "running", "done", "lock_waiters"])
        w.writerows(samples)


if __name__ == "__main__":
    main()