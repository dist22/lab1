#!/usr/bin/env python3
"""Лабораторна робота 4, крок 10 (вимога Д1): захоплення в порядку priority DESC, created_at.

Запуск (поруч зі step_4.py, pool_6.py, з папки проєкту):
    python .\\Лаб4\\priority_10.py --order priority --tag s10p      # основний прогін
    python .\\Лаб4\\priority_10.py --order fifo     --tag s10f      # контроль: той самий потік без пріоритетів

Прогін: R = 5 воркерів, задачі трьох пріоритетів створюються порівну з інтенсивністю 1,3 * X(R)
протягом --duration с (за замовчуванням 120). Задачі додаються безпосередньо в базу: один постійний
psql-сеанс отримує INSERT кожні ~50 мс; пріоритети чергуються 1,2,3,1,2,3... Після кінця генерації
скрипт чекає спорожнення черги й рахує W_q = started_at - created_at окремо за кожним пріоритетом:
кількість, середнє, p50, p95, p99, максимум. Додатково записує довжину черги за пріоритетами
щосекунди, будує діаграму (черга за пріоритетами і середній W_q за часом створення).
Порядок захоплення задає змінна PRIORITY_ORDER воркера (1 - priority DESC, created_at; 0 - лише created_at).
"""
import argparse, csv, json, random, subprocess, sys, threading, time
from step_4 import sh, psql, wait_workers

R = 5
PSQL = 'psql -U $POSTGRES_USER -d $POSTGRES_DB -tAF"|"'
SAMPLE_SQL = ("SELECT extract(epoch from clock_timestamp()), "
              "count(*) FILTER (WHERE status='queued' AND priority=1), "
              "count(*) FILTER (WHERE status='queued' AND priority=2), "
              "count(*) FILTER (WHERE status='queued' AND priority=3), "
              "count(*) FILTER (WHERE status='running'), count(*) FILTER (WHERE status='done'), count(*) FROM tasks;")


def generator(rate, duration, ids, tag, state):
    p = subprocess.Popen(["kubectl", "exec", "-i", "postgres-0", "--", "sh", "-c", PSQL + " -q"], stdin=subprocess.PIPE,
                         stdout=subprocess.DEVNULL, stderr=open(f"{tag}_gen.log", "w", encoding="utf-8"),
                         text=True, encoding="utf-8")
    t0 = time.time()
    state["t_start"] = t0
    sent = 0
    while True:
        el = time.time() - t0
        if el >= duration:
            break
        k = int(rate * el) - sent
        if k > 0:
            rows = ",".join(f"('{ids[(sent + i) % len(ids)]}',{random.randint(1, 2000000000)},{(sent + i) % 3 + 1})"
                            for i in range(k))
            p.stdin.write(f"INSERT INTO tasks (record_id, seed, priority) VALUES {rows};\n")
            p.stdin.flush()
            sent += k
        time.sleep(0.05)
    p.stdin.close()
    p.wait(timeout=60)
    state["sent"] = sent
    state["t_end"] = time.time()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--order", choices=["priority", "fifo"], default="priority")
    ap.add_argument("--factor", type=float, default=1.3)
    ap.add_argument("--duration", type=int, default=120)
    ap.add_argument("--xr", type=float, default=464.63)
    ap.add_argument("--tag", required=True)
    a = ap.parse_args()
    rate = round(a.factor * a.xr, 2)

    col = psql("SELECT count(*) FROM information_schema.columns WHERE table_name='tasks' AND column_name='priority';")
    if col.strip() != "1":
        sys.exit("У таблиці tasks немає поля priority: виконайте migrate_10.sql")
    ids = [x for x in psql('SELECT "Id" FROM "Implants" LIMIT 100;').splitlines() if x.strip()]
    psql("TRUNCATE tasks, task_results RESTART IDENTITY;")
    sh(["kubectl", "set", "env", "deployment/worker", "CLAIM_MODE=skip", "T_POLL_MS=10", "LEASE_SECONDS=15", "FAIL_RATE=0",
        f"PRIORITY_ORDER={'1' if a.order == 'priority' else '0'}"])
    sh(["kubectl", "scale", "deployment/worker", f"--replicas={R}"])
    sh(["kubectl", "rollout", "restart", "deployment/worker"])
    sh(["kubectl", "rollout", "status", "deployment/worker", "--timeout=180s"])
    wait_workers(R)
    time.sleep(5)
    print(f"Порядок захоплення: {a.order}; інтенсивність {a.factor} * {a.xr} = {rate} задач/с, {a.duration} с, ids = {len(ids)}")

    state = {}
    th = threading.Thread(target=generator, args=(rate, a.duration, ids, a.tag, state), daemon=True)
    th.start()
    samples, gen_done = [], None
    t_wall0 = time.time()
    while time.time() - t_wall0 < a.duration + 900:
        ts = time.time()
        out = sh(["kubectl", "exec", "-i", "postgres-0", "--", "sh", "-c", PSQL], inp=SAMPLE_SQL).strip().split("|")
        s = {"t": float(out[0]), "q1": int(out[1]), "q2": int(out[2]), "q3": int(out[3]), "running": int(out[4]),
             "done": int(out[5]), "total": int(out[6])}
        samples.append(s)
        if gen_done is None and not th.is_alive():
            gen_done = ts
        if gen_done and s["q1"] + s["q2"] + s["q3"] == 0 and s["running"] == 0:
            break
        time.sleep(max(0.0, 1.0 - (time.time() - ts)))
    th.join(timeout=60)
    time.sleep(1)

    t0 = float(psql("SELECT extract(epoch from min(created_at)) FROM tasks;"))
    end_gen = t0 + a.duration
    res = {"order": a.order, "rate": rate, "duration_s": a.duration, "created": int(psql("SELECT count(*) FROM tasks;")),
           "done": int(psql("SELECT count(*) FROM tasks WHERE status='done';")),
           "failed": int(psql("SELECT count(*) FROM tasks WHERE status='failed';")),
           "results": int(psql("SELECT count(*) FROM task_results;")),
           "attempts_gt1": int(psql("SELECT count(*) FROM tasks WHERE attempts > 1;")),
           "X_during_generation": round(int(psql(f"SELECT count(*) FROM tasks WHERE finished_at < to_timestamp({end_gen});")) / a.duration, 1),
           "X_R_no_priority": a.xr}
    before = [s for s in samples if s["t"] <= end_gen]
    if before:
        res["queue_at_end_of_generation"] = {"p1": before[-1]["q1"], "p2": before[-1]["q2"], "p3": before[-1]["q3"]}
    rows = psql("SELECT priority, count(*), avg(w), percentile_cont(0.5) WITHIN GROUP (ORDER BY w), "
                "percentile_cont(0.95) WITHIN GROUP (ORDER BY w), percentile_cont(0.99) WITHIN GROUP (ORDER BY w), max(w) "
                "FROM (SELECT priority, extract(epoch from started_at - created_at) AS w FROM tasks) x "
                "GROUP BY priority ORDER BY priority DESC;").splitlines()
    wq = {}
    for r in rows:
        pr, n, mean, p50, p95, p99, mx = r.split("|")
        wq[int(pr)] = {"n": int(n), "mean_s": round(float(mean), 3), "p50_s": round(float(p50), 3),
                       "p95_s": round(float(p95), 3), "p99_s": round(float(p99), 3), "max_s": round(float(mx), 3)}
    res["W_q"] = wq
    bk = psql(f"SELECT priority, floor(extract(epoch from created_at) - {t0})::int / 5 * 5 AS b, avg(extract(epoch from started_at - created_at)) "
              "FROM tasks GROUP BY 1, 2 ORDER BY 1, 2;").splitlines()
    series = {}
    for r in bk:
        pr, b, w = r.split("|")
        series.setdefault(int(pr), []).append((int(b), float(w)))

    print("\n=== Результат прогону ===")
    for k, v in res.items():
        if k != "W_q":
            print(f"{k:28} {v}")
    print("\nW_q за пріоритетами, с (пріоритет: n, середнє, p50, p95, p99, макс):")
    for pr in sorted(wq, reverse=True):
        w = wq[pr]
        print(f"  {pr}: {w['n']:6d}  {w['mean_s']:9.3f}  {w['p50_s']:9.3f}  {w['p95_s']:9.3f}  {w['p99_s']:9.3f}  {w['max_s']:9.3f}")
    json.dump({**res, "W_q_series_5s": series}, open(f"{a.tag}_result.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    with open(f"{a.tag}_samples.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["t_rel_s", "queued_p1", "queued_p2", "queued_p3", "running", "done"])
        for s in samples:
            w.writerow([round(s["t"] - t0, 1), s["q1"], s["q2"], s["q3"], s["running"], s["done"]])
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        col = {1: "#c0392b", 2: "#e69f00", 3: "#1f4e79"}
        fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(8, 6), sharex=True)
        tt = [s["t"] - t0 for s in samples]
        for pr, key in ((3, "q3"), (2, "q2"), (1, "q1")):
            ax1.plot(tt, [s[key] for s in samples], color=col[pr], label=f"пріоритет {pr}")
        ax1.set_ylabel("задач у черзі"); ax1.legend(); ax1.grid(alpha=.3)
        for pr in (3, 2, 1):
            if pr in series:
                ax2.plot([b + 2.5 for b, _ in series[pr]], [w for _, w in series[pr]], color=col[pr], label=f"пріоритет {pr}")
        ax2.set_ylabel("середній W_q, с (за часом створення)"); ax2.set_xlabel("час від початку генерації, с")
        ax2.grid(alpha=.3); ax2.legend()
        for ax in (ax1, ax2):
            ax.axvline(a.duration, color="black", linestyle="--")
        ax1.text(a.duration + 1, ax1.get_ylim()[1] * 0.9, "кінець генерації", fontsize=9)
        fig.tight_layout(); fig.savefig(f"{a.tag}_chart.png", dpi=160)
        print(f"\nДіаграму збережено: {a.tag}_chart.png")
    except ImportError:
        print("matplotlib не встановлено: діаграму не побудовано")
    sh(["kubectl", "set", "env", "deployment/worker", "PRIORITY_ORDER=1"])


if __name__ == "__main__":
    main()