#!/usr/bin/env python3
"""Лабораторна робота 4, крок 7: закон Літтла для черги.

Запуск (поруч зі step_4.py, pool_6.py і step_6.py, з папки проєкту):
    python .\\Лаб4\\little_7.py --factor 0.7 --duration 180 --window 120 --tag s7a
    python .\\Лаб4\\little_7.py --factor 1.3 --duration 120 --window 0   --tag s7b

Інтенсивність генератора = factor * X(R); X(R) за замовчуванням 464.63 задач/с (крок 6).
Скрипт: готує R = 5 воркерів, запускає генератор, щосекунди знімає довжину черги (за базою і за
вимірювачем tasks_queued сервісу web), після кінця генерації чекає спорожнення черги й рахує:
  * lambda       = кількість задач, створених у вікні (останні --window с генерації), / --window;
  * W_q          = середнє started_at - created_at за задачами, створеними в цьому вікні;
  * L_q          = середнє tasks_queued у вікні (за web-вимірювачем і за базою);
  * lambda * W_q і розбіжність з L_q, %;
  * довжина черги на кінець генерації і W_q за першими й останніми 100 задачами.
"""
import argparse, csv, json, re, statistics, subprocess, sys, time, os
from step_4 import sh, psql, wait_workers
from pool_6 import sample

R = 5


def web_pod():
    items = json.loads(sh(["kubectl", "get", "pods", "-o", "json"]))["items"]
    for p in items:
        n = p["metadata"]["name"]
        if n.startswith("web-") and not p["metadata"].get("deletionTimestamp") and p["status"].get("phase") == "Running":
            c = p["spec"]["containers"][0]
            return n, (c["ports"][0]["containerPort"] if c.get("ports") else 8080)
    raise RuntimeError("Не знайдено запущений под web-*")


def gauge(pod, port, name="tasks_queued"):
    txt = sh(["kubectl", "get", "--raw", f"/api/v1/namespaces/default/pods/{pod}:{port}/proxy/metrics"])
    m = re.search(rf"^{name}\s+(\S+)", txt, re.M)
    return float(m.group(1)) if m else float("nan")


def window_mean(samples, key, lo, hi):
    v = [s[key] for s in samples if lo <= s["t"] < hi and s[key] == s[key]]
    return statistics.mean(v) if v else float("nan")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--factor", type=float, required=True)
    ap.add_argument("--duration", type=int, required=True)
    ap.add_argument("--window", type=int, default=0, help="вікно вимірювання (останні N с генерації); 0 = без вікна")
    ap.add_argument("--xr", type=float, default=464.63)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--gen", default=os.path.join("Лаб4", "step_6.py"))
    a = ap.parse_args()
    rate = round(a.factor * a.xr, 2)

    psql("TRUNCATE tasks, task_results RESTART IDENTITY;")
    sh(["kubectl", "set", "env", "deployment/worker", "CLAIM_MODE=skip", "T_POLL_MS=10", "LEASE_SECONDS=15", "FAIL_RATE=0"])
    sh(["kubectl", "scale", "deployment/worker", f"--replicas={R}"])
    sh(["kubectl", "rollout", "status", "deployment/worker", "--timeout=180s"])
    sh(["kubectl", "rollout", "restart", "deployment/worker"])
    sh(["kubectl", "rollout", "status", "deployment/worker", "--timeout=180s"])
    wait_workers(R)
    wpod, wport = web_pod()
    print(f"web-под для вимірювача: {wpod}:{wport}; tasks_queued зараз = {gauge(wpod, wport)}")
    print(f"Інтенсивність {a.factor} * {a.xr} = {rate} задач/с, тривалість {a.duration} с")
    time.sleep(5)

    gen = subprocess.Popen([sys.executable, a.gen, "--mode", "tasks", "--rate", str(rate), "--duration", str(a.duration),
                            "--csv", f"{a.tag}.csv"], stdout=open(f"{a.tag}_gen.log", "w", encoding="utf-8"),
                           stderr=subprocess.STDOUT)
    samples = []
    t_wall0 = time.time()
    gen_done_at = None
    while time.time() - t_wall0 < a.duration + 900:
        ts = time.time()
        s = sample()
        s["gauge"] = gauge(wpod, wport)
        samples.append(s)
        if gen.poll() is not None and gen_done_at is None:
            gen_done_at = ts
        if gen_done_at and s["queued"] == 0 and s["running"] == 0:
            break
        time.sleep(max(0.0, 1.0 - (time.time() - ts)))
    gen.wait(timeout=60)
    time.sleep(1)

    t0, t1, n_total = psql("SELECT extract(epoch from min(created_at)), extract(epoch from max(created_at)), count(*) FROM tasks;").split("|")
    t0, t1, n_total = float(t0), float(t1), int(n_total)
    end_gen = t0 + a.duration
    res = {"tag": a.tag, "factor": a.factor, "rate_target": rate, "duration_s": a.duration, "created_total": n_total,
           "rate_achieved": round(n_total / max(t1 - t0, 1e-9), 1)}
    # довжина черги на кінець генерації: останній знімок не пізніше end_gen
    before = [s for s in samples if s["t"] <= end_gen]
    if before:
        res["queue_end_db"] = before[-1]["queued"]
        res["queue_end_gauge"] = before[-1]["gauge"]
    if a.window:
        lo, hi = end_gen - a.window, end_gen
        cnt, wq, nnull = psql(
            f"SELECT count(*), avg(extract(epoch from started_at - created_at)), count(*) FILTER (WHERE started_at IS NULL) "
            f"FROM tasks WHERE created_at >= to_timestamp({lo}) AND created_at < to_timestamp({hi});").split("|")
        cnt, wq = int(cnt), float(wq)
        lam = cnt / a.window
        lq_g = window_mean(samples, "gauge", lo, hi)
        lq_d = window_mean(samples, "queued", lo, hi)
        res.update({"window_s": a.window, "created_in_window": cnt, "lambda": round(lam, 2), "W_q_s": round(wq, 5),
                    "lambda_Wq": round(lam * wq, 2), "Lq_gauge": round(lq_g, 2), "Lq_db": round(lq_d, 2),
                    "diff_gauge_pct": round(100 * (lq_g - lam * wq) / (lam * wq), 1),
                    "diff_db_pct": round(100 * (lq_d - lam * wq) / (lam * wq), 1), "unstarted": int(nnull)})
    first = float(psql("SELECT avg(w) FROM (SELECT extract(epoch from started_at - created_at) w FROM tasks "
                       "ORDER BY created_at, id LIMIT 100) x;"))
    last = float(psql("SELECT avg(w) FROM (SELECT extract(epoch from started_at - created_at) w FROM tasks "
                      "ORDER BY created_at DESC, id DESC LIMIT 100) x;"))
    res["Wq_first100_s"] = round(first, 4)
    res["Wq_last100_s"] = round(last, 4)
    done_gen = int(psql(f"SELECT count(*) FROM tasks WHERE finished_at < to_timestamp({end_gen});"))
    res["X_during_generation"] = round(done_gen / a.duration, 1)
    res["done_total"] = int(psql("SELECT count(*) FROM tasks WHERE status='done';"))
    res["results_total"] = int(psql("SELECT count(*) FROM task_results;"))
    res["attempts_gt1"] = int(psql("SELECT count(*) FROM tasks WHERE attempts > 1;"))

    print("\n=== Результат прогону ===")
    for k, v in res.items():
        print(f"{k:22} {v}")
    with open(f"{a.tag}_samples.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["t_rel_s", "queued_db", "queued_gauge", "running", "done"])
        for s in samples:
            w.writerow([round(s["t"] - t0, 1), s["queued"], s["gauge"], s["running"], s["done"]])
    json.dump(res, open(f"{a.tag}_result.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    # журнал генератора може бути в кодуванні консолі Windows (cp1251/cp866): читаємо з підстановкою
    print("\nРядки журналу генератора:")
    print(open(f"{a.tag}_gen.log", "rb").read().decode("utf-8", errors="replace")[-600:])


if __name__ == "__main__":
    main()