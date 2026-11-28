#!/usr/bin/env python3
"""Лабораторна робота 4, крок 9: FAIL_RATE = 0,15 і сценарій відмови Ф1 (варіант 23).

Запуск (поруч зі step_4.py, pool_6.py, step_6.py, з папки проєкту):
    python .\\Лаб4\\fail_9.py

Сценарій: 5 воркерів, FAIL_RATE=0.15, генератор 0,7 * X(R) протягом --duration с (300);
на --scenario-at секунді (150) видаляється под воркера командою
kubectl delete pod --grace-period=0 --force (Ф1). Скрипт записує:
  * RESTARTS подів воркерів; розподіл задач за attempts; частки attempts > 1 і failed;
  * задач з більше ніж одним результатом; X у прогоні;
  * для Ф1: задачі, що були в обробці в видаленого воркера (status = running, worker_id = ім'я пода),
    час від видалення до повернення в чергу, їхні attempts, воркер, що завершив, кількість результатів;
  * діаграму s9_chart.png (tasks_queued, tasks_running, завершені за секунду, момент сценарію).
Наприкінці FAIL_RATE повертається до 0.
"""
import argparse, csv, json, os, subprocess, sys, threading, time
from step_4 import sh, psql
from pool_6 import sample

R = 5


def running_pods():
    items = json.loads(sh(["kubectl", "get", "pods", "-l", "app=worker", "-o", "json"]))["items"]
    out = []
    for p in items:
        cs = (p["status"].get("containerStatuses") or [{}])[0]
        if p["metadata"].get("deletionTimestamp"):
            continue
        if "running" in (cs.get("state") or {}):
            out.append(p["metadata"]["name"])
    return out


def scenario(a, ctx):
    """Ф1: видалити под воркера під час обробки й простежити за його задачами."""
    holders = psql("SELECT worker_id, count(*) FROM tasks WHERE status='running' GROUP BY worker_id ORDER BY 2 DESC;")
    held = {r.split("|")[0]: int(r.split("|")[1]) for r in holders.splitlines() if r}
    alive = running_pods()
    cand = [p for p in alive if p in held] or list(held)[:1] or alive[:1]
    if not cand:
        ctx["error"] = "немає воркера для видалення"
        return
    pod = cand[0]
    # kubectl delete --grace-period=0 --force прибирає под з API одразу, але kubelet усе одно спершу надсилає
    # SIGTERM і лише через ~2 с SIGKILL; воркер (крок 8) за SIGTERM дообробляє задачу й виходить чисто, тому
    # осиротілих задач не лишається. Щоб відтворити різке вбивство процесу посеред обробки, перед командою
    # видалення процесу контейнера надсилається SIGKILL з вузла кластера (постійний shell відкривається наперед).
    killer = None
    if a.hard_kill:
        try:
            p_ = json.loads(sh(["kubectl", "get", "pod", pod, "-o", "json"]))
            node = p_["spec"]["nodeName"]
            cid = p_["status"]["containerStatuses"][0]["containerID"].split("//")[-1]
            pid = sh(["docker", "exec", node, "crictl", "inspect", "--output", "go-template",
                      "--template", "{{.info.pid}}", cid]).strip()
            killer = subprocess.Popen(["docker", "exec", "-i", node, "sh"], stdin=subprocess.PIPE,
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, text=True)
            time.sleep(1.5)
            ctx["kill_method"] = f"docker exec {node}: kill -9 {pid}, далі kubectl delete --grace-period=0 --force"
        except Exception as e:
            ctx["kill_method"] = f"SIGKILL з вузла не вдався ({e}); лише kubectl delete"
            killer = None
    t_del_db = float(psql("SELECT extract(epoch from clock_timestamp());"))
    if killer:
        killer.stdin.write(f"kill -9 {pid}\n")
        killer.stdin.flush()
    sh(["kubectl", "delete", "pod", pod, "--grace-period=0", "--force"], check=False)
    t_del = time.time()
    if killer:
        try:
            killer.stdin.close()
        except Exception:
            pass
    # обробка однієї задачі триває ~10 мс, тому через 1,5 с у статусі running з worker_id = видалений под
    # залишаються лише задачі, які він не встиг завершити (їх поверне reaper після спливу lease)
    time.sleep(1.5)
    rows = psql(f"SELECT id, attempts, token, extract(epoch from lease_until) FROM tasks "
                f"WHERE status='running' AND worker_id='{pod}' ORDER BY id;")
    tasks = {}
    for r in rows.splitlines():
        i, at, tok, lease = r.split("|")
        tasks[int(i)] = {"attempts0": int(at), "token0": int(tok), "lease_until": float(lease)}
    ctx.update({"pod": pod, "t_del_db": t_del_db, "tasks": tasks, "pod_was_running": pod in alive})
    ids = ",".join(map(str, tasks)) or "0"
    deadline = time.time() + 120
    while time.time() < deadline and tasks:
        rows = psql(f"SELECT id, status, attempts, token, worker_id FROM tasks WHERE id IN ({ids}) ORDER BY id;")
        now = time.time() - t_del
        left = 0
        for r in rows.splitlines():
            i, st, at, tok, w = r.split("|")
            t = tasks[int(i)]
            t.update({"status": st, "attempts": int(at), "token": int(tok), "worker": w})
            if "t_back" not in t and (st != "running" or int(at) > t["attempts0"]):
                t["t_back"] = round(now, 1)
            if st not in ("done", "failed"):
                left += 1
        if left == 0:
            break
        time.sleep(0.3)
    for i, t in tasks.items():
        t["results"] = int(psql(f"SELECT count(*) FROM task_results WHERE task_id={i};"))
        t["result_worker"] = psql(f"SELECT coalesce(max(worker_id),'') FROM task_results WHERE task_id={i};")
        t["expected_back_s"] = round(t["lease_until"] - t_del_db, 1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--xr", type=float, default=464.63)
    ap.add_argument("--duration", type=int, default=300)
    ap.add_argument("--scenario-at", type=int, default=150)
    ap.add_argument("--fail-rate", default="0.15")
    ap.add_argument("--no-hard-kill", dest="hard_kill", action="store_false", help="не надсилати SIGKILL з вузла перед видаленням пода")
    ap.add_argument("--tag", default="s9", help="префікс імен вихідних файлів")
    ap.add_argument("--gen", default=os.path.join("Лаб4", "step_6.py"))
    a = ap.parse_args()
    rate = round(0.7 * a.xr, 2)

    psql("TRUNCATE tasks, task_results RESTART IDENTITY;")
    sh(["kubectl", "set", "env", "deployment/worker", "CLAIM_MODE=skip", "T_POLL_MS=10", "LEASE_SECONDS=15",
        f"FAIL_RATE={a.fail_rate}"])
    sh(["kubectl", "scale", "deployment/worker", f"--replicas={R}"])
    sh(["kubectl", "rollout", "restart", "deployment/worker"])
    sh(["kubectl", "rollout", "status", "deployment/worker", "--timeout=90s"], check=False)
    time.sleep(5)

    print(f"FAIL_RATE={a.fail_rate}; генератор {rate} задач/с, {a.duration} с; Ф1 на {a.scenario_at}-й секунді")
    gen = subprocess.Popen([sys.executable, a.gen, "--mode", "tasks", "--rate", str(rate), "--duration", str(a.duration),
                            "--csv", f"{a.tag}.csv"], stdout=open(f"{a.tag}_gen.log", "w", encoding="utf-8"), stderr=subprocess.STDOUT)
    wall0 = time.time()
    ctx, th, scen_t_db = {}, None, None
    samples = []
    while time.time() - wall0 < a.duration + 15:
        ts = time.time()
        s = sample()
        samples.append(s)
        if th is None and ts - wall0 >= a.scenario_at:
            scen_t_db = s["t"]
            th = threading.Thread(target=scenario, args=(a, ctx), daemon=True)
            th.start()
        if gen.poll() is not None and ts - wall0 >= a.duration:
            break
        time.sleep(max(0.0, 1.0 - (time.time() - ts)))
    gen.wait(timeout=60)
    t_gen_end = time.time()
    drain_deadline = time.time() + 180
    while time.time() < drain_deadline:      # чекаємо спорожнення черги (у режимі падінь воно може не настати)
        s = sample()
        samples.append(s)
        if s["queued"] == 0 and s["running"] == 0:
            break
        time.sleep(1)
    if th:
        th.join(timeout=150)
    time.sleep(2)

    t0 = float(psql("SELECT extract(epoch from min(created_at)) FROM tasks;"))
    created = int(psql("SELECT count(*) FROM tasks;"))
    dist = {int(r.split("|")[0]): int(r.split("|")[1]) for r in
            psql("SELECT attempts, count(*) FROM tasks GROUP BY attempts ORDER BY attempts;").splitlines()}
    started = sum(v for k, v in dist.items() if k >= 1)
    gt1 = sum(v for k, v in dist.items() if k > 1)
    done = int(psql("SELECT count(*) FROM tasks WHERE status='done';"))
    queued_end = int(psql("SELECT count(*) FROM tasks WHERE status='queued';"))
    done_gen = int(psql(f"SELECT count(*) FROM tasks WHERE finished_at < to_timestamp({t0 + a.duration});"))
    failed = int(psql("SELECT count(*) FROM tasks WHERE status='failed';"))
    running = int(psql("SELECT count(*) FROM tasks WHERE status='running';"))
    multi = int(psql("SELECT count(*) FROM (SELECT task_id FROM task_results GROUP BY task_id HAVING count(*)>1) t;"))
    pods_txt = sh(["kubectl", "get", "pods", "-l", "app=worker"])
    pods = json.loads(sh(["kubectl", "get", "pods", "-l", "app=worker", "-o", "json"]))["items"]
    restarts = {p["metadata"]["name"]: sum(c.get("restartCount", 0) for c in (p["status"].get("containerStatuses") or []))
                for p in pods}
    per_sec = {int(r.split("|")[0]): int(r.split("|")[1]) for r in psql(
        "SELECT floor(extract(epoch from finished_at))::bigint, count(*) FROM tasks "
        "WHERE finished_at IS NOT NULL GROUP BY 1 ORDER BY 1;").splitlines() if r}

    res = {"fail_rate": a.fail_rate, "rate": rate, "duration_s": a.duration, "created": created,
           "started_attempts_ge1": started, "attempts_distribution": dist,
           "share_attempts_gt1": round(gt1 / started, 4) if started else None, "f": float(a.fail_rate),
           "failed": failed, "share_failed_of_started": round(failed / started, 5) if started else None,
           "f_cubed": round(float(a.fail_rate) ** 3, 5), "done": done, "queued_at_end": queued_end, "done_during_generation": done_gen, "running_at_end": running,
           "tasks_with_gt1_result": multi, "X_run_done_per_s": round(done_gen / a.duration, 2), "X_R_no_crash": a.xr,
           "restarts_current_pods": restarts, "restarts_sum": sum(restarts.values())}
    print("\n=== kubectl get pods (кінець прогону) ===")
    print(pods_txt)
    print("=== Результат ===")
    for k, v in res.items():
        print(f"{k:26} {v}")
    print("\n=== Сценарій Ф1 ===")
    if ctx.get("error"):
        print(ctx["error"])
    else:
        print(f"видалено под {ctx.get('pod')} (на момент видалення працював: {ctx.get('pod_was_running')}); {ctx.get('kill_method', '')}")
        for i, t in ctx.get("tasks", {}).items():
            print(f"  задача {i}: attempts {t['attempts0']} -> {t.get('attempts')}, token {t['token0']} -> {t.get('token')}, "
                  f"повернення в чергу через {t.get('t_back')} с (очікувано за lease: {t['expected_back_s']} с), "
                  f"статус {t.get('status')}, завершив {t.get('result_worker') or '-'}, результатів {t['results']}")
        if not ctx.get("tasks"):
            print("  у видаленого воркера не було задач у статусі running (повторіть запуск)")
    json.dump({**res, "scenario": ctx}, open(f"{a.tag}_result.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=str)
    with open(f"{a.tag}_samples.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["t_rel_s", "queued", "running", "done"])
        for s in samples:
            w.writerow([round(s["t"] - t0, 1), s["queued"], s["running"], s["done"]])

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(8, 6), sharex=True)
        tt = [s["t"] - t0 for s in samples]
        ax1.plot(tt, [s["queued"] for s in samples], label="tasks_queued", color="#1f4e79")
        ax1.plot(tt, [s["running"] for s in samples], label="tasks_running", color="#c0392b")
        ax1.set_ylabel("задач"); ax1.legend(); ax1.grid(alpha=.3)
        xs = list(range(int(t0), int(t0) + a.duration + 15))
        ax2.bar([x - t0 for x in xs], [per_sec.get(x, 0) for x in xs], width=1.0, color="#2e7d32")
        ax2.set_ylabel("завершено за секунду"); ax2.set_xlabel("час від початку генерації, с"); ax2.grid(alpha=.3)
        if scen_t_db:
            for ax in (ax1, ax2):
                ax.axvline(scen_t_db - t0, color="black", linestyle="--")
            ax1.text(scen_t_db - t0 + 2, ax1.get_ylim()[1] * 0.9, "Ф1: видалення пода", fontsize=9)
        fig.tight_layout(); fig.savefig(f"{a.tag}_chart.png", dpi=160)
        print(f"\nДіаграму збережено: {a.tag}_chart.png")
    except ImportError:
        print("matplotlib не встановлено: діаграму не побудовано")

    sh(["kubectl", "set", "env", "deployment/worker", "FAIL_RATE=0"])
    sh(["kubectl", "rollout", "status", "deployment/worker", "--timeout=120s"], check=False)
    print("FAIL_RATE повернуто до 0.")


if __name__ == "__main__":
    main()