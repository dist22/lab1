#!/usr/bin/env python3
"""Лабораторна робота 4, крок 8: коректна зупинка воркерів за SIGTERM під навантаженням.

Запуск (поруч зі step_4.py і step_6.py, з папки проєкту):
    python .\\Лаб4\\stop_8.py

Сценарій: 5 воркерів, генератор 0,7 * X(R) протягом --duration с; на --restart-at секунді виконується
kubectl rollout restart deployment/worker. Скрипт:
  * до перезапуску підключає `kubectl logs -f` до кожного пода (журнал зупинених подів інакше зникає);
  * стежить за подами (`kubectl get pods -w`) і ловить коди завершення контейнерів;
  * після спорожнення черги рахує: коди завершення, задачі, повернуті воркерами (рядки RETURNED),
    задачі failed, задачі з більше ніж одним результатом, задачі з attempts > 1.
"""
import argparse, json, os, re, subprocess, sys, threading, time
from step_4 import sh, psql, wait_workers
from pool_6 import sample

R = 5


class PodWatcher:
    """Читає потік `kubectl get pods -w -o json` і запам'ятовує останній код завершення кожного контейнера."""

    def __init__(self):
        self.exit = {}
        self.proc = subprocess.Popen(["kubectl", "get", "pods", "-l", "app=worker", "-w", "-o", "json"],
                                     stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, encoding="utf-8")
        self.t = threading.Thread(target=self._run, daemon=True)
        self.t.start()

    def feed(self, obj):
        pods = obj.get("items", []) if obj.get("kind") == "List" else [obj]
        for p in pods:
            name = p.get("metadata", {}).get("name")
            for cs in p.get("status", {}).get("containerStatuses", []) or []:
                st = (cs.get("state") or {}).get("terminated")
                if st:
                    self.exit[name] = (st.get("exitCode"), st.get("reason"))

    def _run(self):
        buf, dec = "", json.JSONDecoder()
        for line in self.proc.stdout:
            buf += line
            while True:
                buf = buf.lstrip()
                if not buf:
                    break
                try:
                    obj, idx = dec.raw_decode(buf)
                except ValueError:
                    break
                buf = buf[idx:]
                self.feed(obj)

    def stop(self):
        self.proc.kill()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--xr", type=float, default=464.63)
    ap.add_argument("--duration", type=int, default=60)
    ap.add_argument("--restart-at", type=int, default=20)
    ap.add_argument("--gen", default=os.path.join("Лаб4", "step_6.py"))
    a = ap.parse_args()
    rate = round(0.7 * a.xr, 2)

    psql("TRUNCATE tasks, task_results RESTART IDENTITY;")
    sh(["kubectl", "set", "env", "deployment/worker", "CLAIM_MODE=skip", "T_POLL_MS=10", "LEASE_SECONDS=15", "FAIL_RATE=0"])
    sh(["kubectl", "scale", "deployment/worker", f"--replicas={R}"])
    sh(["kubectl", "rollout", "status", "deployment/worker", "--timeout=180s"])
    sh(["kubectl", "rollout", "restart", "deployment/worker"])
    sh(["kubectl", "rollout", "status", "deployment/worker", "--timeout=180s"])
    old = sorted(wait_workers(R))
    time.sleep(5)
    print("Поди до перезапуску:", ", ".join(old))

    logs = {}
    for p in old:
        f = open(f"s8_{p}.log", "wb")
        logs[p] = (subprocess.Popen(["kubectl", "logs", "-f", p], stdout=f, stderr=subprocess.DEVNULL), f)
    watcher = PodWatcher()
    time.sleep(2)

    print(f"Генератор: {rate} задач/с, {a.duration} с; перезапуск на {a.restart_at}-й секунді")
    gen = subprocess.Popen([sys.executable, a.gen, "--mode", "tasks", "--rate", str(rate), "--duration", str(a.duration),
                            "--csv", "s8.csv"], stdout=open("s8_gen.log", "w", encoding="utf-8"), stderr=subprocess.STDOUT)
    t0 = time.time()
    while time.time() - t0 < a.restart_at:
        time.sleep(0.5)
    t_restart = time.time()
    q = psql("SELECT count(*) FILTER (WHERE status='queued'), count(*) FILTER (WHERE status='running') FROM tasks;")
    print(f"t = {t_restart - t0:.1f} с: kubectl rollout restart (черга/running на момент перезапуску: {q})")
    sh(["kubectl", "rollout", "restart", "deployment/worker"])
    sh(["kubectl", "rollout", "status", "deployment/worker", "--timeout=300s"])
    t_rolled = time.time()
    print(f"розгортання завершено за {t_rolled - t_restart:.1f} с")

    gen.wait(timeout=a.duration + 120)
    deadline = time.time() + 300
    while time.time() < deadline:
        s = sample()
        if s["queued"] == 0 and s["running"] == 0:
            break
        time.sleep(1)
    time.sleep(3)
    for p, (proc, f) in logs.items():
        proc.kill()
        f.close()
    watcher.stop()
    time.sleep(1)

    txt = {p: open(f"s8_{p}.log", "rb").read().decode("utf-8", errors="replace") for p in old}
    returned = sum(len(re.findall(r"^RETURNED ", t, re.M)) for t in txt.values())
    sigterm = sum(len(re.findall(r"^SIGTERM ", t, re.M)) for t in txt.values())
    clean = sum(len(re.findall(r"^STOP clean exit", t, re.M)) for t in txt.values())
    lost = sum(len(re.findall(r"^LOST ", t, re.M)) for t in txt.values())
    created = int(psql("SELECT count(*) FROM tasks;"))
    res = {
        "created": created,
        "done": int(psql("SELECT count(*) FROM tasks WHERE status='done';")),
        "failed": int(psql("SELECT count(*) FROM tasks WHERE status='failed';")),
        "queued_or_running_left": int(psql("SELECT count(*) FROM tasks WHERE status IN ('queued','running');")),
        "results_rows": int(psql("SELECT count(*) FROM task_results;")),
        "tasks_with_gt1_result": int(psql("SELECT count(*) FROM (SELECT task_id FROM task_results GROUP BY task_id HAVING count(*)>1) t;")),
        "tasks_attempts_gt1": int(psql("SELECT count(*) FROM tasks WHERE attempts > 1;")),
        "RETURNED_lines": returned, "SIGTERM_lines": sigterm, "clean_exit_lines": clean, "LOST_lines": lost,
        "old_pods": len(old), "restart_duration_s": round(t_rolled - t_restart, 1),
    }
    print("\n=== Коди завершення контейнерів старих подів ===")
    for p in old:
        print(f"  {p}: {watcher.exit.get(p, 'не зафіксовано')}")
    print("\n=== Результат ===")
    for k, v in res.items():
        print(f"{k:26} {v}")
    json.dump({"exit": {p: watcher.exit.get(p) for p in old}, **res}, open("s8_result.json", "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()