#!/usr/bin/env python3
"""Лабораторна робота 4, крок 5: перевірка lease / heartbeat / fencing token.

Запуск (поруч зі step_4.py, з папки проєкту):
    python .\\Лаб4\\step_5.py

Сценарій (2 воркери, 100 задач):
  1. TRUNCATE, 2 воркери, CLAIM_MODE=skip, T_POLL_MS=10, LEASE_SECONDS=15.
  2. Один воркер (victim) заморожується SIGSTOP одразу після додавання 100 задач,
     тож у нього гарантовано лишається задача в статусі running.
  3. Інший воркер завершує решту; після спливання lease задачу victim повертає в чергу
     (REAP) і виконує сам. Пауза = 2 * L секунд.
  4. victim відновлюється SIGCONT; його heartbeat і запис результату отримують нуль
     оновлених рядків (застарілий токен). Скрипт друкує потрібні для звіту величини.

Спосіб заморозки: за завданням -- kubectl exec ... kill -STOP 1. Але PID 1 у контейнері
є init-процесом свого простору PID, і сигнал SIGSTOP зсередини простору він ігнорує.
Скрипт це перевіряє; якщо заморозка зсередини не працює, сигнал надсилається з вузла kind
(docker exec <вузол> kill -STOP <pid процесу в контейнері>), що є тим самим SIGSTOP/SIGCONT
для того самого процесу.
"""
import json, re, subprocess, sys, time, os
from step_4 import sh, psql, worker_pods, wait_workers

LEASE = 15
CLUSTER_NODE_PREFIX = "k8s-lab3"


def pod_info(name):
    p = json.loads(sh(["kubectl", "get", "pod", name, "-o", "json"]))
    cid = p["status"]["containerStatuses"][0]["containerID"].split("//")[-1]
    return p["spec"]["nodeName"], cid


def pod_freeze_works(pod):
    out = sh(["kubectl", "exec", pod, "--", "sh", "-c",
              "kill -STOP 1; sleep 1; grep State /proc/1/status; kill -CONT 1"], check=False)
    print("    перевірка kill -STOP 1 усередині пода:", out.strip().replace("\t", " "))
    return "stopped" in out


class Freezer:
    """Надсилає SIGSTOP/SIGCONT процесу воркера. Постійний shell відкривається наперед,
    щоб SIGSTOP надійшов за десятки мілісекунд після INSERT, а не за 0,3 с запуску kubectl exec."""

    def __init__(self, pod):
        self.pod = pod
        self.inside = pod_freeze_works(pod)
        if self.inside:
            self.argv = ["kubectl", "exec", "-i", pod, "--", "sh"]
            self.stop, self.cont = "kill -STOP 1", "kill -CONT 1"
            self.cont_argv = ["kubectl", "exec", pod, "--", "sh", "-c", self.cont]
            self.method = "kubectl exec -- kill -STOP 1"
        else:
            node, cid = pod_info(pod)
            pid = sh(["docker", "exec", node, "crictl", "inspect", "--output", "go-template",
                      "--template", "{{.info.pid}}", cid]).strip()
            self.argv = ["docker", "exec", "-i", node, "sh"]
            self.stop, self.cont = f"kill -STOP {pid}", f"kill -CONT {pid}"
            self.cont_argv = ["docker", "exec", node, "sh", "-c", self.cont]
            self.method = f"docker exec {node}: kill -STOP {pid} (вузол кластера)"
        self.proc = subprocess.Popen(self.argv, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                                     stderr=subprocess.DEVNULL, text=True)
        time.sleep(2)  # дати з'єднанню підніматись

    def do_stop(self):
        self.proc.stdin.write(self.stop + "\n")
        self.proc.stdin.flush()

    def do_cont(self):
        sh(self.cont_argv)
        try:
            self.proc.stdin.close()
        except Exception:
            pass


def row(sql):
    return psql(sql).split("|")


def main():
    print("1. Підготовка: 2 воркери, CLAIM_MODE=skip, T_POLL_MS=10, LEASE_SECONDS=%d" % LEASE)
    psql("TRUNCATE tasks, task_results RESTART IDENTITY;")
    sh(["kubectl", "set", "env", "deployment/worker", "CLAIM_MODE=skip", "T_POLL_MS=10",
        f"LEASE_SECONDS={LEASE}", "FAIL_RATE=0"])
    sh(["kubectl", "scale", "deployment/worker", "--replicas=2"])
    sh(["kubectl", "rollout", "status", "deployment/worker", "--timeout=180s"])
    sh(["kubectl", "rollout", "restart", "deployment/worker"])
    sh(["kubectl", "rollout", "status", "deployment/worker", "--timeout=180s"])
    pods = sorted(wait_workers(2))
    victim, other = pods[0], pods[1]
    print(f"   воркери: зупиняємо {victim}, працює {other}")
    time.sleep(3)

    print("2. Вибір способу заморозки")
    fz = Freezer(victim)
    print("   спосіб:", fz.method)

    print("3. 100 задач одним INSERT і негайний SIGSTOP воркеру", victim)
    psql('INSERT INTO tasks (record_id, seed) SELECT r."Id", (random()*2000000000)::int + 1 '
         'FROM (SELECT "Id" FROM "Implants" LIMIT 100) r;')
    fz.do_stop()
    t_stop = time.time()
    time.sleep(1.0)

    cur = None
    for _ in range(10):
        r = psql(f"SELECT id, attempts, token, status, worker_id, lease_until FROM tasks "
                 f"WHERE status='running' AND worker_id='{victim}';")
        if r:
            cur = r.split("|")
            break
        time.sleep(0.3)
    if not cur:
        print("!! У зупиненого воркера немає задачі в статусі running (він встиг завершити/не встиг взяти).")
        print("   Скасовую: повторіть запуск скрипта.")
        fz.do_cont()
        return
    task_id = int(cur[0])
    before = {"id": task_id, "attempts": int(cur[1]), "token": int(cur[2]), "status": cur[3],
              "worker": cur[4], "lease_until": cur[5]}
    print("   ДО:", before)

    print(f"4. Пауза 2*L = {2 * LEASE} с (воркер {victim} заморожений)")
    reaped = False
    while time.time() - t_stop < 2 * LEASE:
        left = int(2 * LEASE - (time.time() - t_stop))
        st = psql("SELECT status, count(*) FROM tasks GROUP BY status ORDER BY status;").replace("\n", "  ")
        print(f"   залишилось {left:2d} с | {st}")
        time.sleep(5)

    a = row(f"SELECT status, attempts, token, worker_id, finished_at FROM tasks WHERE id={task_id};")
    res = row(f"SELECT count(*), max(worker_id), max(token) FROM task_results WHERE task_id={task_id};")
    after = {"status": a[0], "attempts": int(a[1]), "token": int(a[2]), "worker": a[3] or None, "finished_at": a[4]}
    print("   ПІСЛЯ (до відновлення зупиненого воркера):", after, "| результатів:", res[0], "воркер результату:", res[1])

    print("5. SIGCONT воркеру", victim)
    fz.do_cont()
    time.sleep(8)

    logs_v = sh(["kubectl", "logs", victim], check=False)
    logs_o = sh(["kubectl", "logs", other], check=False)
    zero = [l for l in logs_v.splitlines() if "ZERO-ROWS" in l or l.startswith("LOST")]
    reap = [l for l in (logs_v + "\n" + logs_o).splitlines() if l.startswith("REAP")]
    print("\n=== Рядки журналу зупиненого воркера (нуль оновлених рядків / LOST) ===")
    for l in zero:
        print("  ", l)
    print("=== Рядки REAP (повернення в чергу) ===")
    for l in reap:
        print("  ", l)

    fin = row(f"SELECT status, attempts, token, worker_id FROM tasks WHERE id={task_id};")
    n_res = psql(f"SELECT count(*) FROM task_results WHERE task_id={task_id};")
    tot = psql("SELECT status, count(*) FROM tasks GROUP BY status ORDER BY status;").replace("\n", "  ")
    multi = psql("SELECT count(*) FROM tasks WHERE attempts > 1;")
    rows_all = psql("SELECT count(*) FROM task_results;")
    print("\n=== Підсумок ===")
    print(f"задача                         : {task_id}")
    print(f"attempts до / після            : {before['attempts']} / {after['attempts']}")
    print(f"token до / після               : {before['token']} / {after['token']}")
    print(f"воркер, що завершив            : {res[1]} (зупинявся {victim})")
    print(f"рядків у task_results для задачі: {n_res}")
    print(f"усього рядків у task_results   : {rows_all} (задач з attempts > 1: {multi})")
    print(f"статуси задач                  : {tot}")
    print(f"після SIGCONT статус/attempts/token/worker: {fin}")
    print(f"час від SIGSTOP до завершення  : див. finished_at {after['finished_at']}")
    json.dump({"before": before, "after": after, "zero_rows": zero, "reap": reap,
               "results_for_task": int(n_res), "method": fz.method},
              open("step5_result.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()