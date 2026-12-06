#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Лабораторна робота 5. Варіант 23: С3 - потокобезпечний LRU-кеш.

  місткість        = 2000
  ключі            = 0 .. 10*2000-1 (20000), вибираються рівномірно
  n                = 3 потоки: непарні (1, 3) пишуть, парні (2) читають
  запис            = put(k, v) і get(k) порівну (get змінює порядок використання)
  читання          = peek(k) без зміни порядку
  інваріанти       = ключів не більше 2000; список використання і таблиця мають ті самі ключі

Використовуються лише примітиви синхронізації: Lock, Condition.

Режими (--mode):
  run       n потоків, D секунд після прогріву (таблиці 2-4)
  x1        один потік по черзі: n_w записів, n_r читань під тим самим замком (X_1)
  tcs       t_cs,w і t_cs,r в однопотоковому прогоні (таблиця 2)
  selftest  перевірка коректності структури і замків
Замок (--lock): global (один мютекс) або rw (RWLock на threading.Condition).
"""
import argparse
import json
import math
import os
import platform
import random
import statistics
import sys
import threading
import time
from array import array

CAPACITY = 2000
KEY_SPACE = 10 * CAPACITY          # ключі 0 .. 19999
PREFILL_KEYS = KEY_SPACE // 2      # половина простору ключів
pc = time.perf_counter_ns


# --------------------------------------------------------------------------
# Структура: LRU-кеш = хеш-таблиця + двозвʼязний список (власна реалізація)
# --------------------------------------------------------------------------
class Node:
    __slots__ = ("key", "value", "prev", "next")

    def __init__(self, key, value):
        self.key = key
        self.value = value
        self.prev = None
        self.next = None


class LRUCache:
    """Не потокобезпечний сам по собі: синхронізація - ззовні (замок)."""

    def __init__(self, capacity):
        self.capacity = capacity
        self.table = {}
        self.head = Node(None, None)   # сторожовий вузол з боку найновіших
        self.tail = Node(None, None)   # сторожовий вузол з боку найстаріших
        self.head.next = self.tail
        self.tail.prev = self.head

    def _unlink(self, node):
        node.prev.next = node.next
        node.next.prev = node.prev

    def _push_front(self, node):
        first = self.head.next
        node.prev = self.head
        node.next = first
        self.head.next = node
        first.prev = node

    def put(self, key, value):
        node = self.table.get(key)
        if node is not None:
            node.value = value
            self._unlink(node)
            self._push_front(node)
            return
        if len(self.table) >= self.capacity:
            lru = self.tail.prev
            self._unlink(lru)
            del self.table[lru.key]
            lru.prev = lru.next = None          # розрив циклічних посилань
        node = Node(key, value)
        self.table[key] = node
        self._push_front(node)

    def get(self, key):
        """Змінює порядок використання (ключ стає найновішим)."""
        node = self.table.get(key)
        if node is None:
            return None
        self._unlink(node)
        self._push_front(node)
        return node.value

    def peek(self, key):
        """Лише читає: жодне поле структури не змінюється."""
        node = self.table.get(key)
        return None if node is None else node.value

    # ---- службові методи (лише в одному потоці, поза вимірюванням) ----
    def order(self):
        keys, node = [], self.head.next
        while node is not self.tail:
            keys.append(node.key)
            node = node.next
        return keys

    def check_invariants(self):
        errors = []
        n = len(self.table)
        if n > self.capacity:
            errors.append(f"ключів {n} більше за місткість {self.capacity}")
        keys, prev, node, steps = [], self.head, self.head.next, 0
        while node is not self.tail:
            if node is None:
                errors.append("обрив списку (next = None)")
                break
            if node.prev is not prev:
                errors.append(f"порушено prev у вузлі з ключем {node.key}")
            keys.append(node.key)
            prev, node, steps = node, node.next, steps + 1
            if steps > n + 1:
                errors.append("список довший за таблицю або має цикл")
                break
        else:
            if self.tail.prev is not prev:
                errors.append("порушено tail.prev")
        if len(keys) != len(set(keys)):
            errors.append("у списку є повторені ключі")
        if set(keys) != set(self.table):
            errors.append(f"ключі списку ({len(set(keys))}) і таблиці ({n}) різні")
        for k, nd in self.table.items():
            if nd.key != k:
                errors.append(f"вузол таблиці для {k} має ключ {nd.key}")
                break
        return errors


# --------------------------------------------------------------------------
# Замки
# --------------------------------------------------------------------------
class GlobalLock:
    """Один мютекс на всі операції: і запис, і читання захоплюють той самий замок."""
    name = "global"

    def __init__(self):
        self._m = threading.Lock()
        self.acquire_read = self.acquire_write = self._m.acquire
        self.release_read = self.release_write = self._m.release


class RWLock:
    """
    RWLock на threading.Condition.
    policy="writer" (за замовчуванням, як sync.RWMutex у Go): новий читач чекає,
        якщо писець активний АБО чекає; писці не голодують, читачі можуть.
    policy="reader": читач чекає лише поки писець активний; читачі не
        блокуються чергою писців, писці можуть голодувати.
    Читачі одночасно утримують замок; писець - ексклюзивно.
    """
    name = "rw"

    def __init__(self, policy="writer"):
        self.policy = policy
        self._cond = threading.Condition(threading.Lock())
        self._readers = 0
        self._writer = False
        self._writers_waiting = 0
        self._writer_pref = (policy == "writer")

    def acquire_read(self):
        with self._cond:
            if self._writer_pref:
                while self._writer or self._writers_waiting:
                    self._cond.wait()
            else:
                while self._writer:
                    self._cond.wait()
            self._readers += 1

    def release_read(self):
        with self._cond:
            self._readers -= 1
            if self._readers == 0:
                self._cond.notify_all()

    def acquire_write(self):
        with self._cond:
            self._writers_waiting += 1
            try:
                while self._writer or self._readers:
                    self._cond.wait()
            finally:
                self._writers_waiting -= 1
            self._writer = True

    def release_write(self):
        with self._cond:
            self._writer = False
            self._cond.notify_all()


def make_lock(kind, policy):
    return GlobalLock() if kind == "global" else RWLock(policy)


def prefill(cache):
    """Половина простору ключів: 0 .. 9999; через місткість лишається останні 2000."""
    for k in range(PREFILL_KEYS):
        cache.put(k, k)


# --------------------------------------------------------------------------
# Потоки стенду
# --------------------------------------------------------------------------
class ThreadResult:
    def __init__(self, idx, role):
        self.idx = idx
        self.role = role                 # "w" або "r"
        self.tau = array("q")            # тривалість операції, нс
        self.wait = array("q")           # t_wait, нс


def writer_loop(res, cache, lock, start, end, seed):
    rnd = random.Random(seed)
    randrange = rnd.randrange
    acq, rel = lock.acquire_write, lock.release_write
    put, get = cache.put, cache.get
    ta, wa = res.tau.append, res.wait.append
    i = 0
    while True:
        key = randrange(KEY_SPACE)               # аргументи - до виклику операції
        do_put = (i & 1) == 0                    # put і get порівну
        i += 1
        t_call = pc()
        if t_call >= end:
            break
        acq()
        t_acq = pc()
        if do_put:
            put(key, i)
        else:
            get(key)
        rel()
        t_ret = pc()
        if t_call >= start:
            ta(t_ret - t_call)
            wa(t_acq - t_call)


def reader_loop(res, cache, lock, start, end, seed):
    rnd = random.Random(seed)
    randrange = rnd.randrange
    acq, rel = lock.acquire_read, lock.release_read
    peek = cache.peek
    ta, wa = res.tau.append, res.wait.append
    while True:
        key = randrange(KEY_SPACE)
        t_call = pc()
        if t_call >= end:
            break
        acq()
        t_acq = pc()
        peek(key)
        rel()
        t_ret = pc()
        if t_call >= start:
            ta(t_ret - t_call)
            wa(t_acq - t_call)


def percentile(sorted_vals, q):
    """p_q = tau_(ceil(q*N)), tau впорядковано за зростанням."""
    n = len(sorted_vals)
    if n == 0:
        return None
    return sorted_vals[math.ceil(q * n) - 1]


def role_metrics(results, k, duration):
    ops = [len(r.tau) for r in results]
    n_ops = sum(ops)
    merged_tau, merged_wait = array("q"), array("q")
    for r in results:
        merged_tau.extend(r.tau)
        merged_wait.extend(r.wait)
    srt = sorted(merged_tau)
    p50, p99 = percentile(srt, 0.5), percentile(srt, 0.99)
    mu = n_ops / k
    sigma = math.sqrt(sum((c - mu) ** 2 for c in ops) / k)
    X = n_ops / duration
    return {
        "threads": k,
        "ops_per_thread": ops,
        "N": n_ops,
        "X": X,
        "x": X / k,
        "p50_us": None if p50 is None else p50 / 1000,
        "p99_us": None if p99 is None else p99 / 1000,
        "h": None if not p50 else p99 / p50,
        "max_wait_ms": (max(merged_wait) / 1e6) if len(merged_wait) else 0.0,
        "w": sum(merged_wait) / 1e9 / (k * duration),
        "cv": (sigma / mu) if mu else None,
    }


def run_once(args, lock_kind):
    n = args.n
    n_w, n_r = math.ceil(n / 2), n // 2
    cache = LRUCache(CAPACITY)
    prefill(cache)
    lock = make_lock(lock_kind, args.policy)

    start = pc() + int(args.warmup * 1e9)
    end = start + int(args.duration * 1e9)
    results, threads = [], []
    for i in range(1, n + 1):
        role = "w" if i % 2 == 1 else "r"
        res = ThreadResult(i, role)
        results.append(res)
        target = writer_loop if role == "w" else reader_loop
        t = threading.Thread(target=target,
                             args=(res, cache, lock, start, end, args.seed * 1000 + i),
                             name=f"T{i}")
        threads.append(t)
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    wr = [r for r in results if r.role == "w"]
    rd = [r for r in results if r.role == "r"]
    mw = role_metrics(wr, n_w, args.duration)
    mr = role_metrics(rd, n_r, args.duration)
    X = mw["X"] + mr["X"]
    errors = cache.check_invariants()
    return {
        "lock": lock_kind, "n": n, "n_w": n_w, "n_r": n_r, "D": args.duration,
        "write": mw, "read": mr, "X": X,
        "phi_w": mw["X"] / X if X else None, "phi_r": mr["X"] / X if X else None,
        "thread_ops": {r.idx: len(r.tau) for r in results},
        "cache_size": len(cache.table),
        "invariant_errors": errors,
    }


def fmt(v, spec=".1f"):
    return "-" if v is None else format(v, spec)


def print_run(r):
    print(f"  кількість операцій за потоками: " +
          ", ".join(f"T{i}({'запис' if i % 2 else 'читання'})={c}"
                    for i, c in r["thread_ops"].items()))
    for name, key in (("запис", "write"), ("читання", "read")):
        m = r[key]
        print(f"  {name:8s} N={m['N']:>9d}  X={m['X']:>11.1f} оп/с  x={m['x']:>11.1f}  "
              f"p50={fmt(m['p50_us'], '.2f')} мкс  p99={fmt(m['p99_us'], '.2f')} мкс  "
              f"h={fmt(m['h'], '.1f')}  max t_wait={m['max_wait_ms']:.2f} мс  "
              f"w={m['w']:.4f}  cv={fmt(m['cv'], '.4f')}")
    print(f"  разом    X={r['X']:.1f} оп/с   phi_w={fmt(r['phi_w'], '.4f')}  "
          f"phi_r={fmt(r['phi_r'], '.4f')}")
    print(f"  інваріанти: розмір кешу = {r['cache_size']} (<= {CAPACITY}); " +
          ("порушень немає" if not r["invariant_errors"]
           else "ПОРУШЕНО: " + "; ".join(r["invariant_errors"])))


# --------------------------------------------------------------------------
# X_1: один потік по черзі виконує записи і читання в пропорції n_w : n_r
# --------------------------------------------------------------------------
def x1_once(args, lock_kind):
    n_w, n_r = math.ceil(args.n / 2), args.n // 2
    cache = LRUCache(CAPACITY)
    prefill(cache)
    lock = make_lock(lock_kind, args.policy)
    rnd = random.Random(args.seed)
    randrange = rnd.randrange
    cycle = n_w + n_r
    start = pc() + int(args.warmup * 1e9)
    end = start + int(args.duration * 1e9)
    nw = nr = 0
    j = wi = 0
    wacq, wrel = lock.acquire_write, lock.release_write
    racq, rrel = lock.acquire_read, lock.release_read
    put, get, peek = cache.put, cache.get, cache.peek
    tau, wait = array("q"), array("q")   # та сама інструментація, що й у стенді
    ta, wa = tau.append, wait.append
    while True:
        key = randrange(KEY_SPACE)
        is_write = (j % cycle) < n_w
        j += 1
        if is_write:
            do_put = (wi & 1) == 0
            wi += 1
        t_call = pc()
        if t_call >= end:
            break
        if is_write:
            wacq()
            t_acq = pc()
            if do_put:
                put(key, j)
            else:
                get(key)
            wrel()
        else:
            racq()
            t_acq = pc()
            peek(key)
            rrel()
        t_ret = pc()
        if t_call >= start:
            ta(t_ret - t_call)
            wa(t_acq - t_call)
            if is_write:
                nw += 1
            else:
                nr += 1
    D = args.duration
    return {"lock": lock_kind, "n_w": n_w, "n_r": n_r, "D": D, "N_w": nw, "N_r": nr,
            "X1": (nw + nr) / D, "X1_w": nw / D, "X1_r": nr / D,
            "invariant_errors": cache.check_invariants()}


# --------------------------------------------------------------------------
# t_cs,w і t_cs,r: середній час від отримання до звільнення замка, один потік
# --------------------------------------------------------------------------
def tcs_once(args, lock_kind, reps):
    cache = LRUCache(CAPACITY)
    prefill(cache)
    lock = make_lock(lock_kind, args.policy)
    rnd = random.Random(args.seed)
    keys = [rnd.randrange(KEY_SPACE) for _ in range(reps)]
    put, get, peek = cache.put, cache.get, cache.peek
    wacq, wrel = lock.acquire_write, lock.release_write
    racq, rrel = lock.acquire_read, lock.release_read

    def measure_w():
        total = 0
        for i, key in enumerate(keys):
            wacq()
            t1 = pc()
            if i & 1:
                get(key)
            else:
                put(key, i)
            wrel()
            total += pc() - t1
        return total / reps

    def measure_r():
        total = 0
        for key in keys:
            racq()
            t1 = pc()
            peek(key)
            rrel()
            total += pc() - t1
        return total / reps

    measure_w(); measure_r()                 # прогрів
    tw, tr = measure_w(), measure_r()
    # накладні витрати на самі виклики pc(): порожній інтервал
    total = 0
    for _ in range(reps):
        t1 = pc()
        total += pc() - t1
    return {"lock": lock_kind, "reps": reps, "t_cs_w_us": tw / 1000,
            "t_cs_r_us": tr / 1000, "timer_overhead_us": total / reps / 1000}


# --------------------------------------------------------------------------
# Самоперевірка
# --------------------------------------------------------------------------
def selftest(args):
    ok = True

    def check(cond, text):
        nonlocal ok
        print(("  [OK]   " if cond else "  [FAIL] ") + text)
        ok = ok and cond

    # 1. семантика LRU
    c = LRUCache(2)
    c.put(1, "a"); c.put(2, "b")
    check(c.order() == [2, 1], "порядок після put(1), put(2): [2, 1]")
    c.get(1)
    check(c.order() == [1, 2], "get(1) переносить ключ 1 на початок")
    c.put(3, "c")
    check(c.order() == [3, 1] and 2 not in c.table, "put(3) витісняє найстаріший ключ 2")
    check(c.peek(1) == "a" and c.peek(99) is None, "peek повертає значення або None")
    check(c.check_invariants() == [], "інваріанти малого кешу")

    # 2. peek не змінює жодного поля
    c = LRUCache(CAPACITY)
    prefill(c)
    snap = (c.order(), {k: (id(nd), nd.value, id(nd.prev), id(nd.next)) for k, nd in c.table.items()},
            id(c.head.next), id(c.tail.prev), len(c.table))
    rnd = random.Random(1)
    for _ in range(200000):
        c.peek(rnd.randrange(KEY_SPACE))
    snap2 = (c.order(), {k: (id(nd), nd.value, id(nd.prev), id(nd.next)) for k, nd in c.table.items()},
             id(c.head.next), id(c.tail.prev), len(c.table))
    check(snap == snap2, "після 200000 peek порядок, вузли, значення і посилання не змінились")
    check(len(c.table) == CAPACITY, f"після початкового заповнення в кеші {CAPACITY} ключів")

    # 3. RWLock: читачі одночасно, писець ексклюзивно
    for policy in ("writer", "reader"):
        rw = RWLock(policy)
        bar = threading.Barrier(3, timeout=3)
        flags = []

        def reader():
            rw.acquire_read()
            try:
                bar.wait()
                flags.append(True)
            except threading.BrokenBarrierError:
                flags.append(False)
            finally:
                rw.release_read()

        ts = [threading.Thread(target=reader) for _ in range(3)]
        [t.start() for t in ts]; [t.join() for t in ts]
        check(len(flags) == 3 and all(flags), f"RWLock({policy}): 3 читачі утримують замок одночасно")

        counter = [0, 0]   # [перевірок, порушень]
        inside = [0]

        def w():
            for _ in range(2000):
                rw.acquire_write()
                inside[0] += 1
                if inside[0] != 1:
                    counter[1] += 1
                inside[0] -= 1
                rw.release_write()

        def r():
            for _ in range(2000):
                rw.acquire_read()
                if inside[0] != 0:
                    counter[1] += 1
                rw.release_read()

        ts = [threading.Thread(target=w), threading.Thread(target=w), threading.Thread(target=r)]
        [t.start() for t in ts]; [t.join() for t in ts]
        check(counter[1] == 0, f"RWLock({policy}): писці ексклюзивні, читачі не перетинаються з писцями")

    # 4. короткий навантажувальний прогін під обома замками
    class A:  # імітація аргументів
        pass
    for kind in ("global", "rw"):
        a = A(); a.n = args.n; a.duration = 1.0; a.warmup = 0.2
        a.seed = 7; a.policy = args.policy
        r = run_once(a, kind)
        check(not r["invariant_errors"] and r["write"]["N"] > 0,
              f"прогін 1 с під замком {kind}: операцій запису {r['write']['N']}, "
              f"читання {r['read']['N']}, інваріанти виконано")
    print("\nПІДСУМОК:", "усі перевірки пройдено" if ok else "Є ПОМИЛКИ")
    return 0 if ok else 1


# --------------------------------------------------------------------------
def environment():
    return {"python": sys.version.split()[0], "platform": platform.platform(),
            "logical_cores": os.cpu_count(),
            "gil_enabled": getattr(sys, "_is_gil_enabled", lambda: True)(),
            "switch_interval_s": sys.getswitchinterval()}


def main():
    ap = argparse.ArgumentParser(description="Стенд ЛР5, варіант 23 (С3, LRU-кеш)")
    ap.add_argument("--mode", choices=["run", "x1", "tcs", "selftest"], default="run")
    ap.add_argument("--lock", choices=["global", "rw"], default="global")
    ap.add_argument("--policy", choices=["writer", "reader"], default="writer",
                    help="політика RWLock (лише для --lock rw)")
    ap.add_argument("--n", type=int, default=3)
    ap.add_argument("--duration", type=float, default=10.0, help="D, с")
    ap.add_argument("--warmup", type=float, default=1.0, help="прогрів, с")
    ap.add_argument("--repeat", type=int, default=1)
    ap.add_argument("--reps", type=int, default=1000000, help="повторів для --mode tcs")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--out", default=None, help="файл JSON (за замовчуванням results/...)")
    args = ap.parse_args()

    env = environment()
    print(f"Python {env['python']}, {env['platform']}, логічних ядер: {env['logical_cores']}, "
          f"GIL: {env['gil_enabled']}, switchinterval = {env['switch_interval_s']} с")

    if args.mode == "selftest":
        sys.exit(selftest(args))

    tag = f"{args.mode}_{args.lock}" + (f"_{args.policy}" if args.lock == "rw" else "")
    runs = []
    for i in range(1, args.repeat + 1):
        if args.mode == "run":
            print(f"\nПрогін {i}/{args.repeat}: замок = {args.lock}, n = {args.n}, "
                  f"прогрів {args.warmup} с, D = {args.duration} с")
            r = run_once(args, args.lock)
            print_run(r)
        elif args.mode == "x1":
            print(f"\nПрогін {i}/{args.repeat}: X_1, замок = {args.lock}, "
                  f"пропорція n_w : n_r = {math.ceil(args.n / 2)} : {args.n // 2}")
            r = x1_once(args, args.lock)
            print(f"  N_w={r['N_w']}  N_r={r['N_r']}  X_1={r['X1']:.1f} оп/с  "
                  f"інваріанти: {'порушень немає' if not r['invariant_errors'] else r['invariant_errors']}")
        else:
            print(f"\nПрогін {i}/{args.repeat}: t_cs, замок = {args.lock}, {args.reps} повторів")
            r = tcs_once(args, args.lock, args.reps)
            print(f"  t_cs,w = {r['t_cs_w_us']:.3f} мкс   t_cs,r = {r['t_cs_r_us']:.3f} мкс   "
                  f"(вартість двох викликів таймера: {r['timer_overhead_us']:.3f} мкс)")
        runs.append(r)

    key = {"run": lambda r: r["X"], "x1": lambda r: r["X1"],
           "tcs": lambda r: r["t_cs_w_us"]}[args.mode]
    order = sorted(range(len(runs)), key=lambda i: key(runs[i]))
    med = order[len(order) // 2]
    print(f"\nМедіанний прогін (за "
          f"{'X' if args.mode == 'run' else 'X_1' if args.mode == 'x1' else 't_cs,w'}): "
          f"№{med + 1} із {len(runs)}")
    if args.mode == "run" and len(runs) > 1:
        print("  значення X за прогонами:", ", ".join(f"{r['X']:.1f}" for r in runs))
        print_run(runs[med])

    out = args.out or os.path.join("results", f"{tag}_n{args.n}.json")
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        json.dump({"env": env, "args": vars(args), "runs": runs, "median_index": med},
                  f, ensure_ascii=False, indent=1)
    print(f"Результати записано в {out}")


if __name__ == "__main__":
    main()