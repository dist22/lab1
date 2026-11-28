#!/usr/bin/env python3
"""Крок 6: C(W), sigma, kappa, W* і діаграма X(W) з розкидом та кривою закону.

Запуск:  python .\\Лаб4\\analyze_6.py --tio 11.76 --tcpu 0.71 --tpoll 10
Читає step6_results.csv (рядки для W = 1, 2, R; береться останній рядок кожного W).

Закон масштабованості (USL):  C(W) = W / (1 + sigma*(W-1) + kappa*W*(W-1)),  W* = sqrt((1 - sigma)/kappa).
Параметри знаходяться з точного розв'язку двох рівнянь для W = 2 і W = R,
де y(W) = W / C(W) - 1 = sigma*(W-1) + kappa*W*(W-1).
Якщо в лабораторній роботі 2 параметри знаходились інакше, замініть fit_usl() на ту саму процедуру.
"""
import argparse, csv, math


def fit_usl(c2, cR, R):
    y2, yR = 2 / c2 - 1, R / cR - 1
    # sigma*1 + kappa*2 = y2 ;  sigma*(R-1) + kappa*R*(R-1) = yR
    det = 2 * (R - 1) - R * (R - 1)
    kappa = (1 * yR - (R - 1) * y2) / (1 * R * (R - 1) - 2 * (R - 1))
    sigma = y2 - 2 * kappa
    return sigma, kappa


def usl(W, sigma, kappa):
    return W / (1 + sigma * (W - 1) + kappa * W * (W - 1))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tio", type=float, required=True, help="t_io, мс")
    ap.add_argument("--tcpu", type=float, required=True, help="t_cpu, мс")
    ap.add_argument("--tpoll", type=float, default=10, help="T_poll, мс")
    ap.add_argument("--csv", default="step6_results.csv")
    a = ap.parse_args()

    rows = {}
    for r in csv.DictReader(open(a.csv, encoding="utf-8")):
        rows[int(r["W"])] = r
    Ws = sorted(rows)
    R = Ws[-1]
    X = {w: float(rows[w]["X"]) for w in Ws}
    S = {w: float(rows[w]["std"]) for w in Ws}
    C = {w: X[w] / X[1] for w in Ws}
    sigma, kappa = fit_usl(C[2], C[R], R)
    wstar = math.sqrt((1 - sigma) / kappa) if kappa > 0 and sigma < 1 else float("inf")
    pred = 1000 / (a.tio + a.tcpu + a.tpoll / 2)
    pred_nopoll = 1000 / (a.tio + a.tcpu)

    print("W      X(W)     std     C(W)")
    for w in Ws:
        print(f"{w:<6} {X[w]:<8.2f} {S[w]:<7.2f} {C[w]:.3f}")
    print(f"\nsigma = {sigma:.4f}   kappa = {kappa:.5f}   W* = {wstar:.2f}")
    print(f"X(1) виміряне = {X[1]:.2f} задач/с")
    print(f"1/(t_io + t_cpu + T_poll/2) = {pred:.2f} задач/с (розбіжність {100*(X[1]-pred)/pred:+.1f} %)")
    print(f"1/(t_io + t_cpu)            = {pred_nopoll:.2f} задач/с (розбіжність {100*(X[1]-pred_nopoll)/pred_nopoll:+.1f} %)")

    r1 = rows[1]
    if "mean_fetch_ms" in r1:
        f, pr, st, cl = (float(r1[k]) for k in ("mean_fetch_ms", "mean_process_ms", "mean_store_ms", "mean_claim_ms"))
        cyc = cl + f + pr + st
        print(f"\nСередні тривалості кроків під навантаженням (W = 1): claim {cl:.2f}, fetch {f:.2f}, process {pr:.2f}, store {st:.2f} мс;"
              f" t_io = {f + st:.2f} мс, t_cpu = {pr:.2f} мс")
        print(f"1000/(claim + fetch + process + store) = {1000 / cyc:.2f} задач/с (розбіжність з X(1): {100 * (X[1] - 1000 / cyc) / (1000 / cyc):+.1f} %)")
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        fig, ax = plt.subplots(figsize=(7, 4.5))
        ws = [i / 10 for i in range(10, int(R * 10) + 11)]
        ax.plot(ws, [X[1] * usl(w, sigma, kappa) for w in ws], color="#c0392b", label="закон масштабованості (USL)")
        ax.errorbar(Ws, [X[w] for w in Ws], yerr=[S[w] for w in Ws], fmt="o", color="#1f4e79", capsize=5, label="виміряне X(W) ± σ посекундної кількості")
        ax.plot(Ws, [X[1] * w for w in Ws], "--", color="gray", label="ідеальне масштабування")
        ax.set_xlabel("Кількість воркерів W"); ax.set_ylabel("X(W), задач/с")
        ax.set_xticks(Ws); ax.grid(alpha=.3); ax.legend()
        fig.tight_layout(); fig.savefig("step6_X_W.png", dpi=200)
        print("Діаграму збережено: step6_X_W.png")
    except ImportError:
        print("matplotlib не встановлено: діаграму не побудовано (pip install matplotlib)")


if __name__ == "__main__":
    main()