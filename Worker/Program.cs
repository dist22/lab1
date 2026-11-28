using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using Npgsql;
using NpgsqlTypes;
using Prometheus;

var builder = WebApplication.CreateBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
// SIGTERM: цикл завершує поточну задачу і виходить (terminationGracePeriodSeconds = 30)
builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(25));
builder.Services.AddSingleton<WorkerConfig>();
builder.Services.AddHostedService<WorkerLoop>();
var app = builder.Build();
app.MapMetrics(); // GET /metrics
app.Run();

public readonly record struct TaskRow(long Id, Guid RecordId, int Seed, int Token);

public sealed class WorkerConfig
{
    private static string Env(string k, string d) => Environment.GetEnvironmentVariable(k) ?? d;
    private static double Num(string k, string d) => double.Parse(Env(k, d), CultureInfo.InvariantCulture);

    public string WebUrl { get; } = Env("WEB_URL", "http://web:8080");
    public string Resource { get; } = Env("RESOURCE", "implants");
    public string WorkerId { get; } = Env("WORKER_ID", "worker-local");
    public double LeaseSeconds { get; } = Num("LEASE_SECONDS", "15");
    public double TPollMs { get; } = Num("T_POLL_MS", "10");
    public double FailRate { get; } = Num("FAIL_RATE", "0");
    public string ClaimMode { get; } = Env("CLAIM_MODE", "naive"); // naive | skip | forupdate
    public bool PriorityOrder { get; } = Env("PRIORITY_ORDER", "1") != "0"; // 1: priority DESC, created_at; 0: лише created_at (контрольний режим)
    public double QLo { get; } = Num("Q_LO", "0.05");
    public double QHi { get; } = Num("Q_HI", "0.95");
    public double ReapIntervalMs { get; } = Num("REAP_INTERVAL_MS", "1000");
    public double GraceSeconds { get; } = Num("GRACE_SECONDS", "20"); // скільки після SIGTERM чекати завершення поточної задачі
    public NpgsqlDataSource DataSource { get; }

    public WorkerConfig()
    {
        var sb = new NpgsqlConnectionStringBuilder
        {
            Host = Env("PGHOST", "postgres"),
            Port = int.Parse(Env("PGPORT", "5432")),
            Username = Env("PGUSER", ""),
            Password = Env("PGPASSWORD", ""),
            Database = Env("PGDATABASE", ""),
            MaxPoolSize = 5,
        };
        DataSource = NpgsqlDataSource.Create(sb.ConnectionString);
    }
}

public sealed class WorkerLoop(WorkerConfig cfg) : BackgroundService
{
    private const int S = 256;
    private static readonly Counter Tasks = Metrics.CreateCounter(
        "worker_tasks_total", "Tasks by result", "result"); // done, failed, lost
    private static readonly Counter Claims = Metrics.CreateCounter(
        "worker_claims_total", "Claim attempts", "result"); // task, empty
    private static readonly Histogram Dur = Metrics.CreateHistogram(
        "worker_task_duration_seconds", "Step duration", new HistogramConfiguration
        {
            LabelNames = ["step"],
            Buckets = [.0005, .001, .002, .003, .005, .0075, .01, .015, .02, .03,
                       .05, .075, .1, .15, .2, .3, .5, 1, 2, 5],
        });
    private static readonly Gauge InFlight = Metrics.CreateGauge(
        "worker_tasks_in_flight", "Tasks in progress");
    private static readonly HttpClient Http = new() { Timeout = TimeSpan.FromSeconds(10) };

    // 0: перше повернення задач зі спливлим lease виконується одразу після старту воркера
    // (за FAIL_RATE > 0 воркер може не прожити й секунди, тож інтервал від старту не підходить)
    private long _lastReap = 0;

    private static void Log(string msg) => Console.WriteLine(msg);

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await Task.Yield(); // не блокувати запуск хоста
        Compute(1);         // прогрів JIT, щоб перша задача не спотворила t_cpu
        Log($"START worker={cfg.WorkerId} mode={cfg.ClaimMode} t_poll={cfg.TPollMs:F0}ms lease={cfg.LeaseSeconds}s");
        ct.Register(() => Log($"SIGTERM worker={cfg.WorkerId}: нових задач не беру, поточну завершую (не довше {cfg.GraceSeconds:F0} с)"));
        while (!ct.IsCancellationRequested)
        {
            try
            {
                // повернення задач зі спливлим lease: не частіше за REAP_INTERVAL_MS
                if (Stopwatch.GetElapsedTime(_lastReap).TotalMilliseconds >= cfg.ReapIntervalMs)
                {
                    _lastReap = Stopwatch.GetTimestamp();
                    await ReapAsync();
                }
                var t = Stopwatch.GetTimestamp();
                var task = await ClaimAsync();
                Dur.WithLabels("claim").Observe(Stopwatch.GetElapsedTime(t).TotalSeconds);
                if (task is null)
                {
                    Claims.WithLabels("empty").Inc();
                    await Task.Delay(TimeSpan.FromMilliseconds(cfg.TPollMs), ct);
                    continue;
                }
                Claims.WithLabels("task").Inc();
                await HandleAsync(task.Value, ct);
            }
            catch (OperationCanceledException) { break; }
            catch (NpgsqlException e)
            {
                Log($"DB error: {e.Message}, retry");
                try { await Task.Delay(1000, ct); } catch (OperationCanceledException) { break; }
            }
        }
        Log("STOP clean exit");
    }

    // ---------- повернення задач зі спливлим lease (крок 5) ----------
    // Задача, у якої attempts досягло max_attempts, отримує статус failed замість queued.
    private async Task ReapAsync()
    {
        await using var cmd = cfg.DataSource.CreateCommand("""
            UPDATE tasks SET
                status = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
                worker_id = NULL,
                finished_at = CASE WHEN attempts >= max_attempts THEN now() ELSE finished_at END
            WHERE status = 'running' AND lease_until < now()
            RETURNING id, status, attempts, token
            """);
        int requeued = 0, failed = 0;
        var ids = new List<string>();
        await using var r = await cmd.ExecuteReaderAsync();
        while (await r.ReadAsync())
        {
            if (r.GetString(1) == "failed") failed++; else requeued++;
            ids.Add($"{r.GetInt64(0)}(status={r.GetString(1)},attempts={r.GetInt32(2)},token={r.GetInt32(3)})");
        }
        if (requeued + failed > 0)
            Log($"REAP worker={cfg.WorkerId} requeued={requeued} failed={failed} tasks=[{string.Join(", ", ids)}]");
    }

    // ---------- захоплення задачі (звернення до БД без токена скасування, щоб не кинути задачу на півдорозі) ----------
    private async Task<TaskRow?> ClaimAsync()
    {
        var order = cfg.PriorityOrder ? "priority DESC, created_at" : "created_at";
        if (cfg.ClaimMode == "naive")
        {
            TaskRow row;
            await using (var sel = cfg.DataSource.CreateCommand(
                $"SELECT id, record_id, seed, token FROM tasks WHERE status = 'queued' ORDER BY {order} LIMIT 1"))
            await using (var rd = await sel.ExecuteReaderAsync())
            {
                if (!await rd.ReadAsync()) return null;
                row = new TaskRow(rd.GetInt64(0), rd.GetGuid(1), rd.GetInt32(2), rd.GetInt32(3));
            }
            await using var upd = cfg.DataSource.CreateCommand(
                "UPDATE tasks SET status = 'running', worker_id = @w, started_at = now(), attempts = attempts + 1 WHERE id = @id");
            upd.Parameters.AddWithValue("w", cfg.WorkerId);
            upd.Parameters.AddWithValue("id", row.Id);
            await upd.ExecuteNonQueryAsync();
            return row;
        }

        var lockClause = cfg.ClaimMode == "skip" ? "FOR UPDATE SKIP LOCKED" : "FOR UPDATE";
        await using var cmd = cfg.DataSource.CreateCommand($"""
            UPDATE tasks SET status = 'running', worker_id = @w, token = token + 1,
                lease_until = now() + @l, attempts = attempts + 1, started_at = now()
            WHERE id = (SELECT id FROM tasks WHERE status = 'queued' ORDER BY {order} LIMIT 1 {lockClause})
            RETURNING id, record_id, seed, token
            """);
        cmd.Parameters.AddWithValue("w", cfg.WorkerId);
        cmd.Parameters.AddWithValue("l", TimeSpan.FromSeconds(cfg.LeaseSeconds));
        await using var r = await cmd.ExecuteReaderAsync();
        if (!await r.ReadAsync()) return null;
        return new TaskRow(r.GetInt64(0), r.GetGuid(1), r.GetInt32(2), r.GetInt32(3));
    }

    // ---------- heartbeat: продовження lease кожні L / 3 секунд з умовою за токеном ----------
    private async Task HeartbeatAsync(TaskRow task, CancellationToken ct)
    {
        var period = TimeSpan.FromSeconds(cfg.LeaseSeconds / 3);
        try
        {
            while (true)
            {
                await Task.Delay(period, ct);
                await using var cmd = cfg.DataSource.CreateCommand(
                    "UPDATE tasks SET lease_until = now() + @l WHERE id = @id AND token = @tok");
                cmd.Parameters.AddWithValue("l", TimeSpan.FromSeconds(cfg.LeaseSeconds));
                cmd.Parameters.AddWithValue("id", task.Id);
                cmd.Parameters.AddWithValue("tok", task.Token);
                var n = await cmd.ExecuteNonQueryAsync();
                if (n == 0)
                {
                    // токен застарів: задачу вже забрав інший воркер
                    Log($"ZERO-ROWS op=heartbeat task={task.Id} token={task.Token} worker={cfg.WorkerId}");
                    return;
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (NpgsqlException e) { Log($"heartbeat DB error: {e.Message}"); }
    }

    // ---------- обробка однієї задачі ----------
    private async Task HandleAsync(TaskRow task, CancellationToken stop)
    {
        InFlight.Inc();
        // після SIGTERM поточній задачі дається GRACE_SECONDS; потім вона повертається в чергу
        using var abort = new CancellationTokenSource();
        using var abortReg = stop.Register(() => abort.CancelAfter(TimeSpan.FromSeconds(cfg.GraceSeconds)));
        using var hbCts = new CancellationTokenSource();
        var hb = HeartbeatAsync(task, hbCts.Token);
        try
        {
            var t0 = Stopwatch.GetTimestamp();
            using (var resp = await Http.GetAsync($"{cfg.WebUrl}/{cfg.Resource}/{task.RecordId}", abort.Token))
            {
                resp.EnsureSuccessStatusCode();
                await resp.Content.ReadAsStringAsync(abort.Token);
            }
            var t1 = Stopwatch.GetTimestamp();
            var result = Compute(task.Seed);
            var t2 = Stopwatch.GetTimestamp();

            if (cfg.FailRate > 0 && Random.Shared.NextDouble() < cfg.FailRate)
                // Process.Kill() (SIGKILL самому собі) тут не працює: процес — PID 1 контейнера, а ядро ігнорує
                // SIGKILL для init свого простору PID, надісланий зсередини. FailFast аварійно завершує процес
                // (SIGABRT, код 134) без finally/фіналізаторів і без закриття з'єднань з БД.
                Environment.FailFast($"FAIL_RATE: імітація падіння під час задачі {task.Id}");

            var stored = await StoreAsync(task, result);
            if (!stored)
            {
                Tasks.WithLabels("lost").Inc();
                Log($"LOST task={task.Id} token={task.Token} worker={cfg.WorkerId} (задачу забрав інший воркер)");
                return;
            }
            var t3 = Stopwatch.GetTimestamp();
            var fetch = Stopwatch.GetElapsedTime(t0, t1);
            var proc = Stopwatch.GetElapsedTime(t1, t2);
            var store = Stopwatch.GetElapsedTime(t2, t3);
            Dur.WithLabels("fetch").Observe(fetch.TotalSeconds);
            Dur.WithLabels("process").Observe(proc.TotalSeconds);
            Dur.WithLabels("store").Observe(store.TotalSeconds);
            Tasks.WithLabels("done").Inc();
            Log($"DONE task={task.Id} worker={cfg.WorkerId} token={task.Token} " +
                $"fetch={fetch.TotalMilliseconds:F1}ms process={proc.TotalMilliseconds:F1}ms store={store.TotalMilliseconds:F1}ms");
        }
        catch (OperationCanceledException) when (abort.IsCancellationRequested)
        {
            // не встигли за GRACE_SECONDS: повертаємо задачу в чергу з умовою за токеном
            try
            {
                await using var back = cfg.DataSource.CreateCommand(
                    "UPDATE tasks SET status = 'queued', worker_id = NULL WHERE id = @id AND token = @tok");
                back.Parameters.AddWithValue("id", task.Id);
                back.Parameters.AddWithValue("tok", task.Token);
                var n = await back.ExecuteNonQueryAsync();
                Log($"RETURNED task={task.Id} token={task.Token} worker={cfg.WorkerId} rows={n}");
            }
            catch { /* задачу поверне lease */ }
        }
        catch (Exception e)
        {
            Tasks.WithLabels("failed").Inc();
            Log($"FAIL task={task.Id} worker={cfg.WorkerId} err={e.GetType().Name}: {e.Message}");
            try
            {
                // повернення в чергу теж з умовою за токеном
                await using var back = cfg.DataSource.CreateCommand(
                    "UPDATE tasks SET status = 'queued', worker_id = NULL WHERE id = @id AND token = @tok");
                back.Parameters.AddWithValue("id", task.Id);
                back.Parameters.AddWithValue("tok", task.Token);
                await back.ExecuteNonQueryAsync();
            }
            catch { /* задачу поверне lease */ }
        }
        finally
        {
            hbCts.Cancel();
            try { await hb; } catch { }
            InFlight.Dec();
        }
    }

    // ---------- запис результату: завершення задачі за токеном і INSERT ON CONFLICT в одній транзакції ----------
    // Повертає false, якщо токен застарів (UPDATE змінив нуль рядків): результат не записується.
    private async Task<bool> StoreAsync(TaskRow task, object result)
    {
        await using var conn = await cfg.DataSource.OpenConnectionAsync();
        await using var tx = await conn.BeginTransactionAsync();
        int n;
        await using (var upd = new NpgsqlCommand(
            "UPDATE tasks SET status = 'done', finished_at = now() WHERE id = @id AND token = @tok", conn, tx))
        {
            upd.Parameters.AddWithValue("id", task.Id);
            upd.Parameters.AddWithValue("tok", task.Token);
            n = await upd.ExecuteNonQueryAsync();
        }
        if (n == 0)
        {
            await tx.RollbackAsync();
            Log($"ZERO-ROWS op=finish task={task.Id} token={task.Token} worker={cfg.WorkerId}");
            return false;
        }
        await using (var ins = new NpgsqlCommand(
            "INSERT INTO task_results (task_id, token, worker_id, result) VALUES (@id, @tok, @w, @r) " +
            "ON CONFLICT (task_id) DO NOTHING", conn, tx))
        {
            ins.Parameters.AddWithValue("id", task.Id);
            ins.Parameters.AddWithValue("tok", task.Token);
            ins.Parameters.AddWithValue("w", cfg.WorkerId);
            ins.Parameters.Add(new NpgsqlParameter("r", NpgsqlDbType.Jsonb) { Value = JsonSerializer.Serialize(result) });
            var inserted = await ins.ExecuteNonQueryAsync();
            if (inserted == 0) Log($"DUP-RESULT task={task.Id} token={task.Token} worker={cfg.WorkerId} (результат уже існує)");
        }
        await tx.CommitAsync();
        return true;
    }

    // ---------- обробка синтетичного зрізу ----------
    private object Compute(int seed)
    {
        const int N = S * S;
        var px = new int[N];
        var hist = new int[4096];
        long x = seed;
        for (var i = 0; i < N; i++)
        {
            x = (1103515245L * x + 12345L) & 0x7FFFFFFFL;
            var v = (int)(x >> 19);
            px[i] = v;
            hist[v]++;
        }
        int Quantile(double q) // найменший рівень, де накопичена частка >= q
        {
            var target = q * N;
            long c = 0;
            for (var v = 0; v < 4096; v++)
            {
                c += hist[v];
                if (c >= target) return v;
            }
            return 4095;
        }
        int lo = Quantile(cfg.QLo), hi = Quantile(cfg.QHi);
        long span = hi - lo;
        long removed = 0, m = 0, s1 = 0, s2 = 0;
        foreach (var v in px)
        {
            if (v < lo || v > hi) { removed++; continue; }
            long o = span > 0 ? (2L * 4095 * (v - lo) + span) / (2L * span) : 0; // округлення до найближчого
            s1 += o;
            s2 += o * o;
            m++;
        }
        var mean = m > 0 ? (double)s1 / m : 0.0;
        var std = m > 0 ? Math.Sqrt(Math.Max((double)s2 / m - mean * mean, 0.0)) : 0.0; // популяційне СКВ
        return new { p_lo = lo, p_hi = hi, removed, mean, std };
    }
}