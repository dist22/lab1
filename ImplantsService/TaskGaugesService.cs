using Npgsql;
using Prometheus;

namespace ImplantsService;

public class TaskGaugesService(NpgsqlDataSource ds, ILogger<TaskGaugesService> log) : BackgroundService
{
    private static readonly Gauge Queued  = Metrics.CreateGauge("tasks_queued",  "Tasks in queued status");
    private static readonly Gauge Running = Metrics.CreateGauge("tasks_running", "Tasks in running status");

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using var cmd = ds.CreateCommand("""
                                                       SELECT count(*) FILTER (WHERE status = 'queued'),
                                                              count(*) FILTER (WHERE status = 'running')
                                                       FROM tasks
                                                       """);
                await using var rd = await cmd.ExecuteReaderAsync(ct);
                if (await rd.ReadAsync(ct))
                {
                    Queued.Set(rd.GetInt64(0));
                    Running.Set(rd.GetInt64(1));
                }
            }
            catch (OperationCanceledException) { break; }
            catch (Exception e)
            {
                log.LogWarning(e, "Не вдалося оновити tasks_queued/tasks_running");
            }

            try { await Task.Delay(TimeSpan.FromSeconds(5), ct); }
            catch (OperationCanceledException) { break; }
        }
    }
}