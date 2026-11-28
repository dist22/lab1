using System.Text.Json;
using Microsoft.AspNetCore.Mvc;
using Npgsql;

namespace ImplantsService.Controllers;

[ApiController]
public class TasksController(NpgsqlDataSource ds) : ControllerBase
{
    private static readonly string[] Statuses = ["queued", "running", "done", "failed"];

    private const string Select = """
        SELECT t.id, t.record_id, t.status, t.seed, t.attempts, t.max_attempts, t.token,
               t.lease_until, t.worker_id, t.created_at, t.started_at, t.finished_at, r.result::text
        FROM tasks t LEFT JOIN task_results r ON r.task_id = t.id
        """;

    private static object Map(NpgsqlDataReader r) => new
    {
        id = r.GetInt64(0),
        recordId = r.GetGuid(1),
        status = r.GetString(2),
        seed = r.GetInt32(3),
        attempts = r.GetInt32(4),
        maxAttempts = r.GetInt32(5),
        token = r.GetInt32(6),
        leaseUntil = r.IsDBNull(7) ? (DateTime?)null : r.GetDateTime(7),
        workerId = r.IsDBNull(8) ? null : r.GetString(8),
        createdAt = r.GetDateTime(9),
        startedAt = r.IsDBNull(10) ? (DateTime?)null : r.GetDateTime(10),
        finishedAt = r.IsDBNull(11) ? (DateTime?)null : r.GetDateTime(11),
        result = r.IsDBNull(12) ? (JsonElement?)null : JsonSerializer.Deserialize<JsonElement>(r.GetString(12))
    };

    private async Task<object?> LoadAsync(long id, CancellationToken ct)
    {
        await using var cmd = ds.CreateCommand(Select + " WHERE t.id = $1");
        cmd.Parameters.AddWithValue(id);
        await using var rd = await cmd.ExecuteReaderAsync(ct);
        return await rd.ReadAsync(ct) ? Map(rd) : null;
    }

    // POST /implants/{id}/tasks: створити задачу обробки запису
    [HttpPost("implants/{id:guid}/tasks")]
    public async Task<IActionResult> Create(Guid id, CancellationToken ct)
    {
        await using var cmd = ds.CreateCommand("""
            INSERT INTO tasks (record_id, seed)
            SELECT "Id", $2::int FROM "Implants" WHERE "Id" = $1
            RETURNING id
            """);
        cmd.Parameters.AddWithValue(id);
        cmd.Parameters.AddWithValue(Random.Shared.Next(1, int.MaxValue));
        var taskId = await cmd.ExecuteScalarAsync(ct);
        if (taskId is null) return NotFound();
        return Accepted($"/tasks/{taskId}", await LoadAsync((long)taskId, ct));
    }

    // GET /tasks/{id}
    [HttpGet("tasks/{id:long}")]
    public async Task<IActionResult> Get(long id, CancellationToken ct)
    {
        var task = await LoadAsync(id, ct);
        return task is null ? NotFound() : Ok(task);
    }

    // GET /tasks?status=&limit=&offset=
    [HttpGet("tasks")]
    public async Task<IActionResult> List([FromQuery] string? status, [FromQuery] int limit = 50,
                                          [FromQuery] int offset = 0, CancellationToken ct = default)
    {
        if (status is not null && !Statuses.Contains(status))
            return BadRequest($"status must be one of: {string.Join(", ", Statuses)}");
        limit = Math.Clamp(limit, 1, 1000);
        offset = Math.Max(offset, 0);

        var where = status is null ? "" : " WHERE t.status = $3";
        await using var cmd = ds.CreateCommand(Select + where + " ORDER BY t.id LIMIT $1 OFFSET $2");
        cmd.Parameters.AddWithValue(limit);
        cmd.Parameters.AddWithValue(offset);
        if (status is not null) cmd.Parameters.AddWithValue(status);

        var list = new List<object>();
        await using var rd = await cmd.ExecuteReaderAsync(ct);
        while (await rd.ReadAsync(ct)) list.Add(Map(rd));
        return Ok(list);
    }
}