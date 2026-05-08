using Dapper;
using Npgsql;
using SmartHome.Contracts.Devices;

namespace SmartHome.Infrastructure.Devices;

public sealed class DeviceStateRepository : IDeviceStateRepository
{
    private readonly string _connectionString;

    public DeviceStateRepository(IConfiguration configuration)
    {
        _connectionString = configuration.GetConnectionString("Postgres")
            ?? throw new InvalidOperationException("Postgres connection string not found.");
    }

    public async Task<IReadOnlyList<LatestDeviceStateResponse>> GetLatestStateAsync(
        Guid deviceId,
        CancellationToken ct)
    {
        const string sql = """
            SELECT
                device_id AS DeviceId,
                tenant_id AS TenantId,
                metric_type AS MetricType,
                last_value AS LastValue,
                recorded_at_utc AS RecordedAtUtc,
                updated_at_utc AS UpdatedAtUtc
            FROM latest_device_state
            WHERE device_id = @DeviceId
            ORDER BY metric_type;
            """;

        await using var connection = new NpgsqlConnection(_connectionString);

        var result = await connection.QueryAsync<LatestDeviceStateResponse>(
            new CommandDefinition(
                sql,
                new { DeviceId = deviceId },
                cancellationToken: ct));

        return result.AsList();
    }
}