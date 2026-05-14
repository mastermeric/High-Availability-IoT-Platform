using System.Text.Json;
using Dapper;
using Npgsql;
using SmartHome.Api.Models;

namespace SmartHome.Api.Services;

public sealed class TelemetryService
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly ILogger<TelemetryService> _logger;


    public TelemetryService(NpgsqlDataSource dataSource, ILogger<TelemetryService> logger)
    {
        _dataSource = dataSource;
        _logger = logger;
    }

    public async Task<TelemetryIngestResult> IngestAsync(
        TelemetryIngestRequest request,
        Guid correlationId,
        CancellationToken ct
    )
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        var telemetryId = Guid.NewGuid();
        var outboxId = Guid.NewGuid();

        // 1. telemetry insert
        //"ON CONFLICT -> DO NOTHING" duplicate telemetry için doğru ve basit çözüm.
        var inserted = await conn.ExecuteAsync(
            """
                INSERT INTO telemetry_ingest_log
                (
                    id,
                    device_id,
                    tenant_id,
                    metric_type,
                    value,
                    recorded_at_utc,
                    correlation_id
                )
                VALUES
                (
                    @Id,
                    @DeviceId,
                    @TenantId,
                    @MetricType,
                    @Value,
                    @RecordedAtUtc,
                    @CorrelationId
                )
                ON CONFLICT (device_id, metric_type, recorded_at_utc)
                DO NOTHING;
            """,
            new
            {
                Id = telemetryId,
                request.DeviceId,
                request.TenantId,
                request.MetricType,
                request.Value,
                request.RecordedAtUtc,
                CorrelationId = correlationId,
            },
            tx
        );

        if (inserted == 0)
        {
            // Duplicate log
            _logger.LogInformation(
                "Duplicate telemetry ignored. DeviceId: {DeviceId}, MetricType: {MetricType}, CorrelationId: {CorrelationId}",
                request.DeviceId,
                request.MetricType,
                correlationId);

            await tx.CommitAsync(ct);
            return TelemetryIngestResult.Duplicate; // Duplicate durumda:
        }



        // routing key        
        var routingKey = $"{request.TenantId}.telemetry.{request.MetricType}.received.v1";

        // 2. outbox insert
        await conn.ExecuteAsync(
            """
                INSERT INTO outbox_messages
                (
                    id,
                    aggregate_type,
                    aggregate_id,
                    message_type,
                    routing_key,
                    payload_json,
                    occurred_at,
                    status
                )
                VALUES
                (
                    @Id,
                    @AggregateType,
                    @AggregateId,
                    @MessageType,
                    @RoutingKey,
                    CAST(@PayloadJson AS jsonb),
                    @OccurredAt,
                    'Pending'
                );
            """,
            new
            {
                Id = outboxId,
                AggregateType = "Device",
                AggregateId = request.DeviceId,
                MessageType = "TelemetryReceived.v1",
                RoutingKey = routingKey,
                PayloadJson = JsonSerializer.Serialize(
                    new
                    {
                        telemetryId,
                        request.DeviceId,
                        request.TenantId,
                        request.MetricType,
                        request.Value,
                        request.RecordedAtUtc,
                        correlationId,
                    }
                ),
                OccurredAt = DateTimeOffset.UtcNow,
            },
            tx
        );


        // Successful ingest log
        _logger.LogInformation(
            "Telemetry ingested. DeviceId: {DeviceId}, MetricType: {MetricType}, CorrelationId: {CorrelationId}",
            request.DeviceId,
            request.MetricType,
            correlationId);
        await tx.CommitAsync(ct);
        return TelemetryIngestResult.Inserted;
    }

    public enum TelemetryIngestResult
    {
        Inserted,
        Duplicate
    }
}
