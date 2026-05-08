namespace SmartHome.Api.Models;

public sealed record TelemetryIngestRequest(
    Guid DeviceId,
    Guid TenantId,
    string MetricType,
    decimal Value,
    DateTimeOffset RecordedAtUtc // Client farklı timezone’da olabilir : DateTimeOffset daha iyi
);