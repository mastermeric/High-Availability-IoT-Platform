using SmartHome.Api.Models;

namespace SmartHome.Api.Validation;

public static class TelemetryIngestValidator
{
    public static string? Validate(TelemetryIngestRequest request)
    {
        if (request.DeviceId == Guid.Empty)
            return "DeviceId is required.";

        if (request.TenantId == Guid.Empty)
            return "TenantId is required.";

        if (string.IsNullOrWhiteSpace(request.MetricType))
            return "MetricType is required.";

        if (request.Value < -1000 || request.Value > 10000)
            return "Value is out of allowed range.";

        if (request.RecordedAtUtc == default)
            return "RecordedAtUtc is required.";

        return null;
    }
}