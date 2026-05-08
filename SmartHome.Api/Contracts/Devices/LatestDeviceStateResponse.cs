namespace SmartHome.Contracts.Devices;

public sealed class LatestDeviceStateResponse
{
    public Guid DeviceId { get; set; }
    public Guid TenantId { get; set; }
    public string MetricType { get; set; } = default!;
    public decimal LastValue { get; set; }
    public DateTime RecordedAtUtc { get; set; }
    public DateTime UpdatedAtUtc { get; set; }
}
