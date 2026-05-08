public class LatestDeviceStateDto
{
    public Guid DeviceId { get; set; }
    public Guid TenantId { get; set; }
    public required string MetricType { get; set; }
    public decimal LastValue { get; set; }
    public DateTime RecordedAtUtc { get; set; }
    public DateTime UpdatedAtUtc { get; set; }
}