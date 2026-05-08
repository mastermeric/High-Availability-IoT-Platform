using SmartHome.Contracts.Devices;

namespace SmartHome.Infrastructure.Devices;

public interface IDeviceStateRepository
{
    Task<IReadOnlyList<LatestDeviceStateResponse>> GetLatestStateAsync(
        Guid deviceId,
        CancellationToken ct);
}