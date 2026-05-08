using SmartHome.Contracts.Devices;

namespace SmartHome.Api.Application.Devices;

public interface IDeviceStateService
{
    Task<IReadOnlyList<LatestDeviceStateResponse>> GetLatestStateAsync(
        Guid deviceId,
        CancellationToken ct);
}