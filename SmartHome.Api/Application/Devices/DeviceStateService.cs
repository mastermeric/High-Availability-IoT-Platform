using SmartHome.Contracts.Devices;
using SmartHome.Infrastructure.Devices;

namespace SmartHome.Api.Application.Devices;

public sealed class DeviceStateService : IDeviceStateService
{
    private readonly IDeviceStateRepository _repository;

    public DeviceStateService(IDeviceStateRepository repository)
    {
        _repository = repository;
    }

    public Task<IReadOnlyList<LatestDeviceStateResponse>> GetLatestStateAsync(
        Guid deviceId,
        CancellationToken ct)
    {
        return _repository.GetLatestStateAsync(deviceId, ct);
    }
}