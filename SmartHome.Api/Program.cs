using SmartHome.Api.Application.Devices;
using SmartHome.Api.Infrastructure.Messaging;
using SmartHome.Api.Models;
using SmartHome.Api.Services;
using SmartHome.Api.Workers;
using SmartHome.Infrastructure.Devices;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddEndpointsApiExplorer();

// DB
builder.Services.AddNpgsqlDataSource(builder.Configuration.GetConnectionString("Postgres")!);

// Services
builder.Services.AddScoped<TelemetryService>();

builder.Services.AddScoped<IDeviceStateService, DeviceStateService>();
builder.Services.AddScoped<IDeviceStateRepository, DeviceStateRepository>();

builder.Services.AddHostedService<LatestDeviceStateProjectionWorker>();
builder.Services.AddHostedService<OutboxPublisherWorker>();
builder.Services.Configure<RabbitMqOptions>(builder.Configuration.GetSection("RabbitMq"));
builder.Services.AddHostedService<TelemetryEventConsumerWorker>();


var app = builder.Build();

app.MapGet("/", () => "SmartHome API is running -> " + DateTime.Now);


app.MapGet(
    "/v1/devices/{deviceId:guid}/latest-state",
    async (
        Guid deviceId,
        IDeviceStateService deviceStateService,
        CancellationToken ct
    ) =>
    {
        var result = await deviceStateService.GetLatestStateAsync(deviceId, ct);

        return result.Count == 0
            ? Results.NotFound()
            : Results.Ok(result);
    });


// ✅ Telemetry endpoint
app.MapPost(
    "/v1/telemetry/ingest",
    async (
        HttpRequest httpRequest,
        TelemetryIngestRequest request,
        TelemetryService telemetryService,
        CancellationToken ct
    ) =>
    {
        if (!httpRequest.Headers.TryGetValue("X-Correlation-ID", out var correlationIdValue))
            return Results.BadRequest("X-Correlation-ID header is required.");

        //-------------- Basit Validation ----------------
        if (request.DeviceId == Guid.Empty)
            return Results.BadRequest("DeviceId is required.");

        if (request.TenantId == Guid.Empty)
            return Results.BadRequest("TenantId is required.");

        if (string.IsNullOrWhiteSpace(request.MetricType))
            return Results.BadRequest("MetricType is required.");

        if (request.Value < -1000 || request.Value > 10000)
            return Results.BadRequest("Value is out of allowed range.");

        if (request.RecordedAtUtc == default)
            return Results.BadRequest("RecordedAtUtc is required.");
        //-------------- Validation Sonu ----------------

        if (!Guid.TryParse(correlationIdValue, out var correlationId))
            return Results.BadRequest("X-Correlation-ID must be a valid UUID.");

        try
        {
            await telemetryService.IngestAsync(request, correlationId, ct);
            return Results.Accepted();
        }
        catch (Exception ex)
        {
            Console.WriteLine("ERROR at telemetryService.IngestAsync --->>> " + ex.ToString());
            return Results.Problem("Internal error");
        }
    }
);

app.Run();
