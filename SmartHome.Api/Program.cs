using MassTransit;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using SmartHome.Api.Application.Devices;
using SmartHome.Api.HealthChecks;
using SmartHome.Api.Infrastructure.Messaging;
using SmartHome.Api.Middleware;
using SmartHome.Api.Models;
using SmartHome.Api.Services;
using SmartHome.Api.Validation;
using SmartHome.Api.Workers;
using SmartHome.Infrastructure.Devices;
using static SmartHome.Api.Services.TelemetryService;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddEndpointsApiExplorer();

// DB
builder.Services.AddNpgsqlDataSource(builder.Configuration.GetConnectionString("Postgres")!);

// ASP.NET built-in Health Check fw.. Çünkü Kubernetes şunu ister:  YAML ->  "Liveness Probe" + "Readiness Probe"
builder.Services.AddHealthChecks()
    .AddCheck<PostgresHealthCheck>("postgres", tags: ["ready"])
    .AddCheck<RabbitMqHealthCheck>("rabbitmq", tags: ["ready"]);

// Services
builder.Services.AddScoped<TelemetryService>();

builder.Services.AddScoped<IDeviceStateService, DeviceStateService>();
builder.Services.AddScoped<IDeviceStateRepository, DeviceStateRepository>();

builder.Services.AddHostedService<LatestDeviceStateProjectionWorker>();
builder.Services.AddHostedService<OutboxPublisherWorker>();
builder.Services.Configure<RabbitMqOptions>(builder.Configuration.GetSection("RabbitMq"));
//builder.Services.AddHostedService<TelemetryEventConsumerWorker>(); // TelemetryEventConsumerWorker AYRI bir app olacak ki bağımsız scale olabilsin..
builder.Services.AddHostedService<DlqInspectorWorker>();


var app = builder.Build();

app.MapGet("/", () => "SmartHome API is running -> " + DateTime.Now);


var liveOptions = new HealthCheckOptions
{
    Predicate = _ => false
};

var readyOptions = new HealthCheckOptions
{
    // "ready" tag’ine sahip health check’leri çalıştır.
    Predicate = check => check.Tags.Contains("ready")
};

app.MapHealthChecks("/health/live", liveOptions);
app.MapHealthChecks("/health/ready", readyOptions);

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
        if (!Guid.TryParse(correlationIdValue, out var correlationId))
            return Results.BadRequest("X-Correlation-ID must be a valid UUID.");

        var validationError = TelemetryIngestValidator.Validate(request);

        if (validationError is not null)
            return Results.BadRequest(validationError);
        //-------------- Validation Sonu ----------------



        // Bu kısım direk  "Results.Accepted()" oaliblirdi , fakat ;
        // result ileride metrics / log için kullanılacak: Duplicate/Inserted ayrımı önemli !
        var result = await telemetryService.IngestAsync(request, correlationId, ct);
        return result switch
        {
            TelemetryIngestResult.Inserted => Results.Accepted(),
            TelemetryIngestResult.Duplicate => Results.Accepted(),
            _ => Results.Accepted()
        };        

    }
);

// global exception handler kısmı : 
// Amaç  : "Beklenen hataları yerinde handle et" ,  "Beklenmeyen hataları global handler’a bırak."
app.UseExceptionHandler(errorApp =>
{
    errorApp.Run(async context =>
    {
        var exceptionFeature =
            context.Features.Get<Microsoft.AspNetCore.Diagnostics.IExceptionHandlerFeature>();

        var exception = exceptionFeature?.Error;

        var logger = context.RequestServices.GetRequiredService<ILogger<Program>>();

        logger.LogError(exception, "Unhandled exception occurred. TraceId: {TraceId}", context.TraceIdentifier);        

        if (exception is Npgsql.NpgsqlException)
        {
            context.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;

            await context.Response.WriteAsJsonAsync(new
            {
                status = 503,
                title = "Database temporarily unavailable",
                traceId = context.TraceIdentifier
            });

            return;
        }

        context.Response.StatusCode = StatusCodes.Status500InternalServerError;

        await context.Response.WriteAsJsonAsync(new
        {
            status = 500,
            title = "Internal server error",
            traceId = context.TraceIdentifier
        });
    });
});

// Hedeflenen,  Her request’te:  "X-Correlation-ID varsa kullan" + "yoksa üret" + "response header’a da yaz" + "log scope içine koy"
// NOT : Middleware sadece log standardı için çalışıyor..
app.UseMiddleware<CorrelationIdMiddleware>();


app.Run();
