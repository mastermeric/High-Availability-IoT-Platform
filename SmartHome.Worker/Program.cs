using Npgsql;
using SmartHome.Worker.Infrastructure.Messaging;
using SmartHome.Worker.Workers;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.Configure<RabbitMqOptions>(
    builder.Configuration.GetSection("RabbitMq"));

builder.Services.AddSingleton(sp =>
{
    var connectionString = builder.Configuration.GetConnectionString("Postgres");
    return NpgsqlDataSource.Create(connectionString!);
});

builder.Services.AddHostedService<TelemetryEventConsumerWorker>();

var host = builder.Build();
host.Run();