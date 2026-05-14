using Dapper;
using MassTransit;
using Microsoft.Extensions.FileSystemGlobbing.Internal;
using Microsoft.Extensions.Options;
using Npgsql;
using OpenTelemetry.Trace;
using RabbitMQ.Client;
using SmartHome.Api.Infrastructure.Messaging;
using System.Data.Common;
using System.Runtime.Intrinsics.X86;
using static MassTransit.Logging.DiagnosticHeaders.Messaging;
using static MassTransit.Transports.ReceiveEndpoint;

namespace SmartHome.Api.Workers;

//  OutboxPublisherWorker NE yapacak ?
//1.Publish başarılıysa → Processed + processed_at
//2.Publish/update hata verirse → retry_count artır
//3.Çok hata alırsa → Failed yap
//4.error_text yaz

// En son forEach fixleriyle birlikte 
//✔ kontrollü retry
//✔ sonsuz loop yok
//✔ hata kaydı var
//✔ production-ready

public sealed class OutboxPublisherWorker : BackgroundService
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly ILogger<OutboxPublisherWorker> _logger;
    private readonly RabbitMqOptions _options;

    private IConnection? _connection;
    private IChannel? _channel;

    private const int MaxRetryCount = 5;

    public OutboxPublisherWorker(
        NpgsqlDataSource dataSource,
        ILogger<OutboxPublisherWorker> logger,
        IOptions<RabbitMqOptions> options)
    {
        _dataSource = dataSource;
        _logger = logger;
        _options = options.Value;
    }


    private async Task<bool> EnsureRabbitMqForOutboxPublishAsync(CancellationToken ct)
    {
        if (_channel is not null && _channel.IsOpen)
            return true;

        try
        {
            _connection?.Dispose();
            _channel?.Dispose();

            var factory = new ConnectionFactory
            {
                HostName = _options.Host,
                Port = _options.Port,
                UserName = _options.Username,
                Password = _options.Password,
                VirtualHost = _options.VirtualHost
            };

            _connection = await factory.CreateConnectionAsync(ct);
            _channel = await _connection.CreateChannelAsync(cancellationToken: ct);

            await _channel.ExchangeDeclareAsync(
                exchange: _options.ExchangeName,
                type: ExchangeType.Topic,
                durable: true,
                autoDelete: false,
                cancellationToken: ct);

            _logger.LogInformation("RabbitMQ connection established for OutboxPublisherWorker.");

            return true;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "RabbitMQ is not available. OutboxPublisherWorker will retry.");
            return false;
        }
    }
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("OutboxPublisherWorker started.");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                // HEM Rabbit HEM DB kontrolü şart!
                var rabbitReady = await EnsureRabbitMqForOutboxPublishAsync(stoppingToken);
                var dbReady = await EnsureDatabaseReadyAsync(stoppingToken); // Bunu ekle!

                if (rabbitReady && dbReady)
                {
                    await ProcessBatchAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Outbox publisher worker failed.");
            }

            await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
        }
    }

    // Ve bu metodun aynısını bu sınıfa da ekle:
    private async Task<bool> EnsureDatabaseReadyAsync(CancellationToken ct)
    {
        try
        {
            await using var connection = await _dataSource.OpenConnectionAsync(ct);
            await connection.ExecuteAsync("SELECT 1");
            return true;
        }
        catch
        {
            NpgsqlConnection.ClearAllPools();
            return false;
        }
    }

    private async Task ProcessBatchAsync(CancellationToken ct)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(ct);
        await using var tx = await connection.BeginTransactionAsync(ct);
        const int BatchSize = 1000;


    // retry_count < @MaxRetryCount => yani Çok hata alan mesajları tekrar deneme
    // FOR UPDATE  -> Bu satırları transaction boyunca lockla.
    // SKIP LOCKED -> Eğer başka worker lockladıysa bekleme. Atla geç.
    // Bunlar çok önemli çünkü : 3 tane OutboxPublisherWorker pod aynı anda SELECT yapabilir..
    // Bu pattern Production’da "Competing Consumers Pattern" olarak geçer..
    var messages = (await connection.QueryAsync<OutboxMessageRow>(
            """
            SELECT
                id AS Id,
                message_type AS MessageType,
                routing_key AS RoutingKey,
                payload_json::text AS PayloadJson
            FROM outbox_messages
            WHERE status = 'Pending' 
            AND retry_count < @MaxRetryCount
            ORDER BY occurred_at ASC, id ASC
            LIMIT @BatchSize
            FOR UPDATE SKIP LOCKED;
            """,
            new { MaxRetryCount , BatchSize  },
            transaction: tx)).AsList();

        if (messages.Count == 0)
        {
            await tx.CommitAsync(ct);
            return;
        }

        foreach (var message in messages)
        {
            try
            {
                var body = System.Text.Encoding.UTF8.GetBytes(message.PayloadJson);

                var properties = new BasicProperties
                {
                    Persistent = true,
                    MessageId = message.Id.ToString(),
                    ContentType = "application/json"
                };

                await _channel!.BasicPublishAsync(
                    exchange: _options.ExchangeName,
                    routingKey: message.RoutingKey,
                    mandatory: false,
                    basicProperties: properties,
                    body: body,
                    cancellationToken: ct);

                _logger.LogInformation(
                    "Outbox message published. MessageId={MessageId}, RoutingKey={RoutingKey}",
                    message.Id,
                    message.RoutingKey);

                var updated = await connection.ExecuteAsync(
                    """
                    UPDATE outbox_messages
                    SET
                        status = 'Processed',
                        processed_at = now(),
                        error_text = NULL
                    WHERE id = @Id
                      AND status = 'Pending';
                    """,
                    new { message.Id },
                    tx);

                //👉 DB update gerçekten oldu mu? Yani mesajın durumu gerçekten 'Processed' mi ?
                // "Mesaj publish edildi ama DB update başarısız" demek..
                // Rabbit publish oldu.. ama DB status update olmadı..
                // Bu durumda: Mesaj tekrar publish olabilir. Yani: "at-least-once delivery" gerçeğiyle yüzleşiyorsun :)
                if (updated != 1)
                {
                    _logger.LogWarning(
                        "Outbox message publish succeeded but DB status update affected {Updated} rows. MessageId={MessageId}",
                        updated,
                        message.Id);
                    // Outbox’un temel amacı publish ve DB durum güncellemesinin atomik olmasıdır. Yani ikisi de başarılı olmalı veya ikisi de başarısız olmalı. 
                    // Production’da iki secenek var ;
                    // 1-) Exception fırlat (en doğru davranış bu )
                    // 2-) Retry mekanizmasına zorla sok                    

                    // NOT : ❌ Bu = DLQ değil  ✔ Bu = retry mekanizmasının parçası
                    throw new Exception("Outbox update failed");


                }
            }
            catch (Exception ex)
            {

                _logger.LogWarning(
                    "Outbox retry scheduled. MessageId={MessageId}",
                    message.Id);

                // RETRY önemli : 5 denemeye kadar → tekrar dene .. 5'ten sonra → bırak (Failed) .. bu sirada hatayi DB e yaz.. 
                // NOT : "Failed" -> DLQ değil.  Bu: Outbox internal retry failure state .. DLQ başka katman: Rabbit consumer mesajı işleyemediğinde
                await connection.ExecuteAsync(
                    """
                    UPDATE outbox_messages
                    SET
                        retry_count = retry_count + 1,
                        status = CASE 
                            WHEN retry_count + 1 >= @MaxRetryCount THEN 'Failed'
                            ELSE 'Pending'
                        END,
                        error_text = @ErrorText
                    WHERE id = @Id;
                    """,
                    new
                    {
                        message.Id,
                        MaxRetryCount,
                        ErrorText = ex.ToString()
                    },
                    tx);

                _logger.LogError(
                    ex,
                    "Outbox publish failed. MessageId={MessageId}",
                    message.Id);
            }
        }

        await tx.CommitAsync(ct);

        _logger.LogInformation(
            "Processed {Count} outbox messages.",
            messages.Count);
    }

    private sealed class OutboxMessageRow
    {
        public Guid Id { get; set; }
        public string MessageType { get; set; } = default!;
        public string RoutingKey { get; set; } = default!;
        public string PayloadJson { get; set; } = default!;
    }
}