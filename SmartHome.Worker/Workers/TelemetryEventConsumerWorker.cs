using Dapper;
using Microsoft.AspNetCore.Identity;
using Microsoft.Extensions.Options;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using SmartHome.Worker.Infrastructure.Messaging;
using System.Text;
using System.Threading.Channels;

//  Consumer Worker Ne Yapar ? 
//→ RabbitMQ’ya bağlanır
//→ Exchange’i garanti eder
//→ Queue oluşturur
//→ Queue’yu routing key ile exchange’e bağlar
//→ Mesaj geldikçe işler
//→ Başarılıysa ACK verir
//→ Hatalıysa NACK verir

namespace SmartHome.Worker.Workers;

public sealed class TelemetryEventConsumerWorker : BackgroundService
{
    private readonly RabbitMqOptions _options;
    private readonly ILogger<TelemetryEventConsumerWorker> _logger;

    // Aslında DB lazım değildi ama ; "at-least-once delivery" icin "processed_messages " tablosundan kontro ledeceğiz
    private readonly NpgsqlDataSource _dataSource;

    private IConnection? _connection;
    private IChannel? _channel;

    private const string QueueName = "smarthome.telemetry.consumer";
    private const string RoutingKey = "*.telemetry.*.received.v1";

    // DLQ sabitleri 
    private const string DeadLetterExchangeName = "smarthome.dlx";
    private const string DeadLetterQueueName = "smarthome.telemetry.consumer.dlq";
    private const string DeadLetterRoutingKey = "smarthome.telemetry.consumer.failed";


    public TelemetryEventConsumerWorker(
        IOptions<RabbitMqOptions> options,
        ILogger<TelemetryEventConsumerWorker> logger,
        NpgsqlDataSource dataSource
        )
    {
        _options = options.Value;
        _logger = logger;
        _dataSource = dataSource;
    }


    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("TelemetryEventConsumerWorker started.");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var rabbitReady = await EnsureRabbitMqAsync(stoppingToken);
                var dbReady = await EnsureDatabaseReadyAsync(stoppingToken);


                if (dbReady && rabbitReady)
                {
                    await Task.Delay(Timeout.Infinite, stoppingToken);
                }
            }
            catch (OperationCanceledException)
            {
                // app shutdown
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "TelemetryEventConsumerWorker failed.");
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }
    }


    private async Task<bool> EnsureDatabaseReadyAsync(CancellationToken ct)
    {
        try
        {
            await using var connection = await _dataSource.OpenConnectionAsync(ct);
            await connection.ExecuteAsync("SELECT 1");
            return true;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Database is not available. TelemetryEventConsumerWorker will retry.");
            NpgsqlConnection.ClearAllPools();
            return false;
        }
    }

    private async Task<bool> EnsureRabbitMqAsync(CancellationToken ct)
    {
        var dlqArguments = new Dictionary<string, object?>
        {
            ["x-message-ttl"] = 7 * 24 * 60 * 60 * 1000 // 7 gün
        };


        if (_channel is not null && _channel.IsOpen)
            return true;

        try
        {
            _channel?.Dispose();
            _connection?.Dispose();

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

            await _channel.ExchangeDeclareAsync(
                exchange: DeadLetterExchangeName,
                type: ExchangeType.Topic,
                durable: true,
                autoDelete: false,
                cancellationToken: ct);

            await _channel.QueueDeclareAsync(
                queue: DeadLetterQueueName,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: dlqArguments,
                cancellationToken: ct);

            await _channel.QueueBindAsync(
                queue: DeadLetterQueueName,
                exchange: DeadLetterExchangeName,
                routingKey: DeadLetterRoutingKey,
                cancellationToken: ct);

            var queueArguments = new Dictionary<string, object?>
            {
                ["x-dead-letter-exchange"] = DeadLetterExchangeName,
                ["x-dead-letter-routing-key"] = DeadLetterRoutingKey
            };

            await _channel.QueueDeclareAsync(
                queue: QueueName,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: queueArguments,
                cancellationToken: ct);

            await _channel.QueueBindAsync(
                queue: QueueName,
                exchange: _options.ExchangeName,
                routingKey: RoutingKey,
                cancellationToken: ct);

            // NOT: "Prefetch = consumer buffer"  !
            // Consumer aynı anda en fazla 10 işlenmemiş mesaj alsın.
            // Consumer boğulmasın... RabbitMQ 10 mesaj verir, ACK geldikçe yenisini verir. Bu backpressure sağlar.
            await _channel.BasicQosAsync(
                prefetchSize: 0,
                prefetchCount: 100,
                global: false,
                cancellationToken: ct);

            var consumer = new AsyncEventingBasicConsumer(_channel);



            consumer.ReceivedAsync += async (_, ea) =>
            {
                try
                {
                    if (!Guid.TryParse(ea.BasicProperties.MessageId, out var messageId))
                        throw new InvalidOperationException("RabbitMQ MessageId is missing or invalid.");

                    await using var connection = await _dataSource.OpenConnectionAsync(ct);
                    await using var tx = await connection.BeginTransactionAsync(ct);

                    var alreadyProcessed = await connection.ExecuteScalarAsync<bool>(
                        """
                        SELECT EXISTS (
                            SELECT 1
                            FROM processed_messages
                            WHERE message_id = @MessageId
                        );
                        """,
                        new { MessageId = messageId },
                        tx);

                    if (alreadyProcessed)
                    {
                        await tx.CommitAsync(ct);

                        _logger.LogDebug(
                            "Duplicate RabbitMQ message skipped. MessageId={MessageId}, RoutingKey={RoutingKey}",
                            messageId,
                            ea.RoutingKey);

                        await _channel!.BasicAckAsync(
                            deliveryTag: ea.DeliveryTag,
                            multiple: false,
                            cancellationToken: ct);

                        return;
                    }

                    var json = Encoding.UTF8.GetString(ea.Body.ToArray());

                    _logger.LogDebug(
                        "Telemetry event received. MessageId={MessageId}, RoutingKey={RoutingKey}",
                        messageId,
                        ea.RoutingKey);

                    //DLQ test ------------------------------------------------
                    //throw new InvalidOperationException("DLQ test exception");
                    //---------------------------------------------------------

                    //---------- Busienss Logicler ----------------------------
                    // Example: update projection, trigger alert, enrich event, etc.
                    // TODO :  deserialize yok
                    // TODO :  business processing yok
                    // TODO :  idempotency yok
                    //---------------------------------------------------------

                    await connection.ExecuteAsync(
                        """
                        INSERT INTO processed_messages (
                            message_id,
                            processed_at_utc
                        )
                        VALUES (
                            @MessageId,
                            now()
                        );
                        """,
                        new { MessageId = messageId },
                        tx);

                    await tx.CommitAsync(ct);

                    await _channel!.BasicAckAsync(
                        deliveryTag: ea.DeliveryTag,
                        multiple: false,
                        cancellationToken: ct);
                }
                catch (Exception ex)
                {
                    _logger.LogError(
                        ex,
                        "Telemetry event consumer failed. MessageId={MessageId}, RoutingKey={RoutingKey}",
                        ea.BasicProperties.MessageId,
                        ea.RoutingKey);

                    // NACK : Yani, mesajı işleyemedim, tekrar queue’ya koy.
                    await _channel!.BasicNackAsync(
                        deliveryTag: ea.DeliveryTag,
                        multiple: false,
                        requeue: false, // Bu olmazsa mesaj tekrar ana kuyruğa döner, sonsuz hata döngüsü yaratır.
                        cancellationToken: ct);
                }
            };

            // Bu queue’yu dinlemeye başla.
            await _channel.BasicConsumeAsync(
                queue: QueueName,
                autoAck: false,
                consumer: consumer,
                cancellationToken: ct);

            _logger.LogInformation("RabbitMQ consumer connection established.");

            return true;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "RabbitMQ is not available. TelemetryEventConsumerWorker will retry.");
            return false;
        }
    }
}