using Dapper;
using MassTransit.Caching;
using Microsoft.Extensions.Options;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using SmartHome.Api.Infrastructure.Messaging;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using static MassTransit.Logging.DiagnosticHeaders.Messaging;

namespace SmartHome.Api.Workers;


//Şu an DlqInspectorWorker ile elde ettiğimiz pattern :
/*      
    Telemetry API
    ↓
    Outbox
    ↓
    RabbitMQ
    ↓
    Consumer
    ↓
    DLQ
    ↓
    DLQ persistence
    ↓
    Projection
*/
public sealed class DlqInspectorWorker : BackgroundService
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly ILogger<DlqInspectorWorker> _logger;
    private readonly RabbitMqOptions _options;

    private IConnection? _connection;
    private IChannel? _channel;

    private const string DeadLetterExchangeName = "smarthome.dlx";
    private const string DeadLetterQueueName = "smarthome.telemetry.consumer.dlq";
    private const string DeadLetterRoutingKey = "smarthome.telemetry.consumer.failed";

    public DlqInspectorWorker(
        NpgsqlDataSource dataSource,
        ILogger<DlqInspectorWorker> logger,
        IOptions<RabbitMqOptions> options)
    {
        _dataSource = dataSource;
        _logger = logger;
        _options = options.Value;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("DlqInspectorWorker started.");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var rabbitReady = await EnsureRabbitMqAsync(stoppingToken);
                var dbReady = await IsDatabaseReadyAsync(stoppingToken);

                if (!rabbitReady || !dbReady)
                {
                    await Task.Delay(TimeSpan.FromSeconds(10), stoppingToken);
                    continue;
                }

                await Task.Delay(Timeout.Infinite, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "DlqInspectorWorker failed. Will retry.");

                _dataSource.Clear();
                NpgsqlConnection.ClearAllPools();

                await Task.Delay(TimeSpan.FromSeconds(10), stoppingToken);
            }
        }
    }

    private async Task<bool> EnsureRabbitMqAsync(CancellationToken ct)
    {
        if (_channel is not null && _channel.IsOpen)
            return true;

        try
        {
            try { _channel?.Dispose(); } catch { }
            try { _connection?.Dispose(); } catch { }

            _channel = null;
            _connection = null;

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
                exchange: DeadLetterExchangeName,
                type: ExchangeType.Topic,
                durable: true,
                autoDelete: false,
                cancellationToken: ct);

            var dlqArguments = new Dictionary<string, object?>
            {
                ["x-message-ttl"] = 7 * 24 * 60 * 60 * 1000
            };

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

            await _channel.BasicQosAsync(
                prefetchSize: 0,
                prefetchCount: 5,
                global: false,
                cancellationToken: ct);

            var consumer = new AsyncEventingBasicConsumer(_channel);


            // Bu aslında Mini bir Trnx Pattern... Anlamı şu : 
            // - DB’ye kaydedebilirsem:  → Rabbit mesajını sil
            // - DB’ye kaydedemezsem:  → Mesaj kaybolmasın  → DLQ queue içinde bırak
            consumer.ReceivedAsync += async (_, ea) =>
            {
                try
                {
                    await SaveDeadLetterMessageAsync(ea, ct);

                    await _channel.BasicAckAsync(
                        deliveryTag: ea.DeliveryTag,
                        multiple: false,
                        cancellationToken: ct);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "DLQ message could not be stored. Message will stay in DLQ.");

                    await _channel.BasicNackAsync(
                        deliveryTag: ea.DeliveryTag,
                        multiple: false,
                        requeue: true, // --> Önemli : Çünkü bu artık ANA business queue değil. DLQ inspector queue. (DB geçici olarak kapalıysa mesaj kaybolmamalı.)
                        cancellationToken: ct);
                }
            };

            await _channel.BasicConsumeAsync(
                queue: DeadLetterQueueName,
                autoAck: false,
                consumer: consumer,
                cancellationToken: ct);

            _logger.LogInformation("DLQ inspector connected.");

            return true;
        }
        catch (Exception ex)
        {
            try { _channel?.Dispose(); } catch { }
            try { _connection?.Dispose(); } catch { }

            _channel = null;
            _connection = null;

            _logger.LogWarning(ex, "RabbitMQ is not available. DlqInspectorWorker will retry.");
            return false;
        }
    }

    private async Task SaveDeadLetterMessageAsync(BasicDeliverEventArgs ea, CancellationToken ct)
    {
        var payload = Encoding.UTF8.GetString(ea.Body.ToArray());

        // Neden Serialize ??
        // RabbitMQ header’ları direkt JSON değil. İçinde: byte[] , list, dictionary .. olaiblir :)
        var headersJson = SerializeHeaders(ea.BasicProperties.Headers);

        var originalMessageId = Guid.TryParse(ea.BasicProperties.MessageId, out var parsedMessageId)
            ? parsedMessageId
            : (Guid?)null;

        var reason = TryGetDeathReason(ea.BasicProperties.Headers);

        await using var connection = await _dataSource.OpenConnectionAsync(ct);



        // "ON CONFLICT (id) DO NOTHING"  ile idempotent insert yapıyoruz !
        // ÖR: DB insert oldu  → ACK öncesi process öldü → Rabbit mesajı tekrar verdi..
        // Aynı mesaj ikinci kez insert edilmeye çalışaır..  Bu yüzden: idempotent insert yapıyoruz.
        // gerçek idempotency şu olmalı : Aynı failed Rabbit message → dead_letter_messages’a bir kez yazılsın
        await connection.ExecuteAsync(
            """
            INSERT INTO dead_letter_messages (
                id,
                original_message_id,
                original_exchange,
                original_routing_key,
                dead_letter_exchange,
                dead_letter_routing_key,
                reason,
                payload_json,
                headers_json,
                failed_at_utc,
                status
            )
            VALUES (
                @Id,
                @OriginalMessageId,
                @OriginalExchange,
                @OriginalRoutingKey,
                @DeadLetterExchange,
                @DeadLetterRoutingKey,
                @Reason,
                CAST(@PayloadJson AS jsonb),
                CAST(@HeadersJson AS jsonb),
                now(),
                'Pending'
            )
            ON CONFLICT (id) DO NOTHING;
            """,
            new
            {
                Id = originalMessageId ?? Guid.NewGuid(),
                OriginalMessageId = originalMessageId,
                OriginalExchange = TryGetOriginalExchange(ea.BasicProperties.Headers),
                OriginalRoutingKey = TryGetOriginalRoutingKey(ea.BasicProperties.Headers) ?? ea.RoutingKey,
                DeadLetterExchange = DeadLetterExchangeName,
                DeadLetterRoutingKey = ea.RoutingKey,
                Reason = reason,
                PayloadJson = payload,
                HeadersJson = headersJson
            });
    }

    private async Task<bool> IsDatabaseReadyAsync(CancellationToken ct)
    {
        try
        {
            await using var connection = await _dataSource.OpenConnectionAsync(ct);
            return true;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Database is not available. DlqInspectorWorker will retry.");

            _dataSource.Clear();
            NpgsqlConnection.ClearAllPools();

            return false;
        }
    }

    private static string SerializeHeaders(IDictionary<string, object?>? headers)
    {
        if (headers is null)
            return "{}";

        var normalized = headers.ToDictionary(
            x => x.Key,
            x => NormalizeHeaderValue(x.Value));

        return JsonSerializer.Serialize(normalized);
    }

    private static object? NormalizeHeaderValue(object? value)
    {
        return value switch
        {
            null => null,
            byte[] bytes => Encoding.UTF8.GetString(bytes),
            IList<object> list => list.Select(NormalizeHeaderValue).ToList(),
            IDictionary<string, object?> dict => dict.ToDictionary(x => x.Key, x => NormalizeHeaderValue(x.Value)),
            _ => value.ToString()
        };
    }

    private static string? TryGetDeathReason(IDictionary<string, object?>? headers)
    {
        // İlk versiyon: detaylı x-death parse etmiyoruz.
        // headers_json içinde zaten saklıyoruz.
        return "dead-lettered";
    }

    private static string? TryGetOriginalExchange(IDictionary<string, object?>? headers)
    {
        return null;
    }

    private static string? TryGetOriginalRoutingKey(IDictionary<string, object?>? headers)
    {
        return null;
    }
}