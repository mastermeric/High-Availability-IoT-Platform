using Dapper;
using Microsoft.Extensions.Options;
using Npgsql;
using OpenTelemetry;
using Polly;
using Polly.CircuitBreaker;
using Polly.Retry;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using SmartHome.Api.Infrastructure.Messaging;
using System.Net.Sockets;

namespace SmartHome.Api.Workers;

public sealed class OutboxPublisherWorker : BackgroundService
{
    private const int BatchSize = 100;
    private const int MaxRetryCount = 5;

    private readonly NpgsqlDataSource _dataSource;
    private readonly ILogger<OutboxPublisherWorker> _logger;
    private readonly RabbitMqOptions _options;

    private IConnection? _connection;
    private IChannel? _channel;

    private readonly AsyncRetryPolicy _retryPolicy;
    private readonly AsyncCircuitBreakerPolicy _circuitBreakerPolicy;
    private readonly AsyncPolicy _policy;

    private static bool IsRabbitMqFailure(Exception ex) => ex is
        BrokerUnreachableException or
        AlreadyClosedException or
        SocketException or
        OperationInterruptedException or
        ObjectDisposedException;

    public OutboxPublisherWorker(
        NpgsqlDataSource dataSource,
        ILogger<OutboxPublisherWorker> logger,
        IOptions<RabbitMqOptions> options)
    {
        _dataSource = dataSource;
        _logger = logger;
        _options = options.Value;

        _retryPolicy = Policy
            .Handle<Exception>(ex => IsRabbitMqFailure(ex) && ex is not BrokenCircuitException)
            .WaitAndRetryAsync(
                retryCount: 2,
                sleepDurationProvider: retryAttempt => TimeSpan.FromMilliseconds(200 * retryAttempt));

        _circuitBreakerPolicy = Policy
            .Handle<Exception>(IsRabbitMqFailure)
            .CircuitBreakerAsync(
                exceptionsAllowedBeforeBreaking: 3,
                durationOfBreak: TimeSpan.FromSeconds(30),

                // Bu loglarla Circuit Breaker State leri görünür olur
                // Circuit Breaker "Open oldu mu ?" ,  "Kaç kere oldu ?"  "Half - Open oldu mu ?" vs
                onBreak: (ex, breakDelay) =>
                {
                    _logger.LogWarning(
                        ex,
                        "Circuit BREAKER OPEN. RabbitMQ publish suspended for {BreakDelaySeconds} seconds.",
                        breakDelay.TotalSeconds);
                },

                onReset: () =>
                {
                    _logger.LogInformation(
                        "Circuit BREAKER CLOSED. RabbitMQ publish resumed.");
                },

                onHalfOpen: () =>
                {
                    _logger.LogInformation(
                        "Circuit BREAKER HALF-OPEN. Testing RabbitMQ connectivity.");
                });

        _policy = Policy.WrapAsync(_retryPolicy, _circuitBreakerPolicy);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        int processed = 0;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (await EnsureRabbitMqForOutboxPublishAsync(stoppingToken) && await EnsureDatabaseReadyAsync(stoppingToken))
                {
                    processed = await ProcessBatchAsync(stoppingToken);
                }
                else processed = 0;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Outbox worker failed.");
                processed = 0;
            }

            if (processed < BatchSize) await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
        }
    }

    private async Task<int> ProcessBatchAsync(CancellationToken ct)
    {
        List<OutboxMessageRow> messages;

        // -------------------------------------------------------------------
        // ADIM 1: Sadece verileri oku ve Kilidi hemen serbest bırak (Kısa TX)
        // Short Transaction Pattern:  Normalde en sık yapılan hata; veritabanından satırları kilitleyip, ardından ağ üzerinden
        // RabbitMQ’ya mesaj göndermeyi beklemek ve en son veritabanını güncelleyip transaction’ı kapatmaktır.
        // -------------------------------------------------------------------
        await using (var connection = await _dataSource.OpenConnectionAsync(ct))
        await using (var tx = await connection.BeginTransactionAsync(ct))
        {
            messages = (await connection.QueryAsync<OutboxMessageRow>(
                """
                SELECT id AS Id, message_type AS MessageType, routing_key AS RoutingKey, payload_json::text AS PayloadJson
                FROM outbox_messages
                WHERE status = 'Pending' AND retry_count < @MaxRetryCount
                ORDER BY occurred_at ASC, id ASC LIMIT @BatchSize
                FOR UPDATE SKIP LOCKED;
                """,
                new { MaxRetryCount, BatchSize },
                transaction: tx)).AsList();

            if (messages.Count == 0)
            {
                await tx.CommitAsync(ct);
                return 0;
            }

            // Satırları rezerve ettik, transaction'ı hemen commit ediyoruz ki DB şişmesin!
            await tx.CommitAsync(ct);
        }

        // -------------------------------------------------------------------        
        // ADIM 2: Hafızada (In-Memory) Network/Publish operasyonlarını koştur..
        // (IN-MEMORY NETWORK LAYER): Hafızada (In-Memory) RabbitMQ'ya Publish Etme !
        // Tamamen veritabanından bağımsız, ağ üzerinden mesaj gönderme katmanı.
        // Burada yaşanacak yavaşlıklar veya timeout süreleri veritabanını zerre kadar etkilemez.
        // -------------------------------------------------------------------
        var successfulIds = new List<Guid>();
        var failedMessages = new List<(Guid Id, string ErrorText)>();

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

                await _policy.ExecuteAsync(async () =>
                {
                    await _channel!.BasicPublishAsync(
                        exchange: _options.ExchangeName, routingKey: message.RoutingKey,
                        mandatory: false, basicProperties: properties, body: body, cancellationToken: ct);
                });

                successfulIds.Add(message.Id);
            }
            catch (Exception ex)
            {
                failedMessages.Add((message.Id, ex.Message));
                if (IsRabbitMqFailure(ex) || ex is BrokenCircuitException)
                {
                    _logger.LogWarning("Network failure. Stopping publish loop early.");
                    break;
                }
            }
        }

        // -------------------------------------------------------------------
        // ADIM 3: Sonuçları DB'ye TOPLU (Bulk) Yaz (Yeni ve temiz bir TX)
        // (SHORT TX - KISIM B): Sonuçları DB'ye TOPLU (Bulk) Yazma Katmanı
        // Tamamen yeni, temiz ve mikrosaniyeler sürecek ikinci bir transaction açıyoruz..
        // Amaç, hafızada biriken tüm durumları tek bir hamlede (Bulk) veritabanına gömmek.
        // -------------------------------------------------------------------
        await using (var connection = await _dataSource.OpenConnectionAsync(ct))
        await using (var tx = await connection.BeginTransactionAsync(ct))
        {
            // FIX 1: Başarılı olanlar tek sorguda (ANY)
            if (successfulIds.Count > 0)
            {
                await connection.ExecuteAsync(
                    """
                    UPDATE outbox_messages SET status = 'Processed', processed_at = now(), error_text = NULL WHERE id = ANY(@Ids);
                    """,
                    new { Ids = successfulIds }, transaction: tx);
            }

            // FIX 2: Eleştirideki tam nokta atışı hamle -> Hatalılar tek sorguda (UNNEST)
            if (failedMessages.Count > 0)
            {
                await connection.ExecuteAsync(
                    """
                    UPDATE outbox_messages AS o
                    SET 
                        retry_count = o.retry_count + 1,
                        status = CASE WHEN o.retry_count + 1 >= @MaxRetryCount THEN 'Failed' ELSE 'Pending' END,
                        error_text = v.error_text
                    FROM (
                        SELECT UNNEST(@Ids) AS id, UNNEST(@ErrorTexts) AS error_text
                    ) AS v
                    WHERE o.id = v.id;
                    """,
                    new
                    {
                        Ids = failedMessages.Select(f => f.Id).ToArray(),
                        ErrorTexts = failedMessages.Select(f => f.ErrorText).ToArray(),
                        MaxRetryCount
                    }, transaction: tx);
            }

            await tx.CommitAsync(ct);
        }

        return messages.Count;
    }

    // EnsureRabbitMqForOutboxPublishAsync ve EnsureDatabaseReadyAsync metotları aynen korunur...
    private async Task<bool> EnsureRabbitMqForOutboxPublishAsync(CancellationToken ct)
    {
        if (_channel is not null && _channel.IsOpen) return true;
        try
        {
            _connection?.Dispose(); _channel?.Dispose();
            var factory = new ConnectionFactory { HostName = _options.Host, Port = _options.Port, UserName = _options.Username, Password = _options.Password, VirtualHost = _options.VirtualHost };
            _connection = await factory.CreateConnectionAsync(ct);
            _channel = await _connection.CreateChannelAsync(cancellationToken: ct);
            await _channel.ExchangeDeclareAsync(exchange: _options.ExchangeName, type: ExchangeType.Topic, durable: true, autoDelete: false, cancellationToken: ct);
            return true;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                ex,
                "RabbitMQ connection check failed.");

            return false;
        }
    }

    private async Task<bool> EnsureDatabaseReadyAsync(CancellationToken ct)
    {
        try { await using var connection = await _dataSource.OpenConnectionAsync(ct); await connection.ExecuteAsync("SELECT 1"); return true; }       
        catch (Exception ex)
        {
            _logger.LogWarning(
                ex,
                "Database health check failed.");

            NpgsqlConnection.ClearAllPools();
            return false;
        }
    }

    private sealed class OutboxMessageRow
    {
        public Guid Id { get; set; }
        public string MessageType { get; set; } = default!;
        public string RoutingKey { get; set; } = default!;
        public string PayloadJson { get; set; } = default!;
    }
}