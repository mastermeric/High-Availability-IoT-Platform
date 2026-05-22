using Dapper;
using Microsoft.Extensions.Options;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using SmartHome.Worker.Infrastructure.Messaging;
using System.Text;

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
    private readonly NpgsqlDataSource _dataSource;

    private IConnection? _connection;
    private IChannel? _channel;

    private const string QueueName = "smarthome.telemetry.consumer";
    private const string RoutingKey = "*.telemetry.*.received.v1";

    private const string DeadLetterExchangeName = "smarthome.dlx";
    private const string DeadLetterQueueName = "smarthome.telemetry.consumer.dlq";
    private const string DeadLetterRoutingKey = "smarthome.telemetry.consumer.failed";

    private const string Retry5sQueueName = "smarthome.telemetry.consumer.retry.5s";
    private const string Retry30sQueueName = "smarthome.telemetry.consumer.retry.30s";

    private const string RetryRoutingKey5s = "smarthome.telemetry.retry.5s";
    private const string RetryRoutingKey30s = "smarthome.telemetry.retry.30s";

    public TelemetryEventConsumerWorker(
        IOptions<RabbitMqOptions> options,
        ILogger<TelemetryEventConsumerWorker> logger,
        NpgsqlDataSource dataSource)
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
                // Bağlantı ayağa kaldırılırken ana stoppingToken kullanılır
                var rabbitReady = await EnsureRabbitMqAsync(stoppingToken);
                var dbReady = await EnsureDatabaseReadyAsync(stoppingToken);

                if (dbReady && rabbitReady)
                {
                    // Uygulama ayakta olduğu sürece burada bloklanır. 
                    // Shutdown sinyali gelirse Task.Delay anında OperationCanceledException fırlatır ve döngüden çıkar.
                    await Task.Delay(Timeout.Infinite, stoppingToken);
                }
            }
            catch (OperationCanceledException)
            {
                _logger.LogInformation("TelemetryEventConsumerWorker is shutting down gracefully...");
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
        var dlqArguments = new Dictionary<string, object?> { ["x-message-ttl"] = 7 * 24 * 60 * 60 * 1000 };

        if (_channel is not null && _channel.IsOpen) return true;

        try
        {
            _channel?.Dispose(); _connection?.Dispose();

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

            // Topoloji tanımlamaları (Exchange/Queue/Bind)
            await _channel.ExchangeDeclareAsync(_options.ExchangeName, ExchangeType.Topic, durable: true, autoDelete: false, cancellationToken: ct);
            await _channel.ExchangeDeclareAsync(DeadLetterExchangeName, ExchangeType.Topic, durable: true, autoDelete: false, cancellationToken: ct);
            await _channel.QueueDeclareAsync(DeadLetterQueueName, durable: true, exclusive: false, autoDelete: false, arguments: dlqArguments, cancellationToken: ct);
            await _channel.QueueBindAsync(DeadLetterQueueName, DeadLetterExchangeName, DeadLetterRoutingKey, cancellationToken: ct);

            var retry5sArguments = new Dictionary<string, object?> { ["x-message-ttl"] = 5000, ["x-dead-letter-exchange"] = _options.ExchangeName, ["x-dead-letter-routing-key"] = RoutingKey };
            var retry30sArguments = new Dictionary<string, object?> { ["x-message-ttl"] = 30000, ["x-dead-letter-exchange"] = _options.ExchangeName, ["x-dead-letter-routing-key"] = RoutingKey };
            var queueArguments = new Dictionary<string, object?> { ["x-dead-letter-exchange"] = DeadLetterExchangeName, ["x-dead-letter-routing-key"] = DeadLetterRoutingKey };

            await _channel.QueueDeclareAsync(QueueName, durable: true, exclusive: false, autoDelete: false, arguments: queueArguments, cancellationToken: ct);
            await _channel.QueueBindAsync(QueueName, _options.ExchangeName, RoutingKey, cancellationToken: ct);
            await _channel.QueueDeclareAsync(Retry5sQueueName, durable: true, exclusive: false, autoDelete: false, arguments: retry5sArguments, cancellationToken: ct);
            await _channel.QueueBindAsync(Retry5sQueueName, DeadLetterExchangeName, RetryRoutingKey5s, cancellationToken: ct);
            await _channel.QueueDeclareAsync(Retry30sQueueName, durable: true, exclusive: false, autoDelete: false, arguments: retry30sArguments, cancellationToken: ct);
            await _channel.QueueBindAsync(Retry30sQueueName, DeadLetterExchangeName, RetryRoutingKey30s, cancellationToken: ct);

            await _channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 10, global: false, cancellationToken: ct);

            var consumer = new AsyncEventingBasicConsumer(_channel);

            consumer.ReceivedAsync += async (_, ea) =>
            {
                // ✅ HARİKA DOKUNUŞ: ct (stoppingToken) parametresi buraya geçilmiyor!
                // Böylece uygulama kapansa bile in-flight (işlemdeki) mesajların DB süreçleri korunuyor.
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var msgToken = cts.Token;

                try
                {
                    if (!Guid.TryParse(ea.BasicProperties.MessageId, out var messageId))
                        throw new InvalidOperationException("RabbitMQ MessageId is missing or invalid.");

                    await using var connection = await _dataSource.OpenConnectionAsync(msgToken);
                    await using var tx = await connection.BeginTransactionAsync(msgToken);

                    var alreadyProcessed = await connection.ExecuteScalarAsync<bool>(
                        "SELECT EXISTS (SELECT 1 FROM processed_messages WHERE message_id = @MessageId);",
                        new { MessageId = messageId }, tx);

                    if (alreadyProcessed)
                    {
                        await tx.CommitAsync(msgToken);
                        _logger.LogDebug("Duplicate message skipped. MessageId={MessageId}", messageId);

                        // ACK/NACK sinyalleri kapatma esnasında yarıda kalmasın diye CancellationToken.None ile gönderilir
                        await _channel!.BasicAckAsync(ea.DeliveryTag, multiple: false, cancellationToken: CancellationToken.None);
                        return;
                    }

                    var json = Encoding.UTF8.GetString(ea.Body.ToArray());
                    _logger.LogDebug("Telemetry event received. MessageId={MessageId}", messageId);

                    // [BUSINESS LOGIC BURAYA GELECEK]

                    await connection.ExecuteAsync(
                        "INSERT INTO processed_messages (message_id, processed_at_utc) VALUES (@MessageId, now());",
                        new { MessageId = messageId }, tx);

                    await tx.CommitAsync(msgToken);

                    await _channel!.BasicAckAsync(ea.DeliveryTag, multiple: false, cancellationToken: CancellationToken.None);
                }
                catch (Exception ex)
                {
                    var retryCount = 0;
                    if (ea.BasicProperties.Headers is not null && ea.BasicProperties.Headers.TryGetValue("x-retry-count", out var retryHeader))
                    {
                        //Sorun: Header yoksa veya farklı tipte gelirse (RabbitMQ bazen long serialize eder) InvalidCastException → mesaj DLQ'ya gitmez,
                        //exception handler'a düşer, sonsuz döngü.
                        retryCount = retryHeader switch
                        {
                            byte[] bytes => int.TryParse(Encoding.UTF8.GetString(bytes), out var n) ? n : 0,
                            int i => i,
                            long l => (int)l,
                            _ => 0
                        };
                    }

                    var isTransient = ex is TimeoutException || ex is NpgsqlException;

                    if (isTransient)
                    {
                        var retryProperties = new BasicProperties
                        {
                            Persistent = true,
                            MessageId = ea.BasicProperties.MessageId,
                            Headers = new Dictionary<string, object?> { ["x-retry-count"] = Encoding.UTF8.GetBytes((retryCount + 1).ToString()) }
                        };

                        var retryRoutingKey = retryCount switch { 0 => RetryRoutingKey5s, 1 => RetryRoutingKey30s, _ => DeadLetterRoutingKey };

                        _logger.LogWarning("Transient failure. RetryCount={RetryCount}, Key={Key}", retryCount, retryRoutingKey);

                        await _channel!.BasicPublishAsync(DeadLetterExchangeName, retryRoutingKey, mandatory: false, basicProperties: retryProperties, body: ea.Body, cancellationToken: CancellationToken.None);
                        await _channel.BasicAckAsync(ea.DeliveryTag, multiple: false, cancellationToken: CancellationToken.None);
                        return;
                    }

                    _logger.LogError(ex, "Consumer hard failure for MessageId={MessageId}", ea.BasicProperties.MessageId);
                    await _channel!.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false, cancellationToken: CancellationToken.None);
                }
            };

            // ✅ DOĞRU AYAR: Tüketimi başlatırken ana 'ct' (stoppingToken) verilir.
            // Böylece uygulama kapanırken RabbitMQ bu pod'a yeni mesaj akıtmayı ANINDA keser (Zarif durdurma başlar).
            await _channel.BasicConsumeAsync(queue: QueueName, autoAck: false, consumer: consumer, cancellationToken: ct);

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