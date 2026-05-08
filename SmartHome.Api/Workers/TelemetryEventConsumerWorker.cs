using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using SmartHome.Api.Infrastructure.Messaging;
using System.Text;

//  Consumer Worker Ne Yapar ? 
//→ RabbitMQ’ya bağlanır
//→ Exchange’i garanti eder
//→ Queue oluşturur
//→ Queue’yu routing key ile exchange’e bağlar
//→ Mesaj geldikçe işler
//→ Başarılıysa ACK verir
//→ Hatalıysa NACK verir

namespace SmartHome.Api.Workers;

public sealed class TelemetryEventConsumerWorker : BackgroundService
{
    private readonly RabbitMqOptions _options;
    private readonly ILogger<TelemetryEventConsumerWorker> _logger;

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
        ILogger<TelemetryEventConsumerWorker> logger)
    {
        _options = options.Value;
        _logger = logger;
    }


    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("TelemetryEventConsumerWorker started.");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var rabbitReady = await EnsureRabbitMqAsync(stoppingToken);

                if (rabbitReady)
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


            // Consumer aynı anda en fazla 10 işlenmemiş mesaj alsın.
            // Consumer boğulmasın... RabbitMQ 10 mesaj verir, ACK geldikçe yenisini verir. Bu backpressure sağlar.
            await _channel.BasicQosAsync(
                prefetchSize: 0,
                prefetchCount: 10,
                global: false,
                cancellationToken: ct);

            var consumer = new AsyncEventingBasicConsumer(_channel);

            consumer.ReceivedAsync += async (_, ea) =>
            {
                try
                {
                    var json = Encoding.UTF8.GetString(ea.Body.ToArray());

                    _logger.LogInformation(
                        "Telemetry event received. RoutingKey={RoutingKey}, MessageId={MessageId}",
                        ea.RoutingKey,
                        ea.BasicProperties.MessageId);

                    //DLQ test ------------------------------------------------
                    //throw new InvalidOperationException("DLQ test exception");
                    //---------------------------------------------------------

                    await _channel.BasicAckAsync(
                        deliveryTag: ea.DeliveryTag,
                        multiple: false,
                        cancellationToken: ct);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Telemetry event consumer failed.");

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