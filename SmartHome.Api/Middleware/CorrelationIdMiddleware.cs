using System.Runtime.ConstrainedExecution;

namespace SmartHome.Api.Middleware;


// Bu mw ile amaç : Load testte bir request hangi log, outbox row, telemetry row, Rabbit message ile ilişkili görebilmeliyiz.
// Hedef :
// Her request’te:  "X-Correlation-ID varsa kullan" + "yoksa üret" + "response header’a da yaz" + "log scope içine koy"

// NOT : Middleware sadece log standardı için çalışıyor.
// Request’e correlation id iliştiriyor. + Response header’a yazıyor. + Logger scope’a koyuyor.
// Yani Aynı request’e ait logları birleştirmeyi sağlıyor.
public sealed class CorrelationIdMiddleware
{
    private const string HeaderName = "X-Correlation-ID";

    private readonly RequestDelegate _next;
    private readonly ILogger<CorrelationIdMiddleware> _logger;

    public CorrelationIdMiddleware(
        RequestDelegate next,
        ILogger<CorrelationIdMiddleware> logger)
    {
        _next = next;
        _logger = logger;
    }

    public async Task InvokeAsync(HttpContext context)
    {
        var correlationId = context.Request.Headers.TryGetValue(HeaderName, out var value)
            && Guid.TryParse(value, out var parsed)
                ? parsed
                : Guid.NewGuid();

        context.Response.Headers[HeaderName] = correlationId.ToString();

        using (_logger.BeginScope(new Dictionary<string, object>
        {
            ["CorrelationId"] = correlationId
        }))
        {
            await _next(context);
        }
    }
}