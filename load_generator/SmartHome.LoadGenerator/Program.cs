using System.Diagnostics;
using System.Net.Http.Json;

var baseUrl = args.Length > 0 ? args[0] : "http://smarthome-api.local";
var targetRpm = args.Length > 1 ? int.Parse(args[1]) : 10_000;
var durationMinutes = args.Length > 2 ? int.Parse(args[2]) : 20;
var concurrency = args.Length > 3 ? int.Parse(args[3]) : 50;

var requestsPerSecond = Math.Max(1, targetRpm / 60);
var totalSeconds = durationMinutes * 60;
var plannedTotalRequests = requestsPerSecond * totalSeconds;

using var httpClient = new HttpClient
{
    BaseAddress = new Uri(baseUrl),
    Timeout = TimeSpan.FromSeconds(10)
};

var success = 0;
var failed = 0;
var latencies = new List<long>();
var lockObj = new object();

using var throttler = new SemaphoreSlim(concurrency);

Console.WriteLine($"Target        : {baseUrl}");
Console.WriteLine($"Target RPM    : {targetRpm}");
Console.WriteLine($"Duration      : {durationMinutes} min");
Console.WriteLine($"Concurrency   : {concurrency}");
Console.WriteLine($"Requests/sec  : {requestsPerSecond}");
Console.WriteLine($"Planned total : {plannedTotalRequests}");
Console.WriteLine();

var totalSw = Stopwatch.StartNew();
var tasks = new List<Task>();

for (var second = 1; second <= totalSeconds; second++)
{
    var secondStart = Stopwatch.StartNew();

    for (var i = 0; i < requestsPerSecond; i++)
    {
        await throttler.WaitAsync();

        var requestNumber = ((second - 1) * requestsPerSecond) + i + 1;

        tasks.Add(Task.Run(async () =>
        {
            try
            {
                await SendTelemetryAsync(httpClient, requestNumber);
            }
            finally
            {
                throttler.Release();
            }
        }));
    }

    if (second % 10 == 0)
    {
        Console.WriteLine(
            $"t={second}s | success={success} | failed={failed} | in-flight={concurrency - throttler.CurrentCount}");
    }

    var delay = TimeSpan.FromSeconds(1) - secondStart.Elapsed;
    if (delay > TimeSpan.Zero)
        await Task.Delay(delay);
}

await Task.WhenAll(tasks);
totalSw.Stop();

var avgLatency = latencies.Count > 0 ? latencies.Average() : 0;
var maxLatency = latencies.Count > 0 ? latencies.Max() : 0;
var actualRps = (success + failed) / totalSw.Elapsed.TotalSeconds;
var actualRpm = actualRps * 60;

Console.WriteLine();
Console.WriteLine("=== Result ===");
Console.WriteLine($"Completed at : {DateTime.Now}");
Console.WriteLine($"Success      : {success}");
Console.WriteLine($"Failed       : {failed}");
Console.WriteLine($"Duration     : {totalSw.Elapsed.TotalSeconds:N2} sec");
Console.WriteLine($"Actual RPS   : {actualRps:N2}");
Console.WriteLine($"Actual RPM   : {actualRpm:N0}");
Console.WriteLine($"Avg latency  : {avgLatency:N2} ms");
Console.WriteLine($"Max latency  : {maxLatency} ms");

async Task SendTelemetryAsync(HttpClient client, int requestNumber)
{
    var payload = new
    {
        tenantId = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbb1",
        deviceId = Guid.NewGuid(),
        metricType = "temperature",
        value = Random.Shared.Next(18, 31),
        recordedAtUtc = DateTimeOffset.UtcNow.AddTicks(requestNumber)
    };

    using var request = new HttpRequestMessage(HttpMethod.Post, "/v1/telemetry/ingest")
    {
        Content = JsonContent.Create(payload)
    };

    request.Headers.Add("X-Correlation-ID", Guid.NewGuid().ToString());

    var sw = Stopwatch.StartNew();

    try
    {
        using var response = await client.SendAsync(request);
        sw.Stop();

        lock (lockObj)
        {
            latencies.Add(sw.ElapsedMilliseconds);

            if ((int)response.StatusCode is >= 200 and < 300)
                success++;
            else
                failed++;
        }
    }
    catch
    {
        sw.Stop();

        lock (lockObj)
        {
            latencies.Add(sw.ElapsedMilliseconds);
            failed++;
        }
    }
}