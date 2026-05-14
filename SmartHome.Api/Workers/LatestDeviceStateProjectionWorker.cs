using Dapper;
using MassTransit.Futures.Contracts;
using Npgsql;
using System.Reflection;

namespace SmartHome.Api.Workers;

// Gorev : telemetry_ingest_log → latest_device_state
//latest_device_state icerigini arka planda şu an otomatik dolduracak..

public sealed class LatestDeviceStateProjectionWorker : BackgroundService
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly ILogger<LatestDeviceStateProjectionWorker> _logger;

    private const string ProjectionName = "latest_device_state";

    public LatestDeviceStateProjectionWorker(
        NpgsqlDataSource dataSource,
        ILogger<LatestDeviceStateProjectionWorker> logger)
    {
        _dataSource = dataSource;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("LatestDeviceStateProjectionWorker started.");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                // 1. ADIM: Veritabanı gerçekten orada mı? (RabbitMQ'daki Ensure gibi)
                var dbReady = await EnsureDatabaseReadyAsync(stoppingToken);

                if (dbReady)
                {
                    await ProcessBatchAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Projection worker failed.");
            }

            await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
        }
    }

    private async Task<bool> EnsureDatabaseReadyAsync(CancellationToken ct)
    {
        try
        {
            // Havuzdan bir bağlantı al ve basit bir sorgu gönder
            await using var connection = await _dataSource.OpenConnectionAsync(ct);
            await connection.ExecuteAsync("SELECT 1");
            return true;
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Veritabanı hazır değil (PF kapalı olabilir). Havuz temizleniyor... Hata: {Msg}", ex.Message);

            // Bağlantı hatası varsa havuzu temizle ki sonraki deneme taze olsun
            NpgsqlConnection.ClearAllPools();

            return false;
        }
    }

    private async Task ProcessBatchAsync(CancellationToken ct)
    {
        try
        {
            await using var connection = await _dataSource.OpenConnectionAsync(ct);
            await using var tx = await connection.BeginTransactionAsync(ct);

            // Bu tablo worker’ın “en son nerede kaldığını” tutuyor.
            // Yani worker bir daha başladığında eski kayıtları tekrar baştan okumuyor.
            var checkpoint = await connection.QuerySingleOrDefaultAsync<ProjectionCheckpoint>(
                """
            SELECT
                last_recorded_at_utc AS LastRecordedAtUtc,
                last_id AS LastId
            FROM projection_checkpoints
            WHERE projection_name = @ProjectionName;
            """,
                new { ProjectionName },
                tx);



            // Batch Data çekme ...
            // Kritik !!  Burada sadece checkpoint’ten sonraki kayıtları alıyoruz
            // sadece recorded_at_utc > lastRecordedAtUtc yetmiyor ! Çünkü aynı timestamp’e sahip birden fazla kayıt olabilir.
            var lastRecordedAtUtc = checkpoint?.LastRecordedAtUtc ?? DateTime.MinValue;
            var lastId = checkpoint?.LastId ?? Guid.Empty;

            var rows = (await connection.QueryAsync<TelemetryProjectionRow>(
                """
            SELECT
                id AS Id,
                device_id AS DeviceId,
                tenant_id AS TenantId,
                metric_type AS MetricType,
                value AS Value,
                recorded_at_utc AS RecordedAtUtc
            FROM telemetry_ingest_log
            WHERE
                recorded_at_utc > @LastRecordedAtUtc
                OR (
                    recorded_at_utc = @LastRecordedAtUtc
                    AND id > @LastId
                )
            ORDER BY recorded_at_utc ASC, id ASC
            LIMIT 500;
            """,
                new
                {
                    LastRecordedAtUtc = lastRecordedAtUtc,
                    LastId = lastId
                },
                tx)).AsList();

            if (rows.Count == 0)
            {
                await tx.CommitAsync(ct);
                return;
            }


            // "Projection upsert" :  buradaki WHERE EXCLUDED çok önemli;
            // Çünkü Eski telemetry kaydı sonradan gelirse, yeni state’i bozmasın. Yani Geç gelen eski telemetry → yeni state’i overwrite edemez
            // NOT : "EXCLUDED.recorded_at_utc >= latest_device_state.recorded_at_utc" demek;
            // Sadece yeni gelen kayıt mevcut state’ten daha yeni veya eşitse update et. demektir..
            foreach (var row in rows)
            {
                await connection.ExecuteAsync(
                    """
                INSERT INTO latest_device_state (
                    device_id,
                    tenant_id,
                    metric_type,
                    last_value,
                    recorded_at_utc,
                    updated_at_utc
                )
                VALUES (
                    @DeviceId,
                    @TenantId,
                    @MetricType,
                    @Value,
                    @RecordedAtUtc,
                    now()
                )
                ON CONFLICT (device_id, metric_type)
                DO UPDATE
                SET
                    tenant_id = EXCLUDED.tenant_id,
                    last_value = EXCLUDED.last_value,
                    recorded_at_utc = EXCLUDED.recorded_at_utc,
                    updated_at_utc = now()
                WHERE EXCLUDED.recorded_at_utc >= latest_device_state.recorded_at_utc;
                """,
                    row,
                    tx);
            }


            var lastRow = rows[^1];

            await connection.ExecuteAsync(
                """
            INSERT INTO projection_checkpoints (
                projection_name,
                last_recorded_at_utc,
                last_id,
                updated_at_utc
            )
            VALUES (
                @ProjectionName,
                @LastRecordedAtUtc,
                @LastId,
                now()
            )
            ON CONFLICT (projection_name)
            DO UPDATE
            SET
                last_recorded_at_utc = EXCLUDED.last_recorded_at_utc,
                last_id = EXCLUDED.last_id,
                updated_at_utc = now();
            """,
                new
                {
                    ProjectionName,
                    LastRecordedAtUtc = lastRow.RecordedAtUtc,
                    LastId = lastRow.Id
                },
                tx);

            await tx.CommitAsync(ct);

            _logger.LogInformation(
                "Projected {Count} telemetry rows into latest_device_state.",
                rows.Count);
        }
        catch (NpgsqlException ex)
        {
            // 10061 (No connection could be made) veya 11001 (Host not found) gibi Socket hatalarını yakalar
            if (ex.InnerException is System.Net.Sockets.SocketException)
            {
                _logger.LogWarning("Veritabanı bağlantısı koptu (Port Forwarding pasif olabilir). Havuz temizleniyor...");

                // KRİTİK ADIM: 
                // PF kapandığında havuzda biriken tüm o 'bozuk' bağlantıları zorla temizleriz.
                // Böylece sen PF'yi tekrar açtığında, Npgsql eski bozuk bağlantıları denemek yerine 
                // sıfırdan el sıkışma (handshake) başlatır.
                NpgsqlConnection.ClearAllPools();
            }

            throw; // Ana ExecuteAsync döngüsündeki catch bloğu bunu yakalayıp 2 saniye bekletecek.
        }
    }

    private sealed class TelemetryProjectionRow
    {
        public Guid Id { get; set; }
        public Guid DeviceId { get; set; }
        public Guid TenantId { get; set; }
        public string MetricType { get; set; } = default!;
        public decimal Value { get; set; }
        public DateTime RecordedAtUtc { get; set; }
    }


    private sealed class ProjectionCheckpoint
    {
        public DateTime LastRecordedAtUtc { get; set; }
        public Guid LastId { get; set; }
    }
}

