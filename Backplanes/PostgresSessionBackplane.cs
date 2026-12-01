using System.Text.Json;
using Npgsql;

namespace QuicUnifiedServer.Backplanes;

/// <summary>
/// [옵션 2] PostgreSQL LISTEN / NOTIFY 기반 클러스터 백플레인 (추가 인프라 불필요)
/// - 전담 NpgsqlConnection 1개로 LISTEN 유지 및 pg_notify 발행
/// - pg_notify 8KB 페이로드 제한을 고려하여 채팅/FILE_LINK/시그널링 전파
/// </summary>
public sealed class PostgresSessionBackplane : ISessionBackplane
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly string _channelName;
    private readonly string _nodeId;
    private readonly ILogger<PostgresSessionBackplane> _logger;

    private CancellationTokenSource? _listenCts;
    private Task? _listenLoopTask;
    private Func<BackplaneEnvelope, Task>? _localHandler;

    public string ProviderName => "Postgres";

    public PostgresSessionBackplane(
        NpgsqlDataSource dataSource,
        IConfiguration config,
        ILogger<PostgresSessionBackplane> logger)
    {
        _dataSource = dataSource;
        _channelName = config["Backplane:Postgres:ChannelName"] ?? "wt_cluster_events";
        _nodeId = config["NodeId"] ?? Environment.MachineName;
        _logger = logger;
    }

    public void BindLocalDispatcher(Func<BackplaneEnvelope, Task> localHandler)
        => _localHandler = localHandler;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _listenCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _listenLoopTask = Task.Run(() => ListenLoopAsync(_listenCts.Token), _listenCts.Token);
        _logger.LogInformation("[Backplane: Postgres LISTEN/NOTIFY] 시작 (NodeId={NodeId}, Channel={Channel})", _nodeId, _channelName);
        return Task.CompletedTask;
    }

    private async Task ListenLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using var conn = await _dataSource.OpenConnectionAsync(ct);
                conn.Notification += async (_, args) =>
                {
                    if (_localHandler is null || string.IsNullOrEmpty(args.Payload)) return;
                    try
                    {
                        var env = JsonSerializer.Deserialize<BackplaneEnvelope>(args.Payload);
                        if (env is not null)
                        {
                            await _localHandler(env);
                        }
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "[PostgresBackplane] Notification 처리 오류");
                    }
                };

                await using (var cmd = new NpgsqlCommand($"LISTEN {_channelName};", conn))
                {
                    await cmd.ExecuteNonQueryAsync(ct);
                }

                // PostgreSQL 서버로부터 알림이 도착할 때까지 비동기 대기
                while (!ct.IsCancellationRequested)
                {
                    await conn.WaitAsync(ct);
                }
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "[PostgresBackplane] LISTEN 연결 끊김. 2초 후 재연결...");
                await Task.Delay(2000, ct);
            }
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_listenCts is not null)
        {
            _listenCts.Cancel();
            if (_listenLoopTask is not null)
            {
                try { await _listenLoopTask; } catch { }
            }
        }
    }

    // PostgreSQL 모드에서는 DB 부하 방지를 위해 세션 위치는 로컬 상태 및 DB 이력에 위임
    public Task RegisterUserSessionAsync(string userId, string nodeId, CancellationToken ct = default) => Task.CompletedTask;
    public Task UnregisterUserSessionAsync(string userId, string nodeId, CancellationToken ct = default) => Task.CompletedTask;
    public Task AddRoomMemberAsync(string roomId, string userId, CancellationToken ct = default) => Task.CompletedTask;
    public Task RemoveRoomMemberAsync(string roomId, string userId, CancellationToken ct = default) => Task.CompletedTask;

    public Task PublishToTopicAsync(string topic, string rawJson, CancellationToken ct = default)
        => NotifyAsync(new BackplaneEnvelope(_nodeId, BackplaneEnvelopeKind.TopicPublish, topic, PayloadJson: rawJson), ct);

    public Task SendToUserAsync(string targetUserId, string rawJson, CancellationToken ct = default)
        => NotifyAsync(new BackplaneEnvelope(_nodeId, BackplaneEnvelopeKind.DirectUserSignal, targetUserId, PayloadJson: rawJson), ct);

    public async Task RelaySmallFilePacketAsync(string roomId, byte[] packetBytes, CancellationToken ct = default)
    {
        var env = new BackplaneEnvelope(_nodeId, BackplaneEnvelopeKind.SmallFileChunk, roomId, BinaryPayload: packetBytes);
        string json = JsonSerializer.Serialize(env);

        // pg_notify 최대 크기(8000 bytes) 초과 시 로컬 세션에만 전달하고 대용량 HTTP/3 경로 권장 로그 출력
        if (System.Text.Encoding.UTF8.GetByteCount(json) > 7800)
        {
            _logger.LogWarning("[PostgresBackplane] pg_notify 8KB 한도 초과 소용량 릴레이는 로컬 노드에만 전달됩니다. 다중 노드 파일 공유는 HTTP/3 업로드를 사용하세요.");
            if (_localHandler is not null) await _localHandler(env);
            return;
        }

        await NotifyAsync(env, ct);
    }

    private async Task NotifyAsync(BackplaneEnvelope env, CancellationToken ct)
    {
        string json = JsonSerializer.Serialize(env);
        await using var conn = await _dataSource.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand("SELECT pg_notify(@ch, @payload);", conn);
        cmd.Parameters.AddWithValue("ch", _channelName);
        cmd.Parameters.AddWithValue("payload", json);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public ValueTask DisposeAsync()
    {
        _listenCts?.Dispose();
        return ValueTask.CompletedTask;
    }
}
