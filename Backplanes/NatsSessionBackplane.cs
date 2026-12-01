using System.Text.Json;
using NATS.Client.Core;

namespace QuicUnifiedServer.Backplanes;

/// <summary>
/// [옵션 3] NATS 기반 고성능/대규모 이벤트 백플레인
/// - Subject 계층화: wt.cluster.room.{roomId}, wt.cluster.user.{userId}, wt.cluster.file.{roomId}
/// - 와일드카드 구독(wt.cluster.>)으로 모든 클러스터 노드 간 초저지연(Sub-millisecond) 라우팅
/// </summary>
public sealed class NatsSessionBackplane : ISessionBackplane
{
    private readonly string _natsUrl;
    private readonly string _subjectPrefix;
    private readonly string _nodeId;
    private readonly ILogger<NatsSessionBackplane> _logger;

    private NatsConnection? _nats;
    private CancellationTokenSource? _subCts;
    private Task? _subLoopTask;
    private Func<BackplaneEnvelope, Task>? _localHandler;

    public string ProviderName => "Nats";

    public NatsSessionBackplane(IConfiguration config, ILogger<NatsSessionBackplane> logger)
    {
        _natsUrl = config["Backplane:Nats:Url"] ?? "nats://localhost:4222";
        _subjectPrefix = config["Backplane:Nats:SubjectPrefix"] ?? "wt.cluster";
        _nodeId = config["NodeId"] ?? Environment.MachineName;
        _logger = logger;
    }

    public void BindLocalDispatcher(Func<BackplaneEnvelope, Task> localHandler)
        => _localHandler = localHandler;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var opts = NatsOpts.Default with { Url = _natsUrl, Name = $"QuicUnified-{_nodeId}" };
        _nats = new NatsConnection(opts);
        await _nats.ConnectAsync();

        _subCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _subLoopTask = Task.Run(() => SubscribeLoopAsync(_subCts.Token), _subCts.Token);

        _logger.LogInformation("[Backplane: NATS] 연결 완료 (NodeId={NodeId}, Url={Url}, Subject={Prefix}.>)", _nodeId, _natsUrl, _subjectPrefix);
    }

    private async Task SubscribeLoopAsync(CancellationToken ct)
    {
        if (_nats is null) return;

        await foreach (var msg in _nats.SubscribeAsync<byte[]>($"{_subjectPrefix}.>", cancellationToken: ct))
        {
            if (msg.Data is null || _localHandler is null) continue;
            try
            {
                var env = JsonSerializer.Deserialize<BackplaneEnvelope>(msg.Data);
                if (env is not null)
                {
                    await _localHandler(env);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "[NatsBackplane] 메시지 처리 오류");
            }
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_subCts is not null)
        {
            _subCts.Cancel();
            if (_subLoopTask is not null)
            {
                try { await _subLoopTask; } catch { }
            }
        }
    }

    public Task RegisterUserSessionAsync(string userId, string nodeId, CancellationToken ct = default) => Task.CompletedTask;
    public Task UnregisterUserSessionAsync(string userId, string nodeId, CancellationToken ct = default) => Task.CompletedTask;
    public Task AddRoomMemberAsync(string roomId, string userId, CancellationToken ct = default) => Task.CompletedTask;
    public Task RemoveRoomMemberAsync(string roomId, string userId, CancellationToken ct = default) => Task.CompletedTask;

    public async Task PublishToTopicAsync(string topic, string rawJson, CancellationToken ct = default)
    {
        var env = new BackplaneEnvelope(_nodeId, BackplaneEnvelopeKind.TopicPublish, topic, PayloadJson: rawJson);
        await PublishNatsAsync($"{_subjectPrefix}.room.{topic}", env, ct);
    }

    public async Task SendToUserAsync(string targetUserId, string rawJson, CancellationToken ct = default)
    {
        var env = new BackplaneEnvelope(_nodeId, BackplaneEnvelopeKind.DirectUserSignal, targetUserId, PayloadJson: rawJson);
        await PublishNatsAsync($"{_subjectPrefix}.user.{targetUserId}", env, ct);
    }

    public async Task RelaySmallFilePacketAsync(string roomId, byte[] packetBytes, CancellationToken ct = default)
    {
        var env = new BackplaneEnvelope(_nodeId, BackplaneEnvelopeKind.SmallFileChunk, roomId, BinaryPayload: packetBytes);
        await PublishNatsAsync($"{_subjectPrefix}.file.{roomId}", env, ct);
    }

    private async Task PublishNatsAsync(string subject, BackplaneEnvelope env, CancellationToken ct)
    {
        if (_nats is null)
        {
            if (_localHandler is not null) await _localHandler(env);
            return;
        }

        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(env);
        await _nats.PublishAsync(subject, bytes, cancellationToken: ct);
    }

    public async ValueTask DisposeAsync()
    {
        _subCts?.Dispose();
        if (_nats is not null)
            await _nats.DisposeAsync();
    }
}
