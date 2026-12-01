using System.Text.Json;
using StackExchange.Redis;

namespace QuicUnifiedServer.Backplanes;

/// <summary>
/// [옵션 1] Redis Pub/Sub + 분산 상태 저장소(Set/Hash) 기반 표준 클러스터 백플레인
/// - 분산 세션 맵: Hash "wt:cluster:sessions" (userId -> nodeId)
/// - 분산 방 구독자: Set "wt:cluster:room:{roomId}:members"
/// - 실시간 브로드캐스트 & 소용량 바이너리 청크 릴레이: Redis Pub/Sub
/// </summary>
public sealed class RedisSessionBackplane : ISessionBackplane
{
    private readonly string _connectionString;
    private readonly string _prefix;
    private readonly string _nodeId;
    private readonly ILogger<RedisSessionBackplane> _logger;

    private ConnectionMultiplexer? _mux;
    private ISubscriber? _sub;
    private IDatabase? _db;
    private Func<BackplaneEnvelope, Task>? _localHandler;

    public string ProviderName => "Redis";

    private RedisChannel BroadcastChannel => RedisChannel.Literal($"{_prefix}:broadcast");

    public RedisSessionBackplane(IConfiguration config, ILogger<RedisSessionBackplane> logger)
    {
        _connectionString = config["Backplane:Redis:ConnectionString"] ?? "localhost:6379,abortConnect=false";
        _prefix = config["Backplane:Redis:ChannelPrefix"] ?? "wt:cluster";
        _nodeId = config["NodeId"] ?? Environment.MachineName;
        _logger = logger;
    }

    public void BindLocalDispatcher(Func<BackplaneEnvelope, Task> localHandler)
        => _localHandler = localHandler;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _mux = await ConnectionMultiplexer.ConnectAsync(_connectionString);
        _sub = _mux.GetSubscriber();
        _db = _mux.GetDatabase();

        await _sub.SubscribeAsync(BroadcastChannel, async (_, value) =>
        {
            if (value.IsNullOrEmpty || _localHandler is null) return;
            try
            {
                var env = JsonSerializer.Deserialize<BackplaneEnvelope>((byte[])value!);
                if (env is not null)
                {
                    await _localHandler(env);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "[RedisBackplane] 수신 메시지 역직렬화 오류");
            }
        });

        _logger.LogInformation("[Backplane: Redis] 연결 완료 (NodeId={NodeId}, Prefix={Prefix})", _nodeId, _prefix);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_sub is not null)
            await _sub.UnsubscribeAllAsync();
    }

    public async Task RegisterUserSessionAsync(string userId, string nodeId, CancellationToken ct = default)
    {
        if (_db is null) return;
        await _db.HashSetAsync($"{_prefix}:sessions", userId, nodeId);
    }

    public async Task UnregisterUserSessionAsync(string userId, string nodeId, CancellationToken ct = default)
    {
        if (_db is null) return;
        var current = await _db.HashGetAsync($"{_prefix}:sessions", userId);
        if (current == nodeId)
        {
            await _db.HashDeleteAsync($"{_prefix}:sessions", userId);
        }
    }

    public async Task AddRoomMemberAsync(string roomId, string userId, CancellationToken ct = default)
    {
        if (_db is null) return;
        await _db.SetAddAsync($"{_prefix}:room:{roomId}:members", userId);
    }

    public async Task RemoveRoomMemberAsync(string roomId, string userId, CancellationToken ct = default)
    {
        if (_db is null) return;
        await _db.SetRemoveAsync($"{_prefix}:room:{roomId}:members", userId);
    }

    public async Task PublishToTopicAsync(string topic, string rawJson, CancellationToken ct = default)
    {
        var env = new BackplaneEnvelope(_nodeId, BackplaneEnvelopeKind.TopicPublish, topic, PayloadJson: rawJson);
        await PublishEnvelopeAsync(env);
    }

    public async Task SendToUserAsync(string targetUserId, string rawJson, CancellationToken ct = default)
    {
        var env = new BackplaneEnvelope(_nodeId, BackplaneEnvelopeKind.DirectUserSignal, targetUserId, PayloadJson: rawJson);
        await PublishEnvelopeAsync(env);
    }

    public async Task RelaySmallFilePacketAsync(string roomId, byte[] packetBytes, CancellationToken ct = default)
    {
        var env = new BackplaneEnvelope(_nodeId, BackplaneEnvelopeKind.SmallFileChunk, roomId, BinaryPayload: packetBytes);
        await PublishEnvelopeAsync(env);
    }

    private async Task PublishEnvelopeAsync(BackplaneEnvelope env)
    {
        if (_sub is null)
        {
            if (_localHandler is not null) await _localHandler(env);
            return;
        }

        byte[] payload = JsonSerializer.SerializeToUtf8Bytes(env);
        await _sub.PublishAsync(BroadcastChannel, payload);
    }

    public async ValueTask DisposeAsync()
    {
        if (_mux is not null)
            await _mux.DisposeAsync();
    }
}
