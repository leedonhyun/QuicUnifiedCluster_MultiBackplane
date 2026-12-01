using System.Text.Json;

namespace QuicUnifiedServer.Backplanes;

public enum BackplaneEnvelopeKind
{
    TopicPublish,
    DirectUserSignal,
    SmallFileChunk
}

public sealed record BackplaneEnvelope(
    string SourceNodeId,
    BackplaneEnvelopeKind Kind,
    string Target,
    string? PayloadJson = null,
    byte[]? BinaryPayload = null
);

public interface ISessionBackplane : IHostedService, IAsyncDisposable
{
    string ProviderName { get; }

    Task RegisterUserSessionAsync(string userId, string nodeId, CancellationToken ct = default);
    Task UnregisterUserSessionAsync(string userId, string nodeId, CancellationToken ct = default);

    Task AddRoomMemberAsync(string roomId, string userId, CancellationToken ct = default);
    Task RemoveRoomMemberAsync(string roomId, string userId, CancellationToken ct = default);

    Task PublishToTopicAsync(string topic, string rawJson, CancellationToken ct = default);
    Task SendToUserAsync(string targetUserId, string rawJson, CancellationToken ct = default);
    Task RelaySmallFilePacketAsync(string roomId, byte[] packetBytes, CancellationToken ct = default);

    void BindLocalDispatcher(Func<BackplaneEnvelope, Task> localHandler);
}
