#pragma warning disable CA2252
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Npgsql;
using QuicUnifiedServer;
using QuicUnifiedServer.Backplanes;

// ★ 반드시 CreateBuilder() 호출 전, 파일 최상단에 추가
AppContext.SetSwitch("Microsoft.AspNetCore.Server.Kestrel.Experimental.WebTransportAndH3Datagrams", true);

var builder = WebApplication.CreateBuilder(args);

// 1. 스레드 풀 고갈 방지 (10만 동시 접속 대비)
ThreadPool.SetMinThreads(workerThreads: 500, completionPortThreads: 500);

builder.WebHost.ConfigureKestrel(options =>
{
    options.Limits.MaxConcurrentConnections = 150_000;
    options.Limits.KeepAliveTimeout = TimeSpan.FromMinutes(10);
    options.Limits.MaxRequestBodySize = null;
    options.Limits.MinResponseDataRate = null;
    options.Limits.MinRequestBodyDataRate = null;
    options.Limits.Http3.MaxRequestHeaderFieldSize = 65536;

    options.ListenAnyIP(5001, listenOptions =>
    {
        listenOptions.Protocols = HttpProtocols.Http1AndHttp2AndHttp3;
        listenOptions.UseHttps(@"D:\quic-lan.pfx", "1234");
    });
});

// 2. PostgreSQL NpgsqlDataSource & Repository 등록
var pgConnString = builder.Configuration.GetConnectionString("Postgres")
    ?? "Host=localhost;Port=5432;Database=realtime_db;Username=postgres;Password=postgres;Pooling=true;Minimum Pool Size=10;Maximum Pool Size=50;";

builder.Services.AddSingleton(_ => new NpgsqlDataSourceBuilder(pgConnString).Build());
builder.Services.AddSingleton<ChatRepository>();

// 3. DB 배치 적재 워커 등록
builder.Services.AddSingleton<DbBatchWriterWorker>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<DbBatchWriterWorker>());

// 4. appsettings.json의 "Backplane:Provider" 옵션에 따라 클러스터 백플레인 동적 선택 (Redis | Postgres | Nats)
var backplaneProvider = builder.Configuration["Backplane:Provider"]?.Trim() ?? "Postgres";
switch (backplaneProvider.ToLowerInvariant())
{
    case "redis":
        builder.Services.AddSingleton<ISessionBackplane, RedisSessionBackplane>();
        break;
    case "nats":
    case "jetstream":
        builder.Services.AddSingleton<ISessionBackplane, NatsSessionBackplane>();
        break;
    case "postgres":
    case "postgresql":
    default:
        builder.Services.AddSingleton<ISessionBackplane, PostgresSessionBackplane>();
        break;
}
builder.Services.AddHostedService(sp => sp.GetRequiredService<ISessionBackplane>());

builder.Services.AddSingleton<QuicSessionBroker>();
builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
        policy.AllowAnyOrigin().AllowAnyHeader().AllowAnyMethod());
});

var app = builder.Build();

var nodeId = app.Configuration["NodeId"] ?? Environment.MachineName;
Console.WriteLine($"==================================================");
Console.WriteLine($"[Cluster Node Started] NodeId: {nodeId} | Backplane: {backplaneProvider}");
Console.WriteLine($"==================================================");

using (var scope = app.Services.CreateScope())
{
    var repo = scope.ServiceProvider.GetRequiredService<ChatRepository>();
    await repo.EnsureSchemaAsync();
}

// 다중 서버 공유 스토리지 경로(NFS/SMB 마운트 경로 등)를 appsettings.json의 Storage:UploadPath로 지정 가능
var configuredUploadPath = app.Configuration["Storage:UploadPath"] ?? "uploads";
var uploadRoot = Path.IsPathRooted(configuredUploadPath)
    ? configuredUploadPath
    : Path.Combine(app.Environment.ContentRootPath, configuredUploadPath);
Directory.CreateDirectory(uploadRoot);

app.UseCors();
app.UseStaticFiles();

app.Use(async (context, next) =>
{
    context.Response.Headers.AltSvc = "h3=\":5001\"; ma=86400";
    await next();
});

// =========================================================================
// [스트림 그룹 A] 단일 QUIC 연결 내 WebTransport 세션
// =========================================================================
app.Map("/wt/unified", async (HttpContext context, QuicSessionBroker broker) =>
{
    var wtFeature = context.Features.GetRequiredFeature<IHttpWebTransportFeature>();
    if (!wtFeature.IsWebTransportRequest)
    {
        context.Response.StatusCode = StatusCodes.Status400BadRequest;
        return;
    }

    var session = await wtFeature.AcceptAsync(context.RequestAborted);
    var clientId = context.Request.Query["userId"].ToString();
    if (string.IsNullOrEmpty(clientId)) clientId = Guid.NewGuid().ToString("N");

    await broker.HandleSessionAsync(clientId, session, context.RequestAborted);
});

// =========================================================================
// [스트림 그룹 B] 대용량 파일 하이브리드 아키텍처 (HTTP/3 스트리밍 업로드 & Range 다운로드)
// =========================================================================
app.MapPost("/api/files/upload", async (
    HttpRequest request,
    QuicSessionBroker broker,
    DbBatchWriterWorker batchWriter,
    CancellationToken ct) =>
{
    var roomId = request.Query["roomId"].ToString();
    var userId = request.Query["userId"].ToString();
    var rawFileName = request.Query["fileName"].ToString();

    Console.WriteLine($"[대용량 업로드 요청 수신] Node: {nodeId}, Room: {roomId}, User: {userId}, File: {rawFileName}");

    if (string.IsNullOrWhiteSpace(roomId) || string.IsNullOrWhiteSpace(rawFileName))
        return Results.BadRequest("roomId와 fileName 쿼리 파라미터가 필요합니다.");

    if (string.IsNullOrWhiteSpace(userId))
        userId = "anonymous";

    var safeOriginalName = Path.GetFileName(rawFileName);
    var fileId = $"{DateTimeOffset.UtcNow:yyyyMMddHHmmss}_{Guid.NewGuid():N}";
    var storedFileName = $"{fileId}_{safeOriginalName}";
    var fullPath = Path.Combine(uploadRoot, storedFileName);

    long totalBytes = 0;
    await using (var fs = new FileStream(
        fullPath,
        FileMode.CreateNew,
        FileAccess.Write,
        FileShare.None,
        bufferSize: 65536,
        useAsync: true))
    {
        await request.Body.CopyToAsync(fs, 65536, ct);
        totalBytes = fs.Length;
    }

    var downloadUrl = $"/api/files/{Uri.EscapeDataString(storedFileName)}";
    var now = DateTimeOffset.UtcNow;

    // 백플레인(Redis / Postgres / NATS)을 통해 클러스터의 모든 노드에 FILE_LINK 브로드캐스트
    var fileLinkPacket = JsonSerializer.Serialize(new
    {
        type = "FILE_LINK",
        room = roomId,
        from = userId,
        fileName = safeOriginalName,
        fileSize = totalBytes,
        url = downloadUrl,
        ts = now
    });
    await broker.PublishToTopicAsync(roomId, fileLinkPacket, ct);

    var historyMarker = $"__FILE_LINK__|{safeOriginalName}|{totalBytes}|{downloadUrl}";
    await batchWriter.EnqueueAsync(
        new ChatMessageRecord(0, roomId, userId, historyMarker, now),
        ct);

    Console.WriteLine($"[대용량 HTTP/3 업로드 완료] Node: {nodeId}, Room: {roomId}, File: {safeOriginalName} ({totalBytes} bytes)");

    return Results.Ok(new
    {
        fileName = safeOriginalName,
        fileSize = totalBytes,
        url = downloadUrl
    });
});

app.MapGet("/api/files/{storedFileName}", (string storedFileName) =>
{
    var safeName = Path.GetFileName(storedFileName);
    var fullPath = Path.Combine(uploadRoot, safeName);

    if (!File.Exists(fullPath))
        return Results.NotFound();

    var parts = safeName.Split('_', 3);
    var downloadName = parts.Length == 3 ? parts[2] : safeName;

    return Results.File(
        fullPath,
        contentType: "application/octet-stream",
        fileDownloadName: downloadName,
        enableRangeProcessing: true);
});

app.MapPost("/api/publish/{topic}", async (string topic, JsonElement payload, QuicSessionBroker broker, CancellationToken ct) =>
{
    await broker.PublishToTopicAsync(topic, payload.GetRawText(), ct);
    return Results.Accepted();
});

app.MapGet("/api/rooms/{roomId}/history", async (string roomId, ChatRepository repo, CancellationToken ct) =>
{
    var history = await repo.GetRecentMessagesAsync(roomId, limit: 50, ct);
    return Results.Ok(history);
});

app.MapGet("/health", () => Results.Ok(new { status = "Healthy", nodeId, backplane = backplaneProvider }));

app.Run();

// =========================================================================
// 로컬 QUIC 세션은 메모리에 유지하고, 클러스터 전파는 ISessionBackplane에 위임하는 브로커
// =========================================================================
public sealed class QuicSessionBroker
{
    private readonly ChatRepository _chatRepository;
    private readonly DbBatchWriterWorker _batchWriter;
    private readonly ISessionBackplane _backplane;
    private readonly string _nodeId;

    // 각 서버 노드에 직접 물려있는 물리적 QUIC 세션 및 송신 채널
    private readonly ConcurrentDictionary<string, Channel<string>> _localClients = new();
    private readonly ConcurrentDictionary<string, IWebTransportSession> _localSessions = new();
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, byte>> _localTopics = new();

    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNameCaseInsensitive = true
    };

    public QuicSessionBroker(
        ChatRepository chatRepository,
        DbBatchWriterWorker batchWriter,
        ISessionBackplane backplane,
        IConfiguration config)
    {
        _chatRepository = chatRepository;
        _batchWriter = batchWriter;
        _backplane = backplane;
        _nodeId = config["NodeId"] ?? Environment.MachineName;

        // 백플레인(Redis / Postgres / NATS)으로부터 클러스터 이벤트 수신 시 로컬 세션으로 디스패치
        _backplane.BindLocalDispatcher(HandleBackplaneEventAsync);
    }

    private async Task HandleBackplaneEventAsync(BackplaneEnvelope env)
    {
        switch (env.Kind)
        {
            case BackplaneEnvelopeKind.TopicPublish:
                if (env.PayloadJson is not null && _localTopics.TryGetValue(env.Target, out var subscribers))
                {
                    foreach (var subUserId in subscribers.Keys)
                    {
                        if (_localClients.TryGetValue(subUserId, out var channel))
                        {
                            channel.Writer.TryWrite(env.PayloadJson);
                        }
                    }
                }
                break;

            case BackplaneEnvelopeKind.DirectUserSignal:
                if (env.PayloadJson is not null && _localClients.TryGetValue(env.Target, out var targetChannel))
                {
                    targetChannel.Writer.TryWrite(env.PayloadJson);
                }
                break;

            case BackplaneEnvelopeKind.SmallFileChunk:
                if (env.BinaryPayload is not null && _localTopics.TryGetValue(env.Target, out var fileReceivers))
                {
                    foreach (var memberId in fileReceivers.Keys)
                    {
                        if (_localSessions.TryGetValue(memberId, out var targetSession))
                        {
                            _ = SendBinaryPacketToSessionAsync(targetSession, env.BinaryPayload);
                        }
                    }
                }
                break;
        }
    }

    private static async Task SendBinaryPacketToSessionAsync(IWebTransportSession session, byte[] fullPacket)
    {
        try
        {
            var outStream = await session.OpenUnidirectionalStreamAsync(CancellationToken.None);
            if (outStream is null) return;

            await using (outStream)
            {
                var writer = outStream.Transport.Output;
                await writer.WriteAsync(fullPacket);
                await writer.FlushAsync();
                await writer.CompleteAsync();
            }
        }
        catch { /* 끊긴 세션 무시 */ }
    }

    public async Task HandleSessionAsync(string userId, IWebTransportSession session, CancellationToken ct)
    {
        var outboundChannel = Channel.CreateBounded<string>(new BoundedChannelOptions(256)
        {
            FullMode = BoundedChannelFullMode.DropOldest
        });

        _localClients[userId] = outboundChannel;
        _localSessions[userId] = session;
        await _backplane.RegisterUserSessionAsync(userId, _nodeId, ct);

        Console.WriteLine($"[QUIC Connected] Node: {_nodeId} | User: {userId} (로컬 접속자: {_localClients.Count})");

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var token = linkedCts.Token;

        try
        {
            var serverPushTask = Task.Run(async () =>
            {
                var uniStream = await session.OpenUnidirectionalStreamAsync(token);
                if (uniStream is null) return;

                await using var writer = new StreamWriter(uniStream.Transport.Output.AsStream(), Encoding.UTF8) { AutoFlush = true };
                await foreach (var message in outboundChannel.Reader.ReadAllAsync(token))
                {
                    await writer.WriteLineAsync(message);
                }
            }, token);

            var clientStreamAcceptTask = Task.Run(async () =>
            {
                while (!token.IsCancellationRequested)
                {
                    var inboundStream = await session.AcceptStreamAsync(token);
                    if (inboundStream is null) break;

                    _ = DispatchClientStreamAsync(userId, inboundStream, token);
                }
            }, token);

            var heartbeatTask = Task.Run(async () =>
            {
                using var timer = new PeriodicTimer(TimeSpan.FromSeconds(20));
                while (await timer.WaitForNextTickAsync(token))
                {
                    outboundChannel.Writer.TryWrite("{\"type\":\"PING\"}");
                }
            }, token);

            await Task.WhenAny(serverPushTask, clientStreamAcceptTask, heartbeatTask);
        }
        catch (OperationCanceledException) { }
        finally
        {
            linkedCts.Cancel();
            _localClients.TryRemove(userId, out _);
            _localSessions.TryRemove(userId, out _);
            await _backplane.UnregisterUserSessionAsync(userId, _nodeId, CancellationToken.None);

            foreach (var kvp in _localTopics)
            {
                if (kvp.Value.TryRemove(userId, out _))
                {
                    await _backplane.RemoveRoomMemberAsync(kvp.Key, userId, CancellationToken.None);
                }
            }

            Console.WriteLine($"[QUIC Disconnected] Node: {_nodeId} | User: {userId}");
        }
    }

    private async Task DispatchClientStreamAsync(string userId, ConnectionContext stream, CancellationToken ct)
    {
        var reader = stream.Transport.Input;
        ReadResult peekResult = await reader.ReadAsync(ct);
        ReadOnlySequence<byte> buffer = peekResult.Buffer;

        if (buffer.IsEmpty)
        {
            await stream.DisposeAsync();
            return;
        }

        byte firstByte = buffer.FirstSpan[0];
        reader.AdvanceTo(buffer.Start, buffer.Start);

        if (firstByte == (byte)'{')
        {
            await ProcessClientStreamAsync(userId, stream, ct);
        }
        else
        {
            await RelayIncomingFileStreamAsync(userId, stream, ct);
        }
    }

    private async Task ProcessClientStreamAsync(string userId, ConnectionContext stream, CancellationToken ct)
    {
        var reader = stream.Transport.Input;
        await using var writer = new StreamWriter(stream.Transport.Output.AsStream(), Encoding.UTF8) { AutoFlush = true };

        while (!ct.IsCancellationRequested)
        {
            ReadResult result = await reader.ReadAsync(ct);
            ReadOnlySequence<byte> buffer = result.Buffer;

            while (TryReadLine(ref buffer, out string? line))
            {
                if (string.IsNullOrWhiteSpace(line)) continue;

                var msg = JsonSerializer.Deserialize<QuicEnvelope>(line, JsonOpts);
                if (msg is null) continue;

                switch (msg.Type?.ToUpperInvariant())
                {
                    case "PING":
                        break;

                    case "SUBSCRIBE":
                        {
                            var subs = _localTopics.GetOrAdd(msg.Target, _ => new ConcurrentDictionary<string, byte>());
                            subs[userId] = 1;
                            await _backplane.AddRoomMemberAsync(msg.Target, userId, ct);

                            var recentMessages = await _chatRepository.GetRecentMessagesAsync(msg.Target, limit: 50, ct);
                            var historyPacket = JsonSerializer.Serialize(new
                            {
                                type = "HISTORY",
                                room = msg.Target,
                                messages = recentMessages.Select(m => new
                                {
                                    id = m.Id,
                                    from = m.SenderId,
                                    data = m.Message,
                                    ts = m.CreatedAt
                                })
                            });

                            await writer.WriteLineAsync(historyPacket);
                            break;
                        }

                    case "CHAT":
                        {
                            var now = DateTimeOffset.UtcNow;
                            var chatJson = JsonSerializer.Serialize(new
                            {
                                type = "CHAT",
                                room = msg.Target,
                                from = userId,
                                node = _nodeId,
                                data = msg.Data,
                                ts = now
                            });

                            // 백플레인(Redis / Postgres / NATS)을 통해 모든 클러스터 노드로 브로드캐스트
                            await PublishToTopicAsync(msg.Target, chatJson, ct);

                            await _batchWriter.EnqueueAsync(
                                new ChatMessageRecord(0, msg.Target, userId, msg.Data, now),
                                ct);
                            break;
                        }

                    case "WEBRTC_SIGNAL":
                        {
                            var signalJson = JsonSerializer.Serialize(new
                            {
                                type = "WEBRTC_SIGNAL",
                                from = userId,
                                data = msg.Data
                            });
                            await _backplane.SendToUserAsync(msg.Target, signalJson, ct);
                            break;
                        }
                }
            }

            reader.AdvanceTo(buffer.Start, buffer.End);
            if (result.IsCompleted) break;
        }
    }

    private static bool TryReadLine(ref ReadOnlySequence<byte> buffer, out string? line)
    {
        SequencePosition? position = buffer.PositionOf((byte)'\n');
        if (position is null)
        {
            line = null;
            return false;
        }

        line = Encoding.UTF8.GetString(buffer.Slice(0, position.Value)).TrimEnd('\r');
        buffer = buffer.Slice(buffer.GetPosition(1, position.Value));
        return true;
    }

    public Task PublishToTopicAsync(string topic, string rawJson, CancellationToken ct = default)
        => _backplane.PublishToTopicAsync(topic, rawJson, ct);

    private static async Task<byte[]?> ReadExactBytesAsync(PipeReader reader, int length, CancellationToken token)
    {
        var resultBuffer = new byte[length];
        int offset = 0;

        while (offset < length)
        {
            ReadResult result = await reader.ReadAsync(token);
            ReadOnlySequence<byte> buffer = result.Buffer;

            if (buffer.IsEmpty && result.IsCompleted)
                return null;

            int toCopy = (int)Math.Min(buffer.Length, length - offset);
            buffer.Slice(0, toCopy).CopyTo(resultBuffer.AsSpan(offset, toCopy));
            offset += toCopy;

            reader.AdvanceTo(buffer.GetPosition(toCopy));
        }

        return resultBuffer;
    }

    private async Task RelayIncomingFileStreamAsync(string senderId, ConnectionContext inboundStream, CancellationToken token)
    {
        await using (inboundStream)
        {
            var reader = inboundStream.Transport.Input;

            var lenBuf = await ReadExactBytesAsync(reader, 4, token);
            if (lenBuf is null) return;

            int metaLen = BinaryPrimitives.ReadInt32BigEndian(lenBuf);
            if (metaLen <= 0 || metaLen > 16_384) return;

            var metaBuf = await ReadExactBytesAsync(reader, metaLen, token);
            if (metaBuf is null) return;

            var meta = JsonSerializer.Deserialize<FileMetaEnvelope>(metaBuf, JsonOpts);
            if (meta is null || string.IsNullOrEmpty(meta.RoomId)) return;

            // 소용량 파일(5MB 이하)은 전체 프레임([4바이트 길이]+[메타]+[바이너리])을 조립해 백플레인으로 클러스터 릴레이
            using var ms = new MemoryStream();
            await ms.WriteAsync(lenBuf, token);
            await ms.WriteAsync(metaBuf, token);

            while (true)
            {
                ReadResult readResult = await reader.ReadAsync(token);
                ReadOnlySequence<byte> buffer = readResult.Buffer;

                if (!buffer.IsEmpty)
                {
                    foreach (ReadOnlyMemory<byte> segment in buffer)
                    {
                        await ms.WriteAsync(segment, token);
                    }
                }

                reader.AdvanceTo(buffer.End);
                if (readResult.IsCompleted) break;
            }

            await _backplane.RelaySmallFilePacketAsync(meta.RoomId, ms.ToArray(), token);
            Console.WriteLine($"[소용량 클러스터 릴레이] Node: {_nodeId}, Room: {meta.RoomId}, File: {meta.FileName}");
        }
    }
}

public record QuicEnvelope(string Type, string Target, string Data);
public record FileMetaEnvelope(string Type, string RoomId, string From, string FileName, long FileSize, string MimeType);
