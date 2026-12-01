using System.Threading.Channels;
using Npgsql;

namespace QuicUnifiedServer;

public sealed record ChatMessageRecord(
    long Id,
    string RoomId,
    string SenderId,
    string Message,
    DateTimeOffset CreatedAt
);

public sealed class ChatRepository(NpgsqlDataSource dataSource)
{
    public async Task EnsureSchemaAsync(CancellationToken ct = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        const string sql = """
            CREATE TABLE IF NOT EXISTS chat_messages (
                id BIGSERIAL PRIMARY KEY,
                room_id VARCHAR(128) NOT NULL,
                sender_id VARCHAR(128) NOT NULL,
                message TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_chat_messages_room_id_id_desc
                ON chat_messages (room_id, id DESC);
            """;
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<List<ChatMessageRecord>> GetRecentMessagesAsync(string roomId, int limit = 50, CancellationToken ct = default)
    {
        var list = new List<ChatMessageRecord>(limit);
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        const string sql = """
            SELECT id, room_id, sender_id, message, created_at
            FROM chat_messages
            WHERE room_id = @roomId
            ORDER BY id DESC
            LIMIT @limit;
            """;
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("roomId", roomId);
        cmd.Parameters.AddWithValue("limit", limit);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            list.Add(new ChatMessageRecord(
                reader.GetInt64(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetString(3),
                reader.GetFieldValue<DateTimeOffset>(4)
            ));
        }

        list.Reverse();
        return list;
    }

    public async Task BulkInsertAsync(IReadOnlyList<ChatMessageRecord> batch, CancellationToken ct = default)
    {
        if (batch.Count == 0) return;

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var writer = await conn.BeginBinaryImportAsync(
            "COPY chat_messages (room_id, sender_id, message, created_at) FROM STDIN (FORMAT BINARY)", ct);

        foreach (var item in batch)
        {
            await writer.StartRowAsync(ct);
            await writer.WriteAsync(item.RoomId, NpgsqlTypes.NpgsqlDbType.Varchar, ct);
            await writer.WriteAsync(item.SenderId, NpgsqlTypes.NpgsqlDbType.Varchar, ct);
            await writer.WriteAsync(item.Message, NpgsqlTypes.NpgsqlDbType.Text, ct);
            await writer.WriteAsync(item.CreatedAt.UtcDateTime, NpgsqlTypes.NpgsqlDbType.TimestampTz, ct);
        }

        await writer.CompleteAsync(ct);
    }
}

public sealed class DbBatchWriterWorker(
    ChatRepository repository,
    ILogger<DbBatchWriterWorker> logger) : BackgroundService
{
    private readonly Channel<ChatMessageRecord> _queue = Channel.CreateBounded<ChatMessageRecord>(
        new BoundedChannelOptions(50_000)
        {
            FullMode = BoundedChannelFullMode.Wait
        });

    public ValueTask EnqueueAsync(ChatMessageRecord record, CancellationToken ct = default)
        => _queue.Writer.WriteAsync(record, ct);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var batch = new List<ChatMessageRecord>(500);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (!await _queue.Reader.WaitToReadAsync(stoppingToken))
                    break;

                while (batch.Count < 500 && _queue.Reader.TryRead(out var item))
                {
                    batch.Add(item);
                }

                if (batch.Count > 0)
                {
                    await repository.BulkInsertAsync(batch, stoppingToken);
                    batch.Clear();
                }
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "[DbBatchWriterWorker] BulkInsert 실패");
                batch.Clear();
                await Task.Delay(500, stoppingToken);
            }
        }
    }
}
