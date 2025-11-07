using System;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Azure.Messaging.EventHubs;
using Azure.Storage.Queues;
using Azure.Storage.Queues.Models;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;
using Microsoft.Data.SqlClient;

namespace Events
{
    public class ProcessEventHub
    {
        private readonly ILogger _logger;
        private readonly QueueClient _dlqClient;
        private readonly string _dlqQueueName = "events-dlq";
        private readonly int _maxPerEventRetries = 2; // try X times before DLQ

        public ProcessEventHub(ILoggerFactory loggerFactory)
        {
            _logger = loggerFactory.CreateLogger<ProcessEventHub>();

            // DLQ connection string from app settings
            var dlqConn = Environment.GetEnvironmentVariable("DLQ_StorageConnectionString");
            if (!string.IsNullOrWhiteSpace(dlqConn))
            {
                _dlqClient = new QueueClient(dlqConn, _dlqQueueName);
                _dlqClient.CreateIfNotExists(); // safe-noop if already exists
            }
        }

        [Function("ProcessEventHub")]
        public async Task Run([EventHubTrigger("events", Connection = "EventHubConnectionAppSetting")] EventData[] events)
        {
            if (events == null || events.Length == 0) return;

            var sqlConnStr = Environment.GetEnvironmentVariable("SqlConnectionString");
            if (string.IsNullOrWhiteSpace(sqlConnStr))
            {
                _logger.LogError("SqlConnectionString is not configured.");
                throw new InvalidOperationException("SqlConnectionString missing");
            }

            using var conn = new SqlConnection(sqlConnStr);
            await conn.OpenAsync();
            using var tx = conn.BeginTransaction();

            try
            {
                foreach (var ev in events)
                {
                    string body = ev.EventBody.ToString();
                    bool processed = false;
                    Exception lastEx = null;

                    for (int attempt = 1; attempt <= _maxPerEventRetries; attempt++)
                    {
                        try
                        {
                            // parse fields (adjust to your schema)
                            using var doc = JsonDocument.Parse(body);
                            var root = doc.RootElement;

                            Guid eventId = root.TryGetProperty("event_id", out var idEl) && idEl.ValueKind == JsonValueKind.String
                                ? Guid.Parse(idEl.GetString())
                                : Guid.NewGuid();

                            long tsMillis = root.GetProperty("ts").GetInt64();
                            DateTime createdAt = DateTimeOffset.FromUnixTimeMilliseconds(tsMillis).UtcDateTime;

                            string userId = root.TryGetProperty("user_id", out var u) ? u.GetString() ?? "" : "";
                            string eventType = root.TryGetProperty("type", out var t) ? t.GetString() ?? "" : "";
                            string payload = root.TryGetProperty("payload", out var p) ? p.GetRawText() : "{}";

                            // Idempotent insert: IF NOT EXISTS
                            using var cmd = conn.CreateCommand();
                            cmd.Transaction = tx;
                            cmd.CommandText = @"
IF NOT EXISTS (SELECT 1 FROM dbo.ProcessedEvents WHERE EventId = @EventId)
    INSERT INTO dbo.ProcessedEvents (EventId, EventType, CreatedAt, UserId, Payload)
    VALUES (@EventId, @EventType, @CreatedAt, @UserId, @Payload);";
                            cmd.Parameters.AddWithValue("@EventId", eventId);
                            cmd.Parameters.AddWithValue("@EventType", (object)eventType ?? DBNull.Value);
                            cmd.Parameters.AddWithValue("@CreatedAt", createdAt);
                            cmd.Parameters.AddWithValue("@UserId", (object)userId ?? DBNull.Value);
                            cmd.Parameters.AddWithValue("@Payload", (object)payload ?? DBNull.Value);

                            await cmd.ExecuteNonQueryAsync();

                            processed = true;
                            break; // success
                        }
                        catch (SqlException sqlEx)
                        {
                            // treat transient SQL errors vs permanent
                            lastEx = sqlEx;
                            _logger.LogWarning(sqlEx, "SQL error on attempt {attempt} for event: {body}", attempt, body);

                            // small backoff for transient cases
                            await Task.Delay(100 * attempt);
                        }
                        catch (JsonException jsonEx)
                        {
                            // Malformed payload -> don't retry
                            lastEx = jsonEx;
                            _logger.LogError(jsonEx, "Malformed JSON for event, will DLQ: {body}", body);
                            break;
                        }
                        catch (Exception ex)
                        {
                            lastEx = ex;
                            _logger.LogWarning(ex, "Processing error on attempt {attempt} for event", attempt);
                            await Task.Delay(100 * attempt);
                        }
                    }

                    if (!processed)
                    {
                        // send to DLQ with metadata
                        await SendToDlqAsync(body, lastEx);
                        _logger.LogWarning("Sent event to DLQ after failures. EventBody: {body}", body);
                        // do NOT throw — continue with the next event so we can checkpoint this batch
                    }
                }

                tx.Commit();
                _logger.LogInformation("Batch committed successfully. Count={count}", events.Length);
            }
            catch (Exception ex)
            {
                try { tx.Rollback(); } catch { /* swallow */ }
                _logger.LogError(ex, "Fatal error processing batch; rethrowing to let Functions retry the batch.");
                throw; // let Functions runtime handle batch-level retry
            }
            finally
            {
                await conn.CloseAsync();
            }
        }

        private async Task SendToDlqAsync(string rawEventBody, Exception? ex)
        {
            try
            {
                if (_dlqClient == null) // no DLQ configured
                {
                    _logger.LogError("DLQ client not configured — DLQ_StorageConnectionString missing.");
                    return;
                }

                var dlqMessage = new
                {
                    originalEvent = rawEventBody,
                    error = ex?.ToString() ?? "unknown",
                    occurredAt = DateTime.UtcNow,
                };
                string dlqJson = JsonSerializer.Serialize(dlqMessage);

                // Storage Queues expect base64 or plain text; ensure safe length. Encode if needed.
                // Optionally you can compress or chunk for very large bodies.
                await _dlqClient.SendMessageAsync(Convert.ToBase64String(Encoding.UTF8.GetBytes(dlqJson)));
            }
            catch (Exception sendEx)
            {
                _logger.LogError(sendEx, "Failed to write to DLQ queue.");
            }
        }
    }
}
