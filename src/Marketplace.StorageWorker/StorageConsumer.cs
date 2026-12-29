using System.Text.Json;
using Confluent.Kafka;
using Marketplace.Contracts;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Marketplace.StorageWorker;

internal sealed class StorageConsumer(
    string topic, IOptions<ConnectionSettings> connections, IOptions<StorageOptions> options,
    Storage storage, ILogger<StorageConsumer> logger)
    : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var settings = connections.Value;
        var products = topic == Topics.FilteredProducts;
        var user = products ? "storage-products" : "storage-recommendations";
        var config = new ConsumerConfig(settings.Kafka(products ? settings.Main : settings.Secondary, user))
        {
            GroupId = $"marketplace-{user}-v1",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            SessionTimeoutMs = options.Value.SessionTimeoutMs
        };

        using var consumer = new ConsumerBuilder<string, byte[]>(config).Build();
        consumer.Subscribe(topic);
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var record = consumer.Consume(stoppingToken);
                try
                {
                    await StoreAsync(record, stoppingToken);
                }
                catch (JsonException error)
                {
                    logger.LogWarning("Invalid JSON or contract at {Position}, path {Path}",
                        record.TopicPartitionOffset, error.Path);
                    continue;
                }

                consumer.Commit(record);
                logger.LogInformation("Stored and committed {Position}", record.TopicPartitionOffset);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            logger.LogInformation("Stopping {Topic}", topic);
        }
        catch (Exception error)
        {
            // Stop the host on exhaustion. Compose restarts from the last durable offset.
            Environment.ExitCode = 1;
            logger.LogError("Failed processing {Topic}: {ErrorType}", topic, error.GetType().Name);
            throw;
        }
        finally
        {
            consumer.Close();
        }
    }

    private async Task StoreAsync(ConsumeResult<string, byte[]> record, CancellationToken token)
    {
        using var json = JsonDocument.Parse(record.Message.Value ?? Array.Empty<byte>());
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await storage.SaveAsync(topic, record.Message.Key, json.RootElement, token);
                return;
            }
            catch (NpgsqlException error) when (error.IsTransient && attempt < options.Value.MaxWriteAttempts)
            {
                logger.LogWarning("PostgreSQL unavailable at {Position}, retry {Attempt}",
                    record.TopicPartitionOffset, attempt);
                await Task.Delay(TimeSpan.FromSeconds(attempt), token);
            }
        }
    }
}
