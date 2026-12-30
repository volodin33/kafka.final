using Confluent.Kafka;
using Marketplace.Contracts;

namespace Marketplace.Cli;

internal static class BanList
{
    public static BanSnapshot Latest(KafkaSettings settings, CancellationToken token)
    {
        var config = new ConsumerConfig(settings.Kafka(settings.Main, "banlist"))
        {
            GroupId = "fsp-final-banlist",
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            EnablePartitionEof = true
        };
        using var consumer = new ConsumerBuilder<string, byte[]>(config).Build();
        var partition = new TopicPartition(Topics.BannedProducts, 0);
        var bounds = consumer.QueryWatermarkOffsets(partition, TimeSpan.FromMilliseconds(settings.SocketTimeoutMs));
        consumer.Assign(new TopicPartitionOffset(partition, bounds.Low));

        // Compaction leaves gaps. Read up to the high watermark captured before the scan.
        BanSnapshot? last = null;
        var next = bounds.Low.Value;
        while (next < bounds.High.Value)
        {
            var record = consumer.Consume(token);
            if (record.IsPartitionEOF || record.Offset >= bounds.High)
            {
                break;
            }

            if (record.Message.Key == BanSnapshot.Key && BanSnapshot.Read(record.Message.Value) is { } snapshot)
            {
                last = snapshot;
            }
            else
            {
                Console.Error.WriteLine($"Пропущен некорректный снимок {record.TopicPartitionOffset}.");
            }

            next = record.Offset.Value + 1;
        }

        return last ?? throw new InvalidDataException("Нет валидного снимка products.banned.");
    }

    public static BanSnapshot Change(BanSnapshot current, string productId, bool add)
    {
        var ids = new List<string>(current.ProductIds);
        if (add)
        {
            if (!ids.Contains(productId, StringComparer.Ordinal))
            {
                ids.Add(productId);
            }
        }
        else
        {
            ids.Remove(productId);
        }

        return new BanSnapshot(checked(current.Revision + 1), [.. ids], DateTime.UtcNow);
    }
}
