using System.Text;
using System.Text.Json;
using System.Text.Unicode;
using Marketplace.Contracts;
using Microsoft.Extensions.Logging;
using Streamiz.Kafka.Net;
using Streamiz.Kafka.Net.Processors;
using Streamiz.Kafka.Net.SerDes;
using Streamiz.Kafka.Net.Stream;
using Streamiz.Kafka.Net.Table;

namespace Marketplace.FilterWorker;

internal static class FilterTopology
{
    private static readonly JsonDocumentOptions StrictJson = new() { AllowDuplicateProperties = false };

    public static Topology Build(ILogger logger)
    {
        var builder = new StreamBuilder();
        var bytes = new ByteArraySerDes();
        var catalog = builder.GlobalTable<string, byte[]>(Topics.BannedProducts,
            new StringSerDes(), bytes, InMemory.As<string, byte[]>("ban-catalog"));

        builder.Stream<byte[], byte[]>(Topics.RawProducts, bytes, bytes)
            .Filter((key, value, context) => ValidProduct(key, value, context, logger), "validate-product")
            .LeftJoin(catalog, (_, _) => BanSnapshot.Key,
                (value, snapshot) => (Payload: value, Rules: BanSnapshot.Read(snapshot)), "lookup-catalog")
            .Filter((key, item, context) => Allowed(key, item.Rules, context, logger), "exclude-banned")
            .MapValues((item, _) => item.Payload, "original-json")
            .To(Topics.FilteredProducts, bytes, bytes);

        return builder.Build();
    }

    private static bool ValidProduct(byte[]? key, byte[]? value, IRecordContext context, ILogger logger)
    {
        if (key is null || value is null || !Utf8.IsValid(key) || !Utf8.IsValid(value))
        {
            logger.LogWarning("Missing key/value or invalid UTF-8 at {Partition}:{Offset}", context.Partition, context.Offset);
            return false;
        }

        try
        {
            using var document = JsonDocument.Parse(value, StrictJson);
            var product = Product.Read(document.RootElement);
            if (product.ProductId == Encoding.UTF8.GetString(key))
            {
                return true;
            }

            logger.LogWarning("Product key mismatch at {Partition}:{Offset}", context.Partition, context.Offset);
        }
        catch (JsonException)
        {
            logger.LogWarning("Invalid product JSON or fields at {Partition}:{Offset}", context.Partition, context.Offset);
        }

        return false;
    }

    private static bool Allowed(byte[] key, BanSnapshot? snapshot, IRecordContext context, ILogger logger)
    {
        if (snapshot is null)
        {
            logger.LogWarning("Missing or invalid catalog at {Partition}:{Offset}", context.Partition, context.Offset);
            return false;
        }

        var allowed = !snapshot.ProductIds.Contains(Encoding.UTF8.GetString(key), StringComparer.Ordinal);
        logger.LogInformation("Product at {Partition}:{Offset}, catalog revision {Revision}, allowed {Allowed}",
            context.Partition, context.Offset, snapshot.Revision, allowed);
        return allowed;
    }
}
