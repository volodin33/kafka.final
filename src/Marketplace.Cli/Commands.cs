using System.Text.Json;
using Confluent.Kafka;
using Marketplace.Contracts;
using Microsoft.Extensions.Options;

namespace Marketplace.Cli;

internal sealed class Commands(IOptions<KafkaSettings> kafka, IOptions<ConnectionSettings> connections,
    IOptions<CliOptions> options, IOptions<ProducerOptions> producerOptions)
{
    private readonly KafkaSettings _settings = kafka.Value;

    public Task<string> ExecuteAsync(string[] args, CancellationToken token)
    {
        if (args.Any(string.IsNullOrWhiteSpace))
        {
            throw new ArgumentException();
        }

        return args switch
        {
            ["shop", "publish"] => PublishAsync(options.Value.ProductsFile, token),
            ["shop", "publish", var path] => PublishAsync(path, token),
            ["ban", "list"] => BanAsync(null, false, token),
            ["ban", "add", var id] => BanAsync(id, true, token),
            ["ban", "remove", var id] => BanAsync(id, false, token),
            ["client", "search", var client, var query] => QueryAsync(client, query, token),
            ["client", "recommendations", var client] => QueryAsync(client, null, token),
            _ => throw new ArgumentException()
        };
    }

    private async Task<string> BanAsync(string? id, bool add, CancellationToken token)
    {
        var current = BanList.Latest(_settings, token);
        if (id is null)
        {
            return JsonSerializer.Serialize(current, MarketplaceJson.Options);
        }

        var updated = BanList.Change(current, id, add);
        var json = JsonSerializer.Serialize(updated, MarketplaceJson.Options);
        using var producer = CreateProducer("banlist");
        await producer.ProduceAsync(Topics.BannedProducts, new Message<string, string>
        {
            Key = BanSnapshot.Key,
            Value = json
        }, token);
        return json;
    }

    private async Task<string> PublishAsync(string path, CancellationToken token)
    {
        await using var stream = File.OpenRead(path);
        using var file = await JsonDocument.ParseAsync(stream, cancellationToken: token);
        if (file.RootElement.ValueKind != JsonValueKind.Array || file.RootElement.GetArrayLength() == 0)
        {
            throw new JsonException();
        }

        // Validate the whole file before sending the first record.
        var messages = file.RootElement.EnumerateArray().Select(item => new Message<string, string>
        {
            Key = Product.Read(item).ProductId,
            Value = item.GetRawText()
        }).ToArray();

        using var producer = CreateProducer("shop");
        foreach (var message in messages)
        {
            await producer.ProduceAsync(Topics.RawProducts, message, token);
        }

        return $"Опубликовано товаров: {messages.Length}";
    }

    private async Task<string> QueryAsync(string client, string? query, CancellationToken token)
    {
        await using var database = connections.Value.Postgres();
        var catalog = new Catalog(database);
        ClientEvent request;
        string output;
        if (query is null)
        {
            output = await catalog.RecommendationsAsync(client, token);
            request = ClientEvent.Recommendations(client);
        }
        else
        {
            var products = await catalog.SearchAsync(query, token);
            output = JsonSerializer.Serialize(products, MarketplaceJson.Options);
            request = ClientEvent.Search(client, query, [.. products.Select(p => p.ProductId)]);
        }

        using var producer = CreateProducer("client");
        await producer.ProduceAsync(Topics.ClientEvents, new Message<string, string>
        {
            Key = client,
            Value = JsonSerializer.Serialize(request, MarketplaceJson.Options)
        }, token);
        return output;
    }

    private IProducer<string, string> CreateProducer(string user)
    {
        var settings = producerOptions.Value;
        return new ProducerBuilder<string, string>(new ProducerConfig(_settings.Kafka(_settings.Main, user))
        {
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageSendMaxRetries = settings.MessageSendMaxRetries,
            MessageTimeoutMs = settings.MessageTimeoutMs
        }).Build();
    }
}
