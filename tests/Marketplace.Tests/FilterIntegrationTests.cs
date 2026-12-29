using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Confluent.Kafka;
using Dapper;
using Marketplace.Contracts;
using Npgsql;
using Xunit;

namespace Marketplace.Tests;

public sealed partial class IntegrationTests
{
    [IntegrationFact]
    public async Task ShopFilterStorageAndClientAsync()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var database = _settings.Postgres();
        var run = $"fsp-final-{Guid.NewGuid():N}";
        var start = new ProcessStartInfo("docker")
        {
            ArgumentList = { "compose", "-p", Environment.GetEnvironmentVariable("FSP_FILTER_PROJECT") ?? "",
                "-f", "deploy/compose.yaml", "logs", "--follow", "--no-color", "--tail", "100", "filter-worker" },
            WorkingDirectory = Root,
            RedirectStandardOutput = true
        };
        using var logs = Process.Start(start) ?? throw new InvalidOperationException();
        try
        {
            await VerifyFilterAsync(database, logs.StandardOutput, run, token);
        }
        finally
        {
            if (!logs.HasExited)
            {
                logs.Kill(entireProcessTree: true);
            }
        }
        await VerifyClientAsync(database, run, token);
    }

    private async Task VerifyFilterAsync(NpgsqlDataSource database, StreamReader logs, string run, CancellationToken token)
    {
        using var main = Observe("mirror", Topics.FilteredProducts);
        using var secondary = Observe("spark", "primary.products.filtered");
        using var shop = Producer(_settings.Main, "shop");
        using var bans = Producer(_settings.Main, "banlist");
        using var file = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(Root, "data/products.json"), token));
        var bikes = file.RootElement.EnumerateArray().ToDictionary(p => Product.Read(p).ProductId);
        Assert.Equal(7, bikes.Count);
        Assert.Equal("OUTLEAP Rudeway CRM2", Product.Read(bikes["product-007"]).Name);
        var original = bikes["product-001"].GetRawText();
        // A synchronization probe must not count as the SHOP publication of product-002.
        var marker = bikes["product-002"].Deserialize<JsonObject>() ?? throw new JsonException();
        marker["probe"] = run;
        var probe = new Message<string, string> { Key = "product-002", Value = marker.ToJsonString() };
        var initial = await CatalogAsync(["ban", "list"], token,
            ("Secondary", ""), ("Port", "invalid"), ("Cli__MessageTimeoutMs", "invalid"), ("Cli__ProductsFile", ""));
        Assert.Empty(initial.ProductIds);
        await WaitForCatalogAsync(logs, shop, probe, initial.Revision, token);

        var banned = await CatalogAsync(["ban", "add", "product-007"], token);
        Assert.Equal(initial.Revision + 1, banned.Revision);
        Assert.Equal("product-007", Assert.Single(banned.ProductIds));
        await WaitForCatalogAsync(logs, shop, probe, banned.Revision, token);
        await PublishAndCheckRawAsync(bikes, token);
        await WaitForAsync(database, """
            SELECT count(*) = 6 AND bool_or(product_id = 'product-001' AND payload = CAST(@Expected AS jsonb))
            FROM products WHERE product_id LIKE 'product-00%'
            """, token, original);

        var two = await CatalogAsync(["ban", "add", "product-001"], token);
        Assert.Equal(banned.Revision + 1, two.Revision);
        Assert.Equal(["product-007", "product-001"], two.ProductIds);
        await WaitForCatalogAsync(logs, shop, probe, two.Revision, token);
        var changed = bikes["product-001"].Deserialize<JsonObject>() ?? throw new JsonException();
        changed["test"] = "forbidden";
        var update = new Message<string, string> { Key = "product-001", Value = changed.ToJsonString() };
        Assert.Contains("allowed False", await DecisionAsync(logs, shop, update, token));
        await using (var connection = await database.OpenConnectionAsync(token))
        {
            var command = new CommandDefinition("SELECT payload = CAST(@Json AS jsonb) FROM products WHERE product_id = 'product-001'",
                new { Json = original }, cancellationToken: token);
            Assert.True(await connection.QuerySingleAsync<bool>(command));
        }

        Assert.Contains("Invalid product JSON", await DecisionAsync(logs, shop, new() { Key = "bad-json", Value = "{" }, token));
        Assert.Contains("Invalid product JSON", await DecisionAsync(logs, shop, new() { Key = "missing-id", Value = "{}" }, token));
        Assert.Contains("key mismatch", await DecisionAsync(logs, shop, new() { Key = "mismatch", Value = probe.Value }, token));

        await bans.ProduceAsync(Topics.BannedProducts, new() { Key = BanSnapshot.Key, Value = "{" }, token);
        await WaitForCatalogAsync(logs, shop, probe, null, token);
        marker["probe"] = "invalid-catalog";
        var blocked = new Message<string, string> { Key = probe.Key, Value = marker.ToJsonString() };
        Assert.Contains("Missing or invalid catalog", await DecisionAsync(logs, shop, blocked, token));
        var previous = await CatalogAsync(["ban", "list"], token);
        Assert.Equal(two.Revision, previous.Revision);
        Assert.Equal(two.ProductIds, previous.ProductIds);
        var restored = await CatalogAsync(["ban", "remove", "product-001"], token);
        Assert.Equal(two.Revision + 1, restored.Revision);
        Assert.Equal("product-007", Assert.Single(restored.ProductIds));
        await WaitForCatalogAsync(logs, shop, probe, restored.Revision, token);

        changed["test"] = run;
        changed["price"] = new JsonObject { ["amount"] = 64991, ["currency"] = "RUB" };
        update.Value = changed.ToJsonString();
        await shop.ProduceAsync(Topics.RawProducts, update, token);
        await shop.ProduceAsync(Topics.RawProducts, update, token);
        await WaitForAsync(database, """
            SELECT count(*) = 1 FROM products WHERE product_id = 'product-001' AND payload->>'test' = @Expected AND price_amount = 64991
            """, token, run);

        using var replication = CancellationTokenSource.CreateLinkedTokenSource(token);
        replication.CancelAfter(TimeSpan.FromSeconds(60));
        CheckOutput(main, bikes, probe, update, replication.Token);
        CheckOutput(secondary, bikes, probe, update, replication.Token);
        await using var check = await database.OpenConnectionAsync(token);
        Assert.Equal(0, await check.QuerySingleAsync<int>(new CommandDefinition(
            """
            SELECT count(*) FROM products
            WHERE product_id IN ('product-007','bad-json','missing-id','mismatch')
               OR payload->>'probe' = 'invalid-catalog'
            """,
            cancellationToken: token)));
    }

    private static async Task<BanSnapshot> CatalogAsync(string[] command, CancellationToken token,
        params (string Key, string Value)[] overrides)
    {
        var json = await CliAsync(command, token, null, overrides);
        return json.Deserialize<BanSnapshot>(MarketplaceJson.Options) ?? throw new JsonException();
    }

    // The global table is updated independently of the product partitions.
    private static async Task WaitForCatalogAsync(StreamReader logs, IProducer<string, string> shop,
        Message<string, string> probe, long? revision, CancellationToken token)
    {
        var expected = revision is null ? "Missing or invalid catalog" : $"catalog revision {revision}, allowed True";
        for (var attempt = 0; attempt < 5; attempt++)
        {
            var decision = await DecisionAsync(logs, shop, probe, token);
            if (decision.Contains(expected, StringComparison.Ordinal))
            {
                return;
            }
            await Task.Delay(250, token);
        }

        Assert.Fail($"Worker did not apply {expected}");
    }

    private static async Task<string> DecisionAsync(StreamReader logs, IProducer<string, string> shop,
        Message<string, string> message, CancellationToken token)
    {
        var record = await shop.ProduceAsync(Topics.RawProducts, message, token);
        var position = $" at {record.Partition.Value}:{record.Offset.Value}";
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
        deadline.CancelAfter(TimeSpan.FromSeconds(20));
        while (await logs.ReadLineAsync(deadline.Token) is { } line)
        {
            if (line.EndsWith(position, StringComparison.Ordinal) || line.Contains(position + ",", StringComparison.Ordinal))
            {
                return line;
            }
        }
        throw new InvalidOperationException($"Filter log ended before decision{position}");
    }

    private static void CheckOutput(IConsumer<string, string> consumer, Dictionary<string, JsonElement> bikes,
        Message<string, string> probe, Message<string, string> update, CancellationToken token)
    {
        var seen = new HashSet<string>();
        var updates = 0;
        while (true)
        {
            token.ThrowIfCancellationRequested();
            // Drain the other partitions too, including any unexpected records after the updates.
            var record = seen.Count < 6 || updates < 2
                ? consumer.Consume(token)
                : consumer.Consume(TimeSpan.FromSeconds(1));
            if (record is null)
            {
                return;
            }

            var message = record.Message;
            Assert.NotEqual("product-007", message.Key);
            if (message.Key == probe.Key && message.Value == probe.Value)
            {
                continue;
            }
            if (message.Key == update.Key && message.Value == update.Value)
            {
                updates++;
                continue;
            }

            Assert.Equal(bikes[message.Key].GetRawText(), message.Value);
            seen.Add(message.Key);
        }
    }
}
