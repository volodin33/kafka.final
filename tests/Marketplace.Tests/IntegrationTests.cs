using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Dapper;
using Marketplace.Cli;
using Marketplace.Contracts;
using Microsoft.Extensions.Configuration;
using Npgsql;
using Xunit;

namespace Marketplace.Tests;

public sealed partial class IntegrationTests
{
    private static readonly string Root = Path.GetFullPath("../../../../..", AppContext.BaseDirectory);
    private readonly ConnectionSettings _settings = LoadSettings();

    private static ConnectionSettings LoadSettings()
    {
        using var configuration = new ConfigurationManager();
        configuration.SetBasePath(AppContext.BaseDirectory)
            .AddJsonFile("appsettings.json")
            .AddEnvironmentVariables();
        var section = configuration.GetRequiredSection("Marketplace");
        section["Secrets"] = Path.GetFullPath(section["Secrets"] ?? throw new InvalidOperationException(), Root);
        return section.Get<ConnectionSettings>() ?? throw new InvalidOperationException();
    }

    private async Task PublishAndCheckRawAsync(Dictionary<string, JsonElement> bikes, CancellationToken token)
    {
        using var raw = Observe("filter", Topics.RawProducts);
        await CliAsync(["shop", "publish"], token, null,
            ("Secondary", ""), ("Host", ""), ("Database", ""), ("Username", ""),
            ("Port", "not-a-port"), ("ConnectionTimeoutSeconds", ""), ("CommandTimeoutSeconds", ""));
        var partitions = new HashSet<Partition>();
        var remaining = bikes.Keys.ToHashSet();
        for (var i = 0; i < bikes.Count; i++)
        {
            var record = raw.Consume(token);
            Assert.True(remaining.Remove(record.Message.Key));
            Assert.Equal(bikes[record.Message.Key].GetRawText(), record.Message.Value);
            partitions.Add(record.Partition);
        }
        Assert.True(partitions.Count > 1);
    }

    private async Task VerifyClientAsync(NpgsqlDataSource database, string run, CancellationToken token)
    {
        using var events = Observe("mirror", Topics.ClientEvents);
        var search = await CliAsync(["client", "search", "Елена", "шМеЛь"], token, null,
            ("Secondary", ""), ("Cli__ProductsFile", ""));
        Assert.Equal("SHULZ Шмель", Assert.Single(search.EnumerateArray()).GetProperty("name").GetString());
        var first = CheckEvent(events, "Елена", "шМеЛь", ["product-002"], token);
        var empty = await CliAsync(["client", "recommendations", "Парфирий"], token);
        Assert.Empty(empty.EnumerateArray());
        CheckEvent(events, "Парфирий", null, [], token);

        // Exercise recommendation upserts with two batches for the same client.
        using var spark = Producer(_settings.Secondary, "spark");
        string[] ids = ["product-005", "product-002"];
        foreach (var batch in new[] { "initial", run })
        {
            var result = new Recommendation("Елена", batch, ids, DateTimeOffset.UtcNow);
            await spark.ProduceAsync(Topics.Recommendations, new Message<string, string>
            {
                Key = result.ClientId,
                Value = JsonSerializer.Serialize(result, MarketplaceJson.Options)
            }, token);
        }
        await WaitForAsync(database,
            "SELECT count(*) = 1 AND bool_and(batch_id = @Expected) FROM recommendations WHERE client_id = 'Елена'", token, run);
        var recommendations = await CliAsync(["client", "recommendations", "Елена"], token);
        Assert.Equal(ids, recommendations.Deserialize<string[]>());
        var second = CheckEvent(events, "Елена", null, [], token);
        Assert.Equal(first.Partition, second.Partition);
        Assert.True(first.Offset < second.Offset);
        Assert.Empty((await CliAsync(["client", "recommendations", "Анна"], token)).EnumerateArray());
        CheckEvent(events, "Анна", null, [], token);
        await VerifySearchLimitAsync(database, events, run, token);
    }

    private static async Task VerifySearchLimitAsync(NpgsqlDataSource database,
        IConsumer<string, string> events, string run, CancellationToken token)
    {
        var extraIds = Enumerable.Range(1, 21).Select(i => $"fsp-final-limit-{i:D2}").ToArray();
        var name = run + "%_!";
        // The smallest ID sorts last by name. The other twenty tie on name.
        var ids = extraIds.Reverse().ToArray();
        var names = ids.Select(id => name + (id == extraIds[0] ? " B" : " A")).ToArray();
        const string sql = """
            INSERT INTO products (product_id, name, category, price_amount, currency, payload)
            SELECT id, label, category, price_amount, currency,
                   payload || jsonb_build_object('product_id', id, 'name', label)
            FROM products CROSS JOIN unnest(@Ids, @Names) AS fixture(id, label)
            WHERE product_id = 'product-001'
            """;
        await using var connection = await database.OpenConnectionAsync(token);
        var command = new CommandDefinition(sql, new { Ids = ids, Names = names }, cancellationToken: token);
        Assert.Equal(21, await connection.ExecuteAsync(command));
        var matches = await CliAsync(["client", "search", "Андрей", name], token);
        var ordered = extraIds[1..];
        Assert.Equal(ordered, matches.EnumerateArray().Select(item => item.GetProperty("product_id").GetString()));
        CheckEvent(events, "Андрей", name, ordered, token);
        Assert.Empty((await CliAsync(["client", "search", "Анна", "Шме_ь"], token)).EnumerateArray());
        CheckEvent(events, "Анна", "Шме_ь", [], token);
        Assert.Empty((await CliAsync(["client", "search", "Анна", "' OR true --"], token)).EnumerateArray());
        CheckEvent(events, "Анна", "' OR true --", [], token);
    }

    [IntegrationFact]
    public async Task UnreachableDependenciesNeverPrintSuccessAsync()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        await CliAsync(["client", "search", "Анна", "Kona"], deadline.Token, "PostgreSQL", ("Port", "1"));
        await CliAsync(["client", "recommendations", "Анна"], deadline.Token, "Kafka", ("Main", "127.0.0.1:1"));
    }

    [Theory]
    [InlineData("Main", " ", "Некорректная конфигурация")]
    [InlineData("Cli__ProductsFile", " ", "Некорректная конфигурация")]
    [InlineData("Cli__MessageTimeoutMs", "0", "Некорректная конфигурация")]
    [InlineData("Cli__ProductsFile", "src/appsettings.json", "Некорректный JSON")]
    public async Task CliValidatesEnvironmentOverridesAsync(string key, string value, string error)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        await CliAsync(["shop", "publish"], deadline.Token, error, (key, value));
    }

    [Fact]
    public async Task ClientRequiresPostgresSettingsAsync()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        await CliAsync(["client", "search", "Анна", "Kona"], deadline.Token, "Некорректная конфигурация", ("Port", "0"));
    }

    private IConsumer<string, string> Observe(string principal, string topic)
    {
        var servers = principal == "spark" ? _settings.Secondary : _settings.Main;
        var config = new ConsumerConfig(_settings.Kafka(servers, principal))
        {
            GroupId = principal switch
            {
                "filter" => "marketplace-filter-v1-test",
                "spark" => "marketplace-spark-filter-test",
                _ => "fsp-final-mm2-test"
            },
            EnableAutoCommit = false
        };
        var consumer = new ConsumerBuilder<string, string>(config).Build();
        var positions = Enumerable.Range(0, 3).Select(i =>
        {
            var partition = new TopicPartition(topic, i);
            return new TopicPartitionOffset(partition, consumer.QueryWatermarkOffsets(partition, TimeSpan.FromSeconds(10)).High);
        }).ToArray();
        consumer.Assign(positions);
        return consumer;
    }

    private IProducer<string, string> Producer(string servers, string principal) =>
        new ProducerBuilder<string, string>(new ProducerConfig(_settings.Kafka(servers, principal))
        {
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = 10000
        }).Build();

    private static TopicPartitionOffset CheckEvent(IConsumer<string, string> consumer, string client,
        string? query, string[] ids, CancellationToken token)
    {
        var record = consumer.Consume(token);
        Assert.Equal(client, record.Message.Key);
        var item = JsonSerializer.Deserialize<ClientEvent>(record.Message.Value, MarketplaceJson.Options);
        Assert.NotNull(item);
        Assert.Equal(client, item.ClientId);
        Assert.NotEqual(Guid.Empty, item.EventId);
        Assert.Equal(DateTimeKind.Utc, item.OccurredAt.Kind);
        Assert.Equal(query is null ? "recommendations_requested" : "product_search", item.EventType);
        Assert.Equal(query, item.Query);
        Assert.Equal(ids, item.MatchedProductIds);
        return record.TopicPartitionOffset;
    }

    private static async Task WaitForAsync(NpgsqlDataSource database, string sql,
        CancellationToken token, string expected)
    {
        await using var connection = await database.OpenConnectionAsync(token);
        var command = new CommandDefinition(sql, new { Expected = expected }, cancellationToken: token);
        while (!await connection.QuerySingleAsync<bool>(command))
        {
            await Task.Delay(200, token);
        }
    }

    private static async Task<JsonElement> CliAsync(string[] arguments, CancellationToken token,
        string? expectedError = null, params (string Key, string Value)[] overrides)
    {
        var start = new ProcessStartInfo("dotnet")
        {
            WorkingDirectory = Root,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            StandardOutputEncoding = Encoding.UTF8,
            StandardErrorEncoding = Encoding.UTF8
        };
        start.ArgumentList.Add(typeof(Commands).Assembly.Location);
        foreach (var argument in arguments)
        {
            start.ArgumentList.Add(argument);
        }
        foreach (var (setting, value) in overrides)
        {
            start.Environment[$"Marketplace__{setting}"] = value;
        }

        using var process = Process.Start(start) ?? throw new InvalidOperationException();
        var stdout = process.StandardOutput.ReadToEndAsync(token);
        var stderr = process.StandardError.ReadToEndAsync(token);
        try
        {
            await process.WaitForExitAsync(token);
        }
        catch (OperationCanceledException)
        {
            process.Kill(entireProcessTree: true);
            throw;
        }
        var result = (await stdout).Trim();
        var error = await stderr;
        if (expectedError != null)
        {
            Assert.NotEqual(0, process.ExitCode);
            Assert.Empty(result);
            Assert.Contains(expectedError, error);
            return default;
        }
        Assert.True(process.ExitCode == 0, error);
        return arguments[0] == "shop" ? default : JsonSerializer.Deserialize<JsonElement>(result);
    }

    private sealed class IntegrationFactAttribute : FactAttribute
    {
        public IntegrationFactAttribute()
        {
            if (Environment.GetEnvironmentVariable("FSP_FILTER_PROJECT")?.StartsWith("fsp-final-5-", StringComparison.Ordinal) != true)
            {
                Skip = "Requires a clean isolated Compose stack. See README.";
            }
        }
    }
}
