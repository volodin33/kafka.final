using System.Text.Json;
using Marketplace.Contracts;
using Xunit;

namespace Marketplace.Tests;

public sealed class ContractTests
{
    [Theory]
    [InlineData("null")]
    [InlineData("{}")]
    [InlineData("""{"product_id":" ","name":"bike","category":"bike","price":{"currency":"RUB","amount":1}}""")]
    [InlineData("""{"product_id":"1","name":"bike","category":"bike","price":{"currency":"RUB"}}""")]
    [InlineData("""{"product_id":"1","name":"bike","category":"bike","price":{"currency":"RUB","amount":"1"}}""")]
    [InlineData("""{"product_id":"1","name":"bike","category":"bike","price":{"currency":"RUB","amount":999999999999.999}}""")]
    public void InvalidProductsFailBeforePublication(string input)
    {
        using var json = JsonDocument.Parse(input);
        Assert.ThrowsAny<JsonException>(() => Product.Read(json.RootElement));
    }

    [Fact]
    public void OptionalFieldsCanBeAbsent()
    {
        using var json = JsonDocument.Parse("""
            {"product_id":"1","name":"bike","category":"bike","price":{"currency":"RUB","amount":0}}
            """);
        var product = Product.Read(json.RootElement);
        Assert.Equal("1", product.ProductId);
        Assert.Null(product.UpdatedAt);
        Assert.Equal(0, product.Price.Amount);
    }

    [Theory]
    [InlineData("""["a","a"]""")]
    [InlineData("""["a","b","c","d"]""")]
    [InlineData("""[null]""")]
    [InlineData("null")]
    public void InvalidRecommendationsAreRejected(string ids)
    {
        using var json = JsonDocument.Parse($$"""
            {"client_id":"Елена","batch_id":"test","product_ids":{{ids}},"generated_at":"2026-12-28T00:00:00Z"}
            """);
        Assert.Throws<JsonException>(() => Recommendation.Read(json.RootElement));
    }

    [Fact]
    public void EventTypesUseDifferentQueryAndResultShapes()
    {
        var search = ClientEvent.Search("Андрей", "шмель", ["product-002"]);
        var request = ClientEvent.Recommendations("Андрей");
        Assert.NotEqual(search.EventId, request.EventId);
        Assert.Equal(DateTimeKind.Utc, search.OccurredAt.Kind);
        var json = JsonSerializer.SerializeToElement(request, MarketplaceJson.Options);
        Assert.Equal("recommendations_requested", json.GetProperty("event_type").GetString());
        Assert.Equal(JsonValueKind.Null, json.GetProperty("query").ValueKind);
        Assert.Equal(0, json.GetProperty("matched_product_ids").GetArrayLength());
    }
}
