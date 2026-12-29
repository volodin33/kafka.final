using System.Text.Json;

namespace Marketplace.Contracts;

public sealed record Product(string ProductId, string Name, string Category, Price Price, DateTimeOffset? UpdatedAt)
{
    // Only project searchable fields. Callers keep the original JSON for Kafka and jsonb.
    public static Product Read(JsonElement value)
    {
        var product = value.Deserialize<Product>(MarketplaceJson.Options);
        if (product is null || string.IsNullOrWhiteSpace(product.ProductId) ||
            string.IsNullOrWhiteSpace(product.Name) || string.IsNullOrWhiteSpace(product.Category) ||
            product.Price is not { Currency.Length: 3 } || string.IsNullOrWhiteSpace(product.Price.Currency) ||
            decimal.Round(product.Price.Amount, 2, MidpointRounding.AwayFromZero) is <= -1_000_000_000_000m or >= 1_000_000_000_000m)
        {
            throw new JsonException("Invalid product fields.");
        }

        return product;
    }
}

public sealed record Price
{
    public required decimal Amount { get; init; }
    public required string Currency { get; init; }
}
