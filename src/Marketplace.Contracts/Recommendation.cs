using System.Text.Json;

namespace Marketplace.Contracts;

public sealed record Recommendation(string ClientId, string BatchId, string[] ProductIds, DateTimeOffset GeneratedAt)
{
    public static Recommendation Read(JsonElement value)
    {
        var result = value.Deserialize<Recommendation>(MarketplaceJson.Options);
        if (result is null || string.IsNullOrWhiteSpace(result.ClientId) || string.IsNullOrWhiteSpace(result.BatchId) ||
            result.GeneratedAt == default || result.ProductIds is not { Length: <= 3 } ||
            result.ProductIds.Any(string.IsNullOrWhiteSpace) ||
            result.ProductIds.Distinct(StringComparer.Ordinal).Count() != result.ProductIds.Length)
        {
            throw new JsonException("Invalid recommendation fields.");
        }

        return result;
    }
}
