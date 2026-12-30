namespace Marketplace.Contracts;

public sealed record ClientEvent(
    Guid EventId, string EventType, string ClientId, string? Query, string[] MatchedProductIds, DateTime OccurredAt)
{
    public static ClientEvent Search(string clientId, string query, string[] productIds) =>
        new(Guid.NewGuid(), "product_search", clientId, query, productIds, DateTime.UtcNow);

    public static ClientEvent Recommendations(string clientId) =>
        new(Guid.NewGuid(), "recommendations_requested", clientId, null, [], DateTime.UtcNow);
}
