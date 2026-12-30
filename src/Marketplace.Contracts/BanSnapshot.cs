using System.Text.Json;
using System.Text.Unicode;

namespace Marketplace.Contracts;

public sealed record BanSnapshot(long Revision, string[] ProductIds, DateTime UpdatedAt)
{
    public const string Key = "catalog";

    public static BanSnapshot? Read(byte[]? value)
    {
        if (value is null || !Utf8.IsValid(value))
        {
            return null;
        }

        try
        {
            var snapshot = JsonSerializer.Deserialize<BanSnapshot>(value, MarketplaceJson.Options);
            if (snapshot is not { Revision: > 0, ProductIds: not null, UpdatedAt.Kind: DateTimeKind.Utc } ||
                snapshot.ProductIds.Any(string.IsNullOrWhiteSpace) ||
                snapshot.ProductIds.Distinct(StringComparer.Ordinal).Count() != snapshot.ProductIds.Length)
            {
                return null;
            }

            return snapshot;
        }
        catch (JsonException)
        {
            return null;
        }
    }
}
