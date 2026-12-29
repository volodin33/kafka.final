using System.Text.Json;
using Dapper;
using Marketplace.Contracts;
using Npgsql;

namespace Marketplace.StorageWorker;

internal sealed class Storage(NpgsqlDataSource database)
{
    public async Task SaveAsync(string topic, string key, JsonElement value, CancellationToken token)
    {
        var (sql, parameters) = topic == Topics.FilteredProducts
            ? ProductUpsert(key, value)
            : RecommendationUpsert(key, value);

        await using var connection = await database.OpenConnectionAsync(token);
        await using var transaction = await connection.BeginTransactionAsync(token);
        await connection.ExecuteAsync(new CommandDefinition(sql, parameters, transaction, cancellationToken: token));
        await transaction.CommitAsync(token);
    }

    private static (string Sql, object Parameters) ProductUpsert(string key, JsonElement value)
    {
        var product = Product.Read(value);
        if (key != product.ProductId)
        {
            throw new JsonException("Unexpected product key.");
        }

        const string sql = """
            INSERT INTO products (product_id, name, category, price_amount, currency, payload, updated_at)
            VALUES (@ProductId, @Name, @Category, @Amount, @Currency, CAST(@Payload AS jsonb), @UpdatedAt)
            ON CONFLICT (product_id) DO UPDATE SET
                name = excluded.name, category = excluded.category, price_amount = excluded.price_amount,
                currency = excluded.currency, payload = excluded.payload, updated_at = excluded.updated_at
            """;
        return (sql, new
        {
            product.ProductId,
            product.Name,
            product.Category,
            product.Price.Amount,
            product.Price.Currency,
            Payload = value.GetRawText(),
            UpdatedAt = product.UpdatedAt?.UtcDateTime
        });
    }

    private static (string Sql, object Parameters) RecommendationUpsert(string key, JsonElement value)
    {
        var recommendation = Recommendation.Read(value);
        if (key != recommendation.ClientId)
        {
            throw new JsonException("Unexpected recommendation key.");
        }

        const string sql = """
            INSERT INTO recommendations (client_id, batch_id, product_ids, generated_at)
            VALUES (@ClientId, @BatchId, CAST(@ProductIds AS jsonb), @GeneratedAt)
            ON CONFLICT (client_id) DO UPDATE SET
                batch_id = excluded.batch_id, product_ids = excluded.product_ids, generated_at = excluded.generated_at
            """;
        return (sql, new
        {
            recommendation.ClientId,
            recommendation.BatchId,
            ProductIds = JsonSerializer.Serialize(recommendation.ProductIds),
            GeneratedAt = recommendation.GeneratedAt.UtcDateTime
        });
    }
}
