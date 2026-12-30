using Dapper;
using Npgsql;

namespace Marketplace.Cli;

internal sealed record SearchResult(string ProductId, string Name, decimal PriceAmount, string Currency);

internal sealed class Catalog(NpgsqlDataSource database)
{
    public async Task<List<SearchResult>> SearchAsync(string query, CancellationToken token)
    {
        const string sql = """
            SELECT product_id AS "ProductId", name, price_amount AS "PriceAmount", currency
            FROM products
            WHERE name ILIKE @Pattern ESCAPE '!'
            ORDER BY name, product_id LIMIT 20
            """;
        var literal = query.Replace("!", "!!").Replace("%", "!%").Replace("_", "!_");
        var command = new CommandDefinition(sql, new { Pattern = $"%{literal}%" }, cancellationToken: token);
        await using var connection = await database.OpenConnectionAsync(token);
        return (await connection.QueryAsync<SearchResult>(command)).AsList();
    }

    public async Task<string> RecommendationsAsync(string client, CancellationToken token)
    {
        const string sql = "SELECT product_ids FROM recommendations WHERE client_id = @ClientId";
        var command = new CommandDefinition(sql, new { ClientId = client }, cancellationToken: token);
        await using var connection = await database.OpenConnectionAsync(token);
        return await connection.QuerySingleOrDefaultAsync<string>(command) ?? "[]";
    }
}
