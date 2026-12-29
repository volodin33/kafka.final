using Npgsql;

namespace Marketplace;

internal sealed class ConnectionSettings : KafkaSettings
{
    public required string Secondary { get; init; }
    public required string Host { get; init; }
    public int Port { get; init; }
    public required string Database { get; init; }
    public required string Username { get; init; }
    public int ConnectionTimeoutSeconds { get; init; }
    public int CommandTimeoutSeconds { get; init; }

    public bool HasPostgresSettings() =>
        Port is > 0 and <= 65535 &&
        ConnectionTimeoutSeconds > 0 && CommandTimeoutSeconds > 0 &&
        !new[] { Host, Database, Username }.Any(string.IsNullOrWhiteSpace);

    public NpgsqlDataSource Postgres() => NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder
    {
        Host = Host,
        Port = Port,
        Database = Database,
        Username = Username,
        Password = ReadSecret("postgres_password"),
        GssEncryptionMode = GssEncryptionMode.Disable,
        Timeout = ConnectionTimeoutSeconds,
        CommandTimeout = CommandTimeoutSeconds
    }.ConnectionString);
}
