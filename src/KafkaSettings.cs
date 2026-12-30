using Confluent.Kafka;

namespace Marketplace;

internal class KafkaSettings
{
    public required string Main { get; init; }
    public required string Secrets { get; init; }
    public int SocketTimeoutMs { get; init; }

    public bool HasKafkaSettings() =>
        SocketTimeoutMs > 0 && !string.IsNullOrWhiteSpace(Main) && !string.IsNullOrWhiteSpace(Secrets);

    public ClientConfig Kafka(string servers, string user) => new()
    {
        BootstrapServers = servers,
        SecurityProtocol = SecurityProtocol.SaslSsl,
        SaslMechanism = SaslMechanism.ScramSha512,
        SaslUsername = user,
        SaslPassword = ReadSecret(Path.Combine("passwords", user)),
        SslCaPem = ReadSecret(Path.Combine("tls", "ca.crt")),
        SslEndpointIdentificationAlgorithm = SslEndpointIdentificationAlgorithm.Https,
        SocketTimeoutMs = SocketTimeoutMs,
        AllowAutoCreateTopics = false
    };

    protected string ReadSecret(string path)
    {
        var content = File.ReadAllText(Path.Combine(Secrets, path)).Trim();
        return content.Length > 0 ? content : throw new InvalidDataException("Empty secret file.");
    }
}
