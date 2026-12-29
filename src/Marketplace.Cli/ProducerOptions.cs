namespace Marketplace.Cli;

internal sealed class ProducerOptions
{
    public int MessageSendMaxRetries { get; init; }
    public int MessageTimeoutMs { get; init; }

    public bool IsValid(int timeoutSeconds) =>
        MessageSendMaxRetries > 0 && MessageTimeoutMs > 0 &&
        MessageTimeoutMs <= timeoutSeconds * 1000L;
}
