namespace Marketplace.FilterWorker;

internal sealed class FilterOptions
{
    public required string ApplicationId { get; init; }
    public int CommitIntervalMs { get; init; }
    public int MessageTimeoutMs { get; init; }
    public TimeSpan ShutdownTimeout { get; init; }

    public bool IsValid() =>
        ApplicationId?.StartsWith("marketplace-filter-v1", StringComparison.Ordinal) == true &&
        CommitIntervalMs > 0 && MessageTimeoutMs > 0 &&
        ShutdownTimeout > TimeSpan.Zero && ShutdownTimeout < TimeSpan.FromSeconds(30);
}
