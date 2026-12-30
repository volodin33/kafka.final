namespace Marketplace.StorageWorker;

internal sealed class StorageOptions
{
    public int SessionTimeoutMs { get; init; }
    public int MaxWriteAttempts { get; init; }
    public TimeSpan ShutdownTimeout { get; init; }

    public bool IsValid() =>
        SessionTimeoutMs > 0 && MaxWriteAttempts > 0 &&
        ShutdownTimeout > TimeSpan.Zero && ShutdownTimeout < TimeSpan.FromSeconds(30);
}
