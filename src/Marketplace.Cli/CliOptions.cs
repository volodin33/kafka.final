namespace Marketplace.Cli;

internal sealed class CliOptions
{
    public string ProductsFile { get; init; } = string.Empty;
    public int TimeoutSeconds { get; init; }
}
