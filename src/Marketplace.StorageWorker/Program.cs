using Marketplace;
using Marketplace.Contracts;
using Marketplace.StorageWorker;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
{
    Args = args,
    ContentRootPath = AppContext.BaseDirectory
});
builder.Services.AddOptions<ConnectionSettings>()
    .BindConfiguration("Marketplace")
    .Validate(settings => settings.HasKafkaSettings() && !string.IsNullOrWhiteSpace(settings.Secondary),
        "Invalid Kafka settings.")
    .Validate(settings => settings.HasPostgresSettings(), "Invalid PostgreSQL settings.")
    .ValidateOnStart();
builder.Services.AddOptions<StorageOptions>()
    .BindConfiguration("Marketplace:StorageWorker")
    .Validate(settings => settings.IsValid(), "Invalid storage worker settings.")
    .ValidateOnStart();
builder.Services.AddOptions<HostOptions>()
    .Configure<IOptions<StorageOptions>>((host, storage) => host.ShutdownTimeout = storage.Value.ShutdownTimeout);
builder.Services.AddSingleton(services => services.GetRequiredService<IOptions<ConnectionSettings>>().Value.Postgres());
builder.Services.AddSingleton<Storage>();

foreach (var topic in new[] { Topics.FilteredProducts, Topics.Recommendations })
{
    builder.Services.AddSingleton<IHostedService>(services => new StorageConsumer(
        topic,
        services.GetRequiredService<IOptions<ConnectionSettings>>(),
        services.GetRequiredService<IOptions<StorageOptions>>(),
        services.GetRequiredService<Storage>(),
        services.GetRequiredService<ILogger<StorageConsumer>>()));
}

try
{
    await builder.Build().RunAsync();
    return Environment.ExitCode;
}
catch (OptionsValidationException error)
{
    Console.Error.WriteLine(error.Message);
    return 1;
}
