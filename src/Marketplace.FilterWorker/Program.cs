using Marketplace;
using Marketplace.FilterWorker;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
{
    Args = args,
    ContentRootPath = AppContext.BaseDirectory
});
builder.Services.AddOptions<KafkaSettings>()
    .BindConfiguration("Marketplace")
    .Validate(settings => settings.HasKafkaSettings(), "Invalid Kafka settings.")
    .ValidateOnStart();
builder.Services.AddOptions<FilterOptions>()
    .BindConfiguration("Marketplace:FilterWorker")
    .Validate(settings => settings.IsValid(), "Invalid filter worker settings.")
    .ValidateOnStart();
builder.Services.AddOptions<HostOptions>()
    .Configure<IOptions<FilterOptions>>((host, filter) => host.ShutdownTimeout = filter.Value.ShutdownTimeout);
builder.Services.AddHostedService<FilterWorker>();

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
