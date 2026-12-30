using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Marketplace;
using Marketplace.Cli;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;

Console.OutputEncoding = Encoding.UTF8;
using var timeout = new CancellationTokenSource();
using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token);
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cancellation.Cancel();
};

try
{
    using var configuration = new ConfigurationManager();
    configuration.SetBasePath(AppContext.BaseDirectory)
        .AddJsonFile("appsettings.json")
        .AddEnvironmentVariables();

    var services = new ServiceCollection();
    var marketplace = configuration.GetRequiredSection("Marketplace");
    var cli = marketplace.GetRequiredSection("Cli");
    services.AddOptions<KafkaSettings>().Bind(marketplace)
        .Validate(settings => settings.HasKafkaSettings(), "Invalid Kafka settings.");
    services.AddOptions<ConnectionSettings>().Bind(marketplace)
        .Validate(settings => settings.HasPostgresSettings(), "Invalid PostgreSQL settings.");
    services.AddOptions<CliOptions>().Bind(cli)
        .Validate(settings => settings.TimeoutSeconds > 0, "Invalid CLI timeout.")
        .Validate(settings => args is not ["shop", "publish"] || !string.IsNullOrWhiteSpace(settings.ProductsFile),
            "Missing products file.");
    services.AddOptions<ProducerOptions>().Bind(cli)
        .Validate<IOptions<CliOptions>>((settings, options) => settings.IsValid(options.Value.TimeoutSeconds),
            "Invalid producer settings.");
    services.AddSingleton<Commands>();

    using var provider = services.BuildServiceProvider();
    var options = provider.GetRequiredService<IOptions<CliOptions>>().Value;
    timeout.CancelAfter(TimeSpan.FromSeconds(options.TimeoutSeconds));
    var result = await provider.GetRequiredService<Commands>().ExecuteAsync(args, cancellation.Token);
    Console.WriteLine(result);
    return 0;
}
catch (Exception error)
{
    Console.Error.WriteLine(error switch
    {
        ArgumentException => "Использование: shop publish [файл] | client search <клиент> <запрос> | client recommendations <клиент> | ban list | ban add <product_id> | ban remove <product_id>",
        OperationCanceledException when timeout.IsCancellationRequested => "Истёк срок выполнения команды.",
        OperationCanceledException => "Команда отменена.",
        KafkaException kafka => $"Kafka: {kafka.Error.Code}. Операция не подтверждена.",
        NpgsqlException or TimeoutException => "PostgreSQL: ошибка соединения или запроса.",
        JsonException => "Некорректный JSON или поля товара.",
        InvalidDataException data => data.Message,
        IOException or UnauthorizedAccessException => "Ошибка чтения файла данных или настроек.",
        InvalidOperationException or OptionsValidationException => "Некорректная конфигурация.",
        _ => $"Ошибка команды: {error.GetType().Name}."
    });
    return 1;
}
