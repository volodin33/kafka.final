using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Streamiz.Kafka.Net;
using Streamiz.Kafka.Net.SerDes;

namespace Marketplace.FilterWorker;

internal sealed class FilterWorker(
    IOptions<KafkaSettings> connections, IOptions<FilterOptions> options,
    ILoggerFactory loggerFactory, ILogger<FilterWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            using var stream = new KafkaStream(FilterTopology.Build(logger), CreateConfig());
            var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            stream.StateChanged += (_, state) =>
            {
                logger.LogInformation("Filter stream state {State}", state.Name);
                if (state == KafkaStream.State.ERROR)
                {
                    failed.TrySetResult();
                }
            };

            // Streamiz 1.8.2 synchronously disposes the stream on token cancellation.
            // Keep disposal here on the worker, outside the host cancellation callback.
            await stream.StartAsync();
            await failed.Task.WaitAsync(stoppingToken);
            throw new InvalidOperationException("Filter stream entered ERROR.");
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            logger.LogInformation("Filter stream stopped");
        }
        catch (Exception)
        {
            Environment.ExitCode = 1;
            throw;
        }
    }

    private StreamConfig CreateConfig()
    {
        var kafka = connections.Value.Kafka(connections.Value.Main, "filter");
        var filter = options.Value;
        return new StreamConfig<ByteArraySerDes, ByteArraySerDes>
        {
            ApplicationId = filter.ApplicationId,
            BootstrapServers = kafka.BootstrapServers,
            SecurityProtocol = kafka.SecurityProtocol,
            SaslMechanism = kafka.SaslMechanism,
            SaslUsername = kafka.SaslUsername,
            SaslPassword = kafka.SaslPassword,
            SslCaPem = kafka.SslCaPem,
            SslEndpointIdentificationAlgorithm = kafka.SslEndpointIdentificationAlgorithm,
            SocketTimeoutMs = kafka.SocketTimeoutMs,
            AllowAutoCreateTopics = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            Guarantee = ProcessingGuarantee.AT_LEAST_ONCE,
            CommitIntervalMs = filter.CommitIntervalMs,
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = filter.MessageTimeoutMs,
            Logger = loggerFactory
        };
    }
}
