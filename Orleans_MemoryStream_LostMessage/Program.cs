// <configuration>

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Orleans.Streams;

var builder = new HostBuilder();

builder.UseOrleans(static siloBuilder =>
{
    siloBuilder.UseLocalhostClustering();
    siloBuilder.AddMemoryGrainStorage("PubSubStore");
    siloBuilder.ConfigureLogging(logging => logging.AddConsole());
    siloBuilder.AddMemoryStreams(Constants.StreamProviderName, cfg =>
    {
        cfg.ConfigureCacheEviction(cacheEvictionOptions =>
        {
            cacheEvictionOptions.Configure(options =>
            {
                options.DataMaxAgeInCache = TimeSpan.FromSeconds(20);
                options.DataMinTimeInCache = TimeSpan.FromSeconds(20);
                options.MetadataMinTimeInCache = TimeSpan.FromSeconds(20);
            });
        });

        //cfg.ConfigurePullingAgent(pullingAgentOptions =>
        //{
        //    pullingAgentOptions.Configure(opt =>
        //    {
        //        opt.StreamInactivityPeriod = TimeSpan.FromSeconds(15);
        //        opt.GetQueueMsgsTimerPeriod = TimeSpan.FromSeconds(5);
        //    });
        //});
    });
});

using var host = builder.Build();
await host.StartAsync();

var consumerGrain1 = host.Services.GetRequiredService<IGrainFactory>().GetGrain<IConsumerGrain>(Guid.Empty);
await consumerGrain1.Subscribe();

var consumerGrain2 = host.Services.GetRequiredService<IGrainFactory>().GetGrain<IConsumerGrain>(Guid.NewGuid());
await consumerGrain2.SubscribeStream2();

var producerGrain1 = host.Services.GetRequiredService<IGrainFactory>().GetGrain<IEventProducerTestGrain>(Guid.Empty);
var producerGrain2 = host.Services.GetRequiredService<IGrainFactory>().GetGrain<IEventProducerTestGrain>(Guid.NewGuid());
await producerGrain1.Produce(1);

// Wait greater than 20 seconds to ensure the last stream 1 message is evicted from cache
for (int index = 0; index <= 80; index++)
{
    await Task.Delay(TimeSpan.FromSeconds(1));
    for (int subIndex = 0; subIndex < 10; subIndex++)
    {
        await producerGrain2.ProduceString($"Message {index} {subIndex}");
    }
}

await producerGrain1.Produce(2);
await producerGrain1.Produce(3);

Console.WriteLine("Produced 3 messages. Waiting for messages to be consumed...");
// Observe the console. Message 2 is lost.

Console.ReadKey();

Console.WriteLine("Shutting down...");

await host.StopAsync();

public interface IEventProducerTestGrain : IGrainWithGuidKey
{
    Task Produce(int item);

    Task ProduceString(string item);
}

public sealed class EventProducerTestGrain : Grain, IEventProducerTestGrain
{
    private IAsyncStream<int>? _stream1;
    private IAsyncStream<string>? _stream2;

    public override Task OnActivateAsync(CancellationToken cancellationToken)
    {
        var streamId1 = StreamId.Create(Constants.NamespaceName, Guid.Empty);
        var streamId2 = StreamId.Create(Constants.NamespaceName, 2);
        _stream1 = this.GetStreamProvider(Constants.StreamProviderName).GetStream<int>(streamId1);
        _stream2 = this.GetStreamProvider(Constants.StreamProviderName).GetStream<string>(streamId2);

        return base.OnActivateAsync(cancellationToken);
    }

    public async Task Produce(int item)
    {
        await _stream1!.OnNextAsync(item);
    }

    public async Task ProduceString(string item)
    {
        await _stream2!.OnNextAsync(item);
    }
}

public interface IConsumerGrain : IGrainWithGuidKey
{
    Task Subscribe();

    Task SubscribeStream2();
}

[KeepAlive]
public class ConsumerGrain : Grain, IConsumerGrain
{
    private readonly LoggerObserver<int> _observer;
    private readonly IClusterClient _clusterClient;

    public ConsumerGrain(IClusterClient clusterClient)
    {
        _clusterClient = clusterClient;
        _observer = new LoggerObserver<int>();
    }

    public async Task Subscribe()
    {
        var streamProvider = _clusterClient.GetStreamProvider(Constants.StreamProviderName);
        var streamId1 = StreamId.Create(Constants.NamespaceName, Guid.Empty);
        var stream1 = streamProvider.GetStream<int>(streamId1);
        await stream1.SubscribeAsync(_observer);
    }

    public async Task SubscribeStream2()
    {
        var streamProvider = _clusterClient.GetStreamProvider(Constants.StreamProviderName);
        var streamId2 = StreamId.Create(Constants.NamespaceName, 2);
        var stream2 = streamProvider.GetStream<string>(streamId2);
        await stream2.SubscribeAsync(new LoggerObserver<string>(50));
    }

    /// <summary>
    /// Class that will log streaming events
    /// </summary>
    private class LoggerObserver<T> : IAsyncObserver<T>
    {
        private int _interval = 1;
        private int _count = 0;

        public LoggerObserver(int interval = 1)
        {
            _interval = interval;
        }

        public Task OnCompletedAsync() => Task.CompletedTask;

        public Task OnErrorAsync(Exception ex) => Task.CompletedTask;

        public Task OnNextAsync(T item, StreamSequenceToken? token = null)
        {
            if (_count % _interval == 0)
            {
                Console.WriteLine($"OnNextAsync: Item: {item}, Token = {token}");
            }
            _count++;
            return Task.CompletedTask;
        }
    }

}

public static class Constants
{
    public const string StreamProviderName = "StreamProvider-1";
    public const string NamespaceName = "ns-1";
}