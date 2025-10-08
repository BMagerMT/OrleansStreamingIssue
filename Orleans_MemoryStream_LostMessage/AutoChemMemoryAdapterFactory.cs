using System.Text.RegularExpressions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Orleans.Providers;
using Orleans.Providers.Streams.Common;
using Orleans.Runtime;
using Orleans.Streams;

namespace Orleans_MemoryStream_LostMessage
{
    public partial class AutoChemMemoryAdapterFactory<TSerializer> : IQueueAdapterFactory, IQueueAdapter, IQueueAdapterCache
        where TSerializer : class, IMemoryMessageBodySerializer
    {
        private readonly MemoryAdapterFactory<TSerializer> _memoryAdapterFactory;
        private readonly ILoggerFactory _loggerFactory;

        public AutoChemMemoryAdapterFactory(MemoryAdapterFactory<TSerializer> memoryAdapterFactory,
            ILoggerFactory loggerFactory)
        {
            _memoryAdapterFactory = memoryAdapterFactory;
            _loggerFactory = loggerFactory;
        }

        /// <summary>
        /// Creates a new <see cref="MemoryAdapterFactory{TSerializer}"/> instance.
        /// </summary>
        /// <param name="services">The services.</param>
        /// <param name="name">The provider name.</param>
        /// <returns>A mew <see cref="MemoryAdapterFactory{TSerializer}"/> instance.</returns>
        public static AutoChemMemoryAdapterFactory<TSerializer> Create(IServiceProvider services, string name)
        {
            return new AutoChemMemoryAdapterFactory<TSerializer>(
                MemoryAdapterFactory<TSerializer>.Create(services, name),
                services.GetRequiredService<ILoggerFactory>());
        }

        public string Name => _memoryAdapterFactory.Name;

        public bool IsRewindable => _memoryAdapterFactory.IsRewindable;

        public StreamProviderDirection Direction => _memoryAdapterFactory.Direction;

        public Task<IQueueAdapter> CreateAdapter()
        {
            return _memoryAdapterFactory.CreateAdapter();
        }

        public IQueueCache CreateQueueCache(QueueId queueId)
        {
            return new QueueCache(_memoryAdapterFactory.CreateQueueCache(queueId), _loggerFactory);
        }

        public IQueueAdapterReceiver CreateReceiver(QueueId queueId)
        {
            return _memoryAdapterFactory.CreateReceiver(queueId);
        }

        public Task<IStreamFailureHandler> GetDeliveryFailureHandler(QueueId queueId)
        {
            return _memoryAdapterFactory.GetDeliveryFailureHandler(queueId);
        }

        public IQueueAdapterCache GetQueueAdapterCache()
        {
            return new QueueAdapterCache(_memoryAdapterFactory.GetQueueAdapterCache(), _loggerFactory);
        }

        public IStreamQueueMapper GetStreamQueueMapper()
        {
            return _memoryAdapterFactory.GetStreamQueueMapper();
        }

        public Task QueueMessageBatchAsync<T>(StreamId streamId, IEnumerable<T> events, StreamSequenceToken token, Dictionary<string, object> requestContext)
        {
            return _memoryAdapterFactory.QueueMessageBatchAsync(streamId, events, token, requestContext);
        }

        private class QueueAdapterCache : IQueueAdapterCache
        {
            private readonly IQueueAdapterCache _queueAdapterCache;
            private readonly ILoggerFactory _loggerFactory;

            public QueueAdapterCache(IQueueAdapterCache queueAdapterCache, ILoggerFactory loggerFactory)
            {
                _queueAdapterCache = queueAdapterCache;
                _loggerFactory = loggerFactory;
            }

            public IQueueCache CreateQueueCache(QueueId queueId)
            {
                return new QueueCache(_queueAdapterCache.CreateQueueCache(queueId), _loggerFactory);
            }
        }

        private class QueueCache : IQueueCache
        {
            private readonly IQueueCache _queueCache;
            private readonly ILoggerFactory _loggerFactory;

            public QueueCache(IQueueCache queueCache, ILoggerFactory loggerFactory)
            {
                _queueCache = queueCache;
                _loggerFactory = loggerFactory;
            }

            public void AddToCache(IList<IBatchContainer> messages)
            {
                _queueCache.AddToCache(messages);
            }

            public IQueueCacheCursor GetCacheCursor(StreamId streamId, StreamSequenceToken token)
            {
                return new QueueCacheCursor(_queueCache, streamId, token, 
                    _loggerFactory.CreateLogger<QueueCacheCursor>());
            }

            public int GetMaxAddCount()
            {
                return _queueCache.GetMaxAddCount();
            }

            public bool IsUnderPressure()
            {
                return _queueCache.IsUnderPressure();
            }

            public bool TryPurgeFromCache(out IList<IBatchContainer> purgedItems)
            {
                return _queueCache.TryPurgeFromCache(out purgedItems);
            }
        }

        private class QueueCacheCursor : IQueueCacheCursor
        {
            private readonly IQueueCache _queueCache;
            private readonly StreamId _streamId;
            private IQueueCacheCursor _queueCacheCursor;
            private readonly ILogger _logger;

            public QueueCacheCursor(IQueueCache queueCache, StreamId streamId, StreamSequenceToken token,
                ILogger logger)
            {
                _queueCache = queueCache;
                _streamId = streamId;
                _queueCacheCursor = queueCache.GetCacheCursor(streamId, token);
                _logger = logger;
            }

            public void Dispose()
            {
                _queueCacheCursor.Dispose();
            }

            public IBatchContainer GetCurrent(out Exception exception)
            {
                return _queueCacheCursor.GetCurrent(out exception);
            }

            public bool MoveNext()
            {
                try
                {
                    return _queueCacheCursor.MoveNext();
                }
                catch (QueueCacheMissException exception)
                {
                    _queueCacheCursor.Dispose();

                    _logger.LogWarning($"Cache miss detected for stream {_streamId}, low token: {exception.Low}, high token: {exception.High}. Recreating cursor to recover from the cache miss.");

                    // start from the entry at the low token, which is the first entry we know is still in the cache.
                    // start from the entry at the low token, which is the first entry we know is still in the cache.
                    var match = SequenceNumberEventIndexRegex().Match(exception.Low);
                    var tokenParsed = long.TryParse(exception.Low, out var lowTokenLong);
                    var lowToken = match.Success ? new EventSequenceToken(long.Parse(match.Groups[1].Value), int.Parse(match.Groups[2].Value)) : null;
                    // Recreate the cursor to recover from the cache miss
                    _queueCacheCursor = _queueCache.GetCacheCursor(_streamId, lowToken);

                    return _queueCacheCursor.MoveNext();
                }
            }

            public void RecordDeliveryFailure()
            {
                _queueCacheCursor.RecordDeliveryFailure();
            }

            public void Refresh(StreamSequenceToken token)
            {
                _queueCacheCursor.Refresh(token);
            }
        }
        [GeneratedRegex(@"SeqNum=(\d+), EventIndex=(\d+)")]
        private static partial Regex SequenceNumberEventIndexRegex();
    }
}
