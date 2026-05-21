// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Threading;
using System.Threading.Tasks;
using Azure.Messaging.ServiceBus;
using CoreWCF.Configuration;
using CoreWCF.Queue.Common;
using Microsoft.Extensions.Logging;

namespace CoreWCF.Channels
{
    /// <summary>
    /// Pumps messages from an Azure Service Bus entity (queue or topic
    /// subscription) into the CoreWCF dispatch pipeline.
    /// </summary>
    /// <remarks>
    /// One pump per <see cref="AzureServiceBusBinding"/>-bound endpoint. The
    /// pump owns its own <see cref="ServiceBusProcessor"/> but only owns the
    /// <see cref="ServiceBusClient"/> if it was constructed from the binding's
    /// connection string (i.e. not injected via DI).
    /// </remarks>
    internal sealed class AzureServiceBusTransportPump : QueueTransportPump, IAsyncDisposable
    {
        private readonly AzureServiceBusTransportBindingElement _bindingElement;
        private readonly IServiceDispatcher _serviceDispatcher;
        private readonly ILogger<AzureServiceBusTransportPump> _logger;
        private readonly ServiceBusClient _client;
        private readonly MessageEncoder _replyEncoder;
        private readonly bool _ownsClient;
        private readonly string _entityPath;
        private readonly ConcurrentDictionary<string, ServiceBusSender> _replySenders = new ConcurrentDictionary<string, ServiceBusSender>(StringComparer.Ordinal);
        private readonly Func<string, ServiceBusSender> _senderFactory;
        private ServiceBusProcessor _processor;
        private QueueTransportContext _queueTransportContext;
        private bool _started;
        private bool _disposed;

        public AzureServiceBusTransportPump(
            AzureServiceBusTransportBindingElement bindingElement,
            ServiceBusClient client,
            MessageEncoder replyEncoder,
            IServiceDispatcher serviceDispatcher,
            ILogger<AzureServiceBusTransportPump> logger)
        {
            _bindingElement = bindingElement ?? throw new ArgumentNullException(nameof(bindingElement));
            _client = client ?? throw new ArgumentNullException(nameof(client));
            _replyEncoder = replyEncoder ?? throw new ArgumentNullException(nameof(replyEncoder));
            _serviceDispatcher = serviceDispatcher ?? throw new ArgumentNullException(nameof(serviceDispatcher));
            _logger = logger;

            // Pump owns the client iff it was built from the binding's connection string
            // (callers passing a pre-built client typically retain ownership).
            _ownsClient = !string.IsNullOrEmpty(bindingElement.ConnectionString);

            _entityPath = ExtractEntityPath(serviceDispatcher.BaseAddress);
            if (string.IsNullOrEmpty(_entityPath))
            {
                throw new ArgumentException(SR.Format(SR.InvalidEntityName, serviceDispatcher.BaseAddress));
            }

            _senderFactory = queueName => _replySenders.GetOrAdd(queueName, qn => _client.CreateSender(qn));
        }

        public override Task StartPumpAsync(QueueTransportContext queueTransportContext, CancellationToken token)
        {
            _queueTransportContext = queueTransportContext ?? throw new ArgumentNullException(nameof(queueTransportContext));

            ServiceBusProcessorOptions options = new ServiceBusProcessorOptions
            {
                ReceiveMode = _bindingElement.ReceiveMode,
                MaxConcurrentCalls = _bindingElement.MaxConcurrentCalls,
                PrefetchCount = _bindingElement.PrefetchCount,
                AutoCompleteMessages = false,
            };

            _processor = _client.CreateProcessor(_entityPath, options);
            _processor.ProcessMessageAsync += OnProcessMessageAsync;
            _processor.ProcessErrorAsync += OnProcessErrorAsync;

            _logger.LogInformation(
                "Starting Azure Service Bus processor for entity '{entity}' (maxConcurrent={max}, prefetch={prefetch}, errorStrategy={strategy}).",
                _entityPath, options.MaxConcurrentCalls, options.PrefetchCount, _bindingElement.ErrorHandlingStrategy);

            _started = true;
            return _processor.StartProcessingAsync(token);
        }

        public override async Task StopPumpAsync(CancellationToken token)
        {
            if (!_started || _processor == null)
            {
                return;
            }

            try
            {
                if (_processor.IsProcessing)
                {
                    await _processor.StopProcessingAsync(token).ConfigureAwait(false);
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error while stopping Azure Service Bus processor for entity '{entity}'.", _entityPath);
            }

            await _processor.DisposeAsync().ConfigureAwait(false);
            _processor = null;
            _started = false;

            foreach (ServiceBusSender sender in _replySenders.Values)
            {
                try
                {
                    await sender.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _logger.LogDebug(ex, "Error disposing reply sender for entity '{entity}'.", sender.EntityPath);
                }
            }

            _replySenders.Clear();
        }

        public async ValueTask DisposeAsync()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;

            await StopPumpAsync(CancellationToken.None).ConfigureAwait(false);

            if (_ownsClient)
            {
                await _client.DisposeAsync().ConfigureAwait(false);
            }
        }

        private async Task OnProcessMessageAsync(ProcessMessageEventArgs args)
        {
            ServiceBusReceivedMessage message = args.Message;
            _logger.LogDebug(
                "Received Azure Service Bus message {messageId} (sequence={seq}, size={size}) from '{entity}'.",
                message.MessageId, message.SequenceNumber, message.Body?.ToMemory().Length ?? 0, _entityPath);

            AzureServiceBusMessageProperty msgProperty = new AzureServiceBusMessageProperty(message);

            ReadOnlyMemory<byte> body = message.Body.ToMemory();
            AzureServiceBusRequestContext context = new AzureServiceBusRequestContext(
                _replyEncoder,
                _senderFactory,
                msgProperty.ReplyAddress,
                _client.FullyQualifiedNamespace,
                message.CorrelationId,
                _logger)
            {
                QueueMessageReader = PipeReader.Create(new ReadOnlySequence<byte>(body)),
                LocalAddress = new EndpointAddress(_queueTransportContext.ServiceDispatcher.BaseAddress),
                QueueTransportContext = _queueTransportContext,
                ReceiveContext = new AzureServiceBusReceiveContext(
                    args,
                    _bindingElement.ErrorHandlingStrategy,
                    _bindingElement.DeadLetterReason,
                    _logger),
                Properties =
                {
                    [AzureServiceBusMessageProperty.Name] = msgProperty,
                },
            };

            await _queueTransportContext.QueueMessageDispatcher(context).ConfigureAwait(false);
        }

        private Task OnProcessErrorAsync(ProcessErrorEventArgs args)
        {
            _logger.LogError(
                args.Exception,
                "Azure Service Bus processor error for entity '{entity}' (source={source}).",
                _entityPath, args.ErrorSource);
            return Task.CompletedTask;
        }

        /// <summary>
        /// Strips the leading '/' from the URI path. Supports both queue names
        /// (e.g. <c>sb://ns/myqueue</c>) and topic subscriptions
        /// (e.g. <c>sb://ns/mytopic/Subscriptions/mysub</c>).
        /// </summary>
        private static string ExtractEntityPath(Uri baseAddress)
        {
            if (baseAddress == null)
            {
                return null;
            }

            string path = baseAddress.AbsolutePath;
            if (string.IsNullOrEmpty(path) || path == "/")
            {
                return null;
            }

            return path.TrimStart('/');
        }
    }
}
