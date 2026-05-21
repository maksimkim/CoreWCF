// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System.Threading;
using System.Threading.Tasks;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Logging;

namespace CoreWCF.Channels
{
    /// <summary>
    /// <see cref="ReceiveContext"/> for an Azure Service Bus message. The
    /// transport pump installs one of these on every dispatched
    /// <see cref="QueueMessageContext"/>. Successful dispatch calls
    /// <see cref="CompleteAsync"/> and faulted dispatch calls
    /// <see cref="AbandonAsync"/>.
    /// </summary>
    internal sealed class AzureServiceBusReceiveContext : ReceiveContext
    {
        private readonly ProcessMessageEventArgs _args;
        private readonly AzureServiceBusErrorHandlingStrategy _strategy;
        private readonly string _deadLetterReason;
        private readonly ILogger _logger;

        public AzureServiceBusReceiveContext(
            ProcessMessageEventArgs args,
            AzureServiceBusErrorHandlingStrategy strategy,
            string deadLetterReason,
            ILogger logger)
        {
            _args = args;
            _strategy = strategy;
            _deadLetterReason = deadLetterReason;
            _logger = logger;
        }

        protected override async Task OnAbandonAsync(CancellationToken token)
        {
            switch (_strategy)
            {
                case AzureServiceBusErrorHandlingStrategy.Ignore:
                    _logger.LogDebug("Completing faulted ServiceBus message {messageId} (Ignore strategy).", _args.Message.MessageId);
                    await _args.CompleteMessageAsync(_args.Message, token).ConfigureAwait(false);
                    break;

                case AzureServiceBusErrorHandlingStrategy.Abandon:
                    _logger.LogDebug("Abandoning ServiceBus message {messageId} (Abandon strategy).", _args.Message.MessageId);
                    await _args.AbandonMessageAsync(_args.Message, propertiesToModify: null, token).ConfigureAwait(false);
                    break;

                case AzureServiceBusErrorHandlingStrategy.DeadLetter:
                default:
                    _logger.LogDebug("Dead-lettering ServiceBus message {messageId} (DeadLetter strategy).", _args.Message.MessageId);
                    await _args.DeadLetterMessageAsync(
                        _args.Message,
                        deadLetterReason: _deadLetterReason,
                        deadLetterErrorDescription: null,
                        cancellationToken: token).ConfigureAwait(false);
                    break;
            }
        }

        protected override Task OnCompleteAsync(CancellationToken token)
        {
            _logger.LogDebug("Completing ServiceBus message {messageId}.", _args.Message.MessageId);
            return _args.CompleteMessageAsync(_args.Message, token);
        }
    }
}
