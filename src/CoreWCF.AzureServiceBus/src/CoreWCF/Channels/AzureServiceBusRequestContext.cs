// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Azure.Messaging.ServiceBus;
using CoreWCF.Queue.Common;
using Microsoft.Extensions.Logging;

namespace CoreWCF.Channels
{
    /// <summary>
    /// <see cref="RequestContext"/> for an Azure Service Bus message that can route
    /// dispatcher-produced replies back to the requester's session-enabled response
    /// queue.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Acts exactly like the base <see cref="QueueMessageContext"/> for one-way
    /// operations (the dispatcher calls <see cref="ReplyAsync(Message)"/> with a
    /// null message and we no-op; <see cref="Dispatcher.MessageRpc"/> cleanup
    /// completes the underlying <see cref="ReceiveContext"/>).
    /// </para>
    /// <para>
    /// For two-way operations, the dispatcher hands us a reply <see cref="Message"/>.
    /// We encode it with the binding's message encoder, build a
    /// <see cref="ServiceBusMessage"/> tagged with the requester's
    /// <see cref="AzureServiceBusReplyAddress.SessionId"/>, and send it via a
    /// pump-owned <see cref="ServiceBusSender"/>. The reply's
    /// <see cref="ServiceBusMessage.CorrelationId"/> is set to whatever
    /// <see cref="ServiceBusReceivedMessage.CorrelationId"/> the requester set on
    /// the incoming message, so the client can disambiguate replies arriving on a
    /// shared reply session. The receive-context completion stays the runtime's
    /// responsibility — we never call <c>Complete/Abandon</c> ourselves.
    /// </para>
    /// </remarks>
    internal sealed class AzureServiceBusRequestContext : QueueMessageContext
    {
        private readonly MessageEncoder _encoder;
        private readonly Func<string, ServiceBusSender> _senderFactory;
        private readonly AzureServiceBusReplyAddress _replyAddress;
        private readonly string _clientNamespace;
        private readonly string _incomingCorrelationId;
        private readonly ILogger _logger;

        public AzureServiceBusRequestContext(
            MessageEncoder encoder,
            Func<string, ServiceBusSender> senderFactory,
            AzureServiceBusReplyAddress replyAddress,
            string clientNamespace,
            string incomingCorrelationId,
            ILogger logger)
        {
            _encoder = encoder ?? throw new ArgumentNullException(nameof(encoder));
            _senderFactory = senderFactory ?? throw new ArgumentNullException(nameof(senderFactory));
            _replyAddress = replyAddress;
            _clientNamespace = clientNamespace;
            _incomingCorrelationId = incomingCorrelationId;
            _logger = logger;
        }

        public override Task ReplyAsync(Message message) => ReplyAsync(message, CancellationToken.None);

        public override async Task ReplyAsync(Message message, CancellationToken token)
        {
            if (message == null)
            {
                // One-way path: the dispatch runtime will complete the underlying
                // ReceiveContext via MessageRpc.DisposeRequestContextAsync.
                return;
            }

            if (_replyAddress == null)
            {
                _logger?.LogWarning(SR.ReplyAddressMissing);
                return;
            }

            if (!string.Equals(_replyAddress.Namespace, _clientNamespace, StringComparison.OrdinalIgnoreCase))
            {
                _logger?.LogWarning(SR.Format(SR.ReplyToNamespaceMismatch, _replyAddress.Namespace, _clientNamespace));
                return;
            }

            byte[] payload;
            using (MemoryStream stream = new MemoryStream())
            {
                await _encoder.WriteMessageAsync(message, stream).ConfigureAwait(false);
                payload = stream.ToArray();
            }

            ServiceBusMessage sbReply = new ServiceBusMessage(BinaryData.FromBytes(payload))
            {
                SessionId = _replyAddress.SessionId,
                ContentType = _encoder.ContentType,
            };

            // Echo the requester's CorrelationId on the reply so the client can
            // disambiguate which of its in-flight requests this reply matches
            // when multiple requests share the same reply session.
            if (!string.IsNullOrEmpty(_incomingCorrelationId))
            {
                sbReply.CorrelationId = _incomingCorrelationId;
            }

            ServiceBusSender sender = _senderFactory(_replyAddress.QueueName);
            await sender.SendMessageAsync(sbReply, token).ConfigureAwait(false);

            _logger?.LogDebug(
                "Sent Azure Service Bus reply to '{queue}' (sessionId={sid}, correlationId={cid}, bytes={bytes}).",
                _replyAddress.QueueName, _replyAddress.SessionId, sbReply.CorrelationId, payload.Length);
        }
    }
}
