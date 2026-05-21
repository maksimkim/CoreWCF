// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using Azure.Messaging.ServiceBus;

namespace CoreWCF.Channels
{
    /// <summary>
    /// Message property attached to every incoming CoreWCF <see cref="Message"/> received
    /// over the Azure Service Bus transport. Exposes the raw
    /// <see cref="ServiceBusReceivedMessage"/> so user code can inspect headers,
    /// application properties, session/correlation ids, etc.
    /// </summary>
    public sealed class AzureServiceBusMessageProperty
    {
        /// <summary>
        /// Name under which this property is stored in
        /// <see cref="MessageProperties"/>.
        /// </summary>
        public const string Name = "CoreWCF.Channels.AzureServiceBusMessageProperty";

        private bool _replyAddressParsed;
        private AzureServiceBusReplyAddress _replyAddress;

        public AzureServiceBusMessageProperty(ServiceBusReceivedMessage message)
        {
            Message = message;
        }

        /// <summary>
        /// The underlying Service Bus message including its body, headers, and
        /// application properties.
        /// </summary>
        public ServiceBusReceivedMessage Message { get; }

        /// <summary>
        /// The parsed <see cref="AzureServiceBusReplyAddress"/> if the incoming message
        /// carried a well-formed <c>ReplyTo</c> header in the canonical
        /// <c>sb://{namespace}/{queue}?sessionId={sid}</c> format; otherwise <c>null</c>.
        /// </summary>
        /// <remarks>
        /// Parsed lazily and cached. Returns <c>null</c> for one-way fire-and-forget
        /// messages that don't request a reply.
        /// </remarks>
        public AzureServiceBusReplyAddress ReplyAddress
        {
            get
            {
                if (!_replyAddressParsed)
                {
                    AzureServiceBusReplyAddress.TryParse(Message?.ReplyTo, out _replyAddress);
                    _replyAddressParsed = true;
                }

                return _replyAddress;
            }
        }
    }
}

