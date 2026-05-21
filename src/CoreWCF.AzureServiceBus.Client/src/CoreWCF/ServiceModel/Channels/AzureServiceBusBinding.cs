// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.ServiceModel.Channels;
using Azure.Messaging.ServiceBus;

namespace CoreWCF.ServiceModel.Channels
{
    /// <summary>
    /// Client-side <see cref="Binding"/> for talking to a CoreWCF service hosted
    /// on the Azure Service Bus transport.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Supports two channel shapes:
    /// <list type="bullet">
    ///   <item><see cref="IOutputChannel"/> for one-way <c>[OperationContract(IsOneWay = true)]</c> operations.</item>
    ///   <item><see cref="IRequestChannel"/> for two-way operations. Each request gets a fresh
    ///         <c>CorrelationId</c>, sends the SOAP envelope to the request queue with the
    ///         <c>ReplyTo</c> header set to <c>sb://{namespace}/{replyQueue}?sessionId={sessionId}</c>,
    ///         then awaits the response on a <c>ServiceBusSessionReceiver</c> opened on the
    ///         reply queue with that fixed sessionId. Replies are demultiplexed by
    ///         <c>CorrelationId</c>, so one channel can have many in-flight requests.</item>
    /// </list>
    /// </para>
    /// <para>
    /// IRequestChannel support requires a non-null <see cref="ReplyQueueName"/>. The reply
    /// queue must exist and have sessions enabled.
    /// </para>
    /// </remarks>
    public class AzureServiceBusBinding : Binding
    {
        private readonly AzureServiceBusTransportBindingElement _transport;
        private readonly TextMessageEncodingBindingElement _textEncoding;
        private readonly BinaryMessageEncodingBindingElement _binaryEncoding;
        private AzureServiceBusMessageEncoding _messageEncoding = AzureServiceBusMessageEncoding.Text;

        /// <summary>
        /// Creates a one-way-only binding (no request/reply support).
        /// </summary>
        public AzureServiceBusBinding(ServiceBusClient client)
            : this(client, replyQueueName: null)
        {
        }

        /// <summary>
        /// Creates a binding that supports both one-way sends and request/reply.
        /// When <paramref name="replyQueueName"/> is non-null, IRequestChannel is
        /// enabled and the reply queue must be session-enabled and pre-provisioned.
        /// </summary>
        public AzureServiceBusBinding(ServiceBusClient client, string? replyQueueName)
        {
            Name = "AzureServiceBusBinding";
            Namespace = "http://schemas.corewcf.io/2024/AzureServiceBus/";
            _transport = new AzureServiceBusTransportBindingElement(client, replyQueueName);
            _textEncoding = new TextMessageEncodingBindingElement();
            _binaryEncoding = new BinaryMessageEncodingBindingElement();
        }

        /// <summary>
        /// SDK prefetch count for the reply-session receiver. Setting this above
        /// zero lets the broker push replies into the SDK's local buffer eagerly
        /// instead of round-tripping for every receive, which is the dominant
        /// throughput knob for the request/reply path.
        /// </summary>
        public int PrefetchCount
        {
            get => _transport.PrefetchCount;
            set => _transport.PrefetchCount = value;
        }

        /// <summary>
        /// SOAP encoding used on the wire. Defaults to
        /// <see cref="AzureServiceBusMessageEncoding.Text"/>. Must match the
        /// server endpoint's encoding.
        /// </summary>
        public AzureServiceBusMessageEncoding MessageEncoding
        {
            get => _messageEncoding;
            set
            {
                if (!AzureServiceBusMessageEncodingHelper.IsDefined(value))
                {
                    throw new ArgumentOutOfRangeException(nameof(value));
                }

                _messageEncoding = value;
            }
        }

        public override string Scheme => AzureServiceBusConstants.Scheme;

        public override BindingElementCollection CreateBindingElements()
        {
            BindingElementCollection elements = new();

            MessageEncodingBindingElement encoder = MessageEncoding switch
            {
                AzureServiceBusMessageEncoding.Binary => _binaryEncoding,
                AzureServiceBusMessageEncoding.Text => _textEncoding,
                _ => _textEncoding,
            };

            elements.Add(encoder);
            elements.Add(_transport);
            return elements.Clone();
        }
    }
}
