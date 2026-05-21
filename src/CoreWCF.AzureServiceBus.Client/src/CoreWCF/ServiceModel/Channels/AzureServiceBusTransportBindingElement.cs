// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.ServiceModel.Channels;
using Azure.Messaging.ServiceBus;

namespace CoreWCF.ServiceModel.Channels
{
    /// <summary>
    /// Transport binding element for the client-side Azure Service Bus binding.
    /// Carries the <see cref="ServiceBusClient"/> the channels send through plus
    /// the (optional) reply queue name that enables request/reply.
    /// </summary>
    public sealed class AzureServiceBusTransportBindingElement : TransportBindingElement
    {
        private readonly ServiceBusClient _client;
        private readonly string? _replyQueueName;
        private int _prefetchCount;

        public AzureServiceBusTransportBindingElement(ServiceBusClient client, string? replyQueueName)
        {
            _client = client ?? throw new ArgumentNullException(nameof(client));
            _replyQueueName = replyQueueName;
        }

        private AzureServiceBusTransportBindingElement(AzureServiceBusTransportBindingElement other)
            : base(other)
        {
            // Shallow copy — the ServiceBusClient is owned by the application,
            // not by the binding.
            _client = other._client;
            _replyQueueName = other._replyQueueName;
            _prefetchCount = other._prefetchCount;
        }

        internal ServiceBusClient Client => _client;

        internal string? ReplyQueueName => _replyQueueName;

        /// <summary>
        /// SDK prefetch count for the reply-session receiver. Defaults to 0.
        /// </summary>
        public int PrefetchCount
        {
            get => _prefetchCount;
            set
            {
                if (value < 0) throw new ArgumentOutOfRangeException(nameof(value));
                _prefetchCount = value;
            }
        }

        public override string Scheme => AzureServiceBusConstants.Scheme;

        public override BindingElement Clone() => new AzureServiceBusTransportBindingElement(this);

        public override T GetProperty<T>(BindingContext context)
            where T : class
        {
            if (context == null) throw new ArgumentNullException(nameof(context));
            return context.GetInnerProperty<T>();
        }

        public override bool CanBuildChannelFactory<TChannel>(BindingContext context)
        {
            if (typeof(TChannel) == typeof(IOutputChannel))
            {
                return true;
            }

            if (typeof(TChannel) == typeof(IRequestChannel))
            {
                return !string.IsNullOrEmpty(_replyQueueName);
            }

            return false;
        }

        public override IChannelFactory<TChannel> BuildChannelFactory<TChannel>(BindingContext context)
        {
            if (context == null) throw new ArgumentNullException(nameof(context));

            if (typeof(TChannel) == typeof(IOutputChannel))
            {
                return (IChannelFactory<TChannel>)(object)new AzureServiceBusOutputChannelFactory(this, context);
            }

            if (typeof(TChannel) == typeof(IRequestChannel))
            {
                if (string.IsNullOrEmpty(_replyQueueName))
                {
                    throw new InvalidOperationException(
                        "Request/reply requires a reply queue name. Construct AzureServiceBusBinding with a non-null replyQueueName.");
                }

                return (IChannelFactory<TChannel>)(object)new AzureServiceBusRequestChannelFactory(this, context);
            }

            throw new NotSupportedException(
                $"{nameof(AzureServiceBusTransportBindingElement)} only supports {nameof(IOutputChannel)} and {nameof(IRequestChannel)}.");
        }
    }
}
