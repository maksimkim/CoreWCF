// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.ServiceModel.Channels;
using System.Threading.Tasks;
using Azure.Messaging.ServiceBus;
using CoreWCF.Runtime;

namespace CoreWCF.ServiceModel.Channels
{
    /// <summary>
    /// Channel factory for request/reply <see cref="IRequestChannel"/>s. Each
    /// channel gets its own reply session id; all of a channel's in-flight
    /// requests share that session and are demultiplexed by
    /// <c>CorrelationId</c>.
    /// </summary>
    internal sealed class AzureServiceBusRequestChannelFactory : ChannelFactoryBase<IRequestChannel>
    {
        private readonly AzureServiceBusTransportBindingElement _transport;

        public AzureServiceBusRequestChannelFactory(
            AzureServiceBusTransportBindingElement transport,
            BindingContext context)
            : base(context.Binding)
        {
            _transport = transport;

            MessageEncodingBindingElement encodingElement =
                context.BindingParameters.Find<MessageEncodingBindingElement>()
                ?? new TextMessageEncodingBindingElement();
            MessageEncoderFactory = encodingElement.CreateMessageEncoderFactory();
        }

        internal MessageEncoderFactory MessageEncoderFactory { get; }

        internal ServiceBusClient Client => _transport.Client;

        internal string ReplyQueueName => _transport.ReplyQueueName!;

        internal int PrefetchCount => _transport.PrefetchCount;

        protected override IRequestChannel OnCreateChannel(System.ServiceModel.EndpointAddress address, Uri via)
            => new AzureServiceBusRequestChannel(this, address, via, MessageEncoderFactory.Encoder);

        protected override void OnOpen(TimeSpan timeout) { }

        protected override IAsyncResult OnBeginOpen(TimeSpan timeout, AsyncCallback callback, object state)
            => Task.CompletedTask.ToApm(callback, state);

        protected override void OnEndOpen(IAsyncResult result) => result.ToApmEnd();
    }
}
