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
    /// Channel factory for one-way <see cref="IOutputChannel"/>s. Each channel
    /// gets its own <see cref="ServiceBusSender"/> targeting the request queue
    /// encoded in the endpoint address.
    /// </summary>
    internal sealed class AzureServiceBusOutputChannelFactory : ChannelFactoryBase<IOutputChannel>
    {
        private readonly AzureServiceBusTransportBindingElement _transport;

        public AzureServiceBusOutputChannelFactory(
            AzureServiceBusTransportBindingElement transport,
            BindingContext context)
            : base(context.Binding)
        {
            _transport = transport;
            BufferManager = BufferManager.CreateBufferManager(transport.MaxBufferPoolSize, int.MaxValue);

            MessageEncodingBindingElement encodingElement =
                context.BindingParameters.Find<MessageEncodingBindingElement>()
                ?? new TextMessageEncodingBindingElement();
            MessageEncoderFactory = encodingElement.CreateMessageEncoderFactory();
        }

        internal BufferManager BufferManager { get; }

        internal MessageEncoderFactory MessageEncoderFactory { get; }

        internal ServiceBusClient Client => _transport.Client;

        protected override IOutputChannel OnCreateChannel(System.ServiceModel.EndpointAddress address, Uri via)
            => new AzureServiceBusOutputChannel(this, address, via, MessageEncoderFactory.Encoder);

        protected override void OnOpen(TimeSpan timeout) { }

        protected override IAsyncResult OnBeginOpen(TimeSpan timeout, AsyncCallback callback, object state)
            => Task.CompletedTask.ToApm(callback, state);

        protected override void OnEndOpen(IAsyncResult result) => result.ToApmEnd();

        protected override void OnClosed()
        {
            base.OnClosed();
            BufferManager.Clear();
        }
    }
}
