// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.ServiceModel.Channels;
using System.Threading;
using System.Threading.Tasks;
using Azure.Messaging.ServiceBus;
using CoreWCF.Runtime;

namespace CoreWCF.ServiceModel.Channels
{
    /// <summary>
    /// One-way output channel — sends a SOAP envelope to a single Service Bus
    /// queue. Used for <c>[OperationContract(IsOneWay = true)]</c> operations.
    /// </summary>
    internal sealed class AzureServiceBusOutputChannel : ChannelBase, IOutputChannel
    {
        private readonly AzureServiceBusOutputChannelFactory _parent;
        private readonly MessageEncoder _encoder;
        private ServiceBusSender? _sender;

        public AzureServiceBusOutputChannel(
            AzureServiceBusOutputChannelFactory parent,
            System.ServiceModel.EndpointAddress address,
            Uri via,
            MessageEncoder encoder)
            : base(parent)
        {
            _parent = parent;
            RemoteAddress = address ?? throw new ArgumentNullException(nameof(address));
            Via = via ?? throw new ArgumentNullException(nameof(via));
            _encoder = encoder ?? throw new ArgumentNullException(nameof(encoder));

            if (!string.Equals(address.Uri.Scheme, AzureServiceBusConstants.Scheme, StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException($"Endpoint scheme must be '{AzureServiceBusConstants.Scheme}' but was '{address.Uri.Scheme}'.");
            }
        }

        public System.ServiceModel.EndpointAddress RemoteAddress { get; }

        public Uri Via { get; }

        private string ResolveQueueName() => RemoteAddress.Uri.AbsolutePath.TrimStart('/');

        protected override void OnOpen(TimeSpan timeout)
        {
            _sender = _parent.Client.CreateSender(ResolveQueueName());
        }

        protected override IAsyncResult OnBeginOpen(TimeSpan timeout, AsyncCallback callback, object state)
        {
            OnOpen(timeout);
            return Task.CompletedTask.ToApm(callback, state);
        }

        protected override void OnEndOpen(IAsyncResult result) => result.ToApmEnd();

        protected override void OnAbort() => OnClose(TimeSpan.Zero);

        protected override void OnClose(TimeSpan timeout)
        {
            ServiceBusSender? sender = _sender;
            _sender = null;
            sender?.CloseAsync().ConfigureAwait(false).GetAwaiter().GetResult();
        }

        protected override IAsyncResult OnBeginClose(TimeSpan timeout, AsyncCallback callback, object state)
            => CloseSenderAsync().ToApm(callback, state);

        protected override void OnEndClose(IAsyncResult result) => result.ToApmEnd();

        private async Task CloseSenderAsync()
        {
            ServiceBusSender? sender = _sender;
            _sender = null;
            if (sender != null)
            {
                await sender.CloseAsync().ConfigureAwait(false);
            }
        }

        public void Send(Message message) => Send(message, DefaultSendTimeout);

        public void Send(Message message, TimeSpan timeout)
            => SendAsync(message, timeout).ConfigureAwait(false).GetAwaiter().GetResult();

        public IAsyncResult BeginSend(Message message, AsyncCallback callback, object state)
            => SendAsync(message, DefaultSendTimeout).ToApm(callback, state);

        public IAsyncResult BeginSend(Message message, TimeSpan timeout, AsyncCallback callback, object state)
            => SendAsync(message, timeout).ToApm(callback, state);

        public void EndSend(IAsyncResult result) => result.ToApmEnd();

        private async Task SendAsync(Message message, TimeSpan timeout)
        {
            if (_sender == null)
            {
                throw new InvalidOperationException("Channel is not open.");
            }

            ArraySegment<byte> buffer;
            try
            {
                RemoteAddress.ApplyTo(message);
                buffer = _encoder.WriteMessage(message, int.MaxValue, _parent.BufferManager);
            }
            finally
            {
                message.Close();
            }

            using CancellationTokenSource cts = new(timeout);
            try
            {
                ServiceBusMessage sbMessage = new(BinaryData.FromBytes(buffer.AsMemory()))
                {
                    ContentType = _encoder.ContentType,
                };

                await _sender.SendMessageAsync(sbMessage, cts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cts.IsCancellationRequested)
            {
                throw new TimeoutException($"Service Bus send timed out after {timeout}.");
            }
            finally
            {
                _parent.BufferManager.ReturnBuffer(buffer.Array);
            }
        }

        public override T GetProperty<T>()
            where T : class
        {
            if (typeof(T) == typeof(IOutputChannel))
            {
                return (T)(object)this;
            }

            T? encoderProperty = _encoder.GetProperty<T>();
            if (encoderProperty != null)
            {
                return encoderProperty;
            }

            return base.GetProperty<T>();
        }
    }
}
