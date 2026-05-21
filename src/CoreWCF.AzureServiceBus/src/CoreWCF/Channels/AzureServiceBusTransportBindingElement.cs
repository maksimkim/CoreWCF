// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using Azure.Messaging.ServiceBus;
using CoreWCF.Configuration;
using CoreWCF.Queue.Common;
using CoreWCF.Queue.Common.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace CoreWCF.Channels
{
    /// <summary>
    /// Transport binding element for the Azure Service Bus transport.
    /// </summary>
    /// <remarks>
    /// Like all CoreWCF queue transports this only supports one-way
    /// <c>[OperationContract(IsOneWay = true)]</c> operations. The base address
    /// must be of the form <c>sb://{namespace}.servicebus.windows.net/{entityName}</c>
    /// where <c>{entityName}</c> is the queue name or
    /// <c>{topic}/Subscriptions/{subscription}</c> for topic subscriptions.
    /// </remarks>
    public class AzureServiceBusTransportBindingElement : QueueBaseTransportBindingElement
    {
        /// <summary>Default URI scheme: <c>sb</c>.</summary>
        public const string AzureServiceBusScheme = "sb";

        /// <summary>Default value for <see cref="DeadLetterReason"/>.</summary>
        public const string DefaultDeadLetterReason = "CoreWCF.DispatchFailure";

        private AzureServiceBusMessageEncoding _messageEncoding = AzureServiceBusMessageEncoding.Text;
        private AzureServiceBusErrorHandlingStrategy _errorHandlingStrategy = AzureServiceBusErrorHandlingStrategy.DeadLetter;
        private int _maxConcurrentCalls = 1;
        private int _prefetchCount;

        public AzureServiceBusTransportBindingElement()
        {
        }

        private AzureServiceBusTransportBindingElement(AzureServiceBusTransportBindingElement other)
            : base(other)
        {
            ConnectionString = other.ConnectionString;
            ClientOptions = other.ClientOptions;
            _messageEncoding = other._messageEncoding;
            _errorHandlingStrategy = other._errorHandlingStrategy;
            _maxConcurrentCalls = other._maxConcurrentCalls;
            _prefetchCount = other._prefetchCount;
            DeadLetterReason = other.DeadLetterReason;
            ReceiveMode = other.ReceiveMode;
        }

        /// <summary>
        /// Connection string used to authenticate with Azure Service Bus.
        /// Required unless a singleton <see cref="ServiceBusClient"/> is registered
        /// in the dependency-injection container.
        /// </summary>
        public string ConnectionString { get; set; }

        /// <summary>Optional <see cref="ServiceBusClientOptions"/> for fine-tuning the underlying SDK client.</summary>
        public ServiceBusClientOptions ClientOptions { get; set; }

        /// <summary>
        /// Receive mode for the underlying <see cref="ServiceBusProcessor"/>. Only
        /// <see cref="ServiceBusReceiveMode.PeekLock"/> is supported because the
        /// transport relies on Complete/Abandon/DeadLetter to acknowledge each
        /// message based on the dispatch outcome.
        /// </summary>
        public ServiceBusReceiveMode ReceiveMode { get; set; } = ServiceBusReceiveMode.PeekLock;

        /// <summary>SOAP encoding used on the wire. Defaults to <see cref="AzureServiceBusMessageEncoding.Text"/>.</summary>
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

        /// <summary>
        /// How dispatch faults are handled. Defaults to
        /// <see cref="AzureServiceBusErrorHandlingStrategy.DeadLetter"/>.
        /// </summary>
        public AzureServiceBusErrorHandlingStrategy ErrorHandlingStrategy
        {
            get => _errorHandlingStrategy;
            set
            {
                if (!AzureServiceBusErrorHandlingStrategyHelper.IsDefined(value))
                {
                    throw new ArgumentOutOfRangeException(nameof(value));
                }

                _errorHandlingStrategy = value;
            }
        }

        /// <summary>Maximum number of messages dispatched concurrently per processor. Defaults to 1.</summary>
        public int MaxConcurrentCalls
        {
            get => _maxConcurrentCalls;
            set
            {
                if (value < 1)
                {
                    throw new ArgumentOutOfRangeException(nameof(value));
                }

                _maxConcurrentCalls = value;
            }
        }

        /// <summary>Number of messages prefetched by the processor. Defaults to 0.</summary>
        public int PrefetchCount
        {
            get => _prefetchCount;
            set
            {
                if (value < 0)
                {
                    throw new ArgumentOutOfRangeException(nameof(value));
                }

                _prefetchCount = value;
            }
        }

        /// <summary>
        /// Reason string applied when dead-lettering a message under
        /// <see cref="AzureServiceBusErrorHandlingStrategy.DeadLetter"/>.
        /// </summary>
        public string DeadLetterReason { get; set; } = DefaultDeadLetterReason;

        public override int ConcurrencyLevel => MaxConcurrentCalls;

        public override BindingElement Clone()
        {
            return new AzureServiceBusTransportBindingElement(this);
        }

        public override string Scheme => AzureServiceBusScheme;

        public override T GetProperty<T>(BindingContext context)
        {
            if (context == null)
            {
                throw new ArgumentNullException(nameof(context));
            }

            if (typeof(T) == typeof(ISecurityCapabilities))
            {
                return null;
            }

            return base.GetProperty<T>(context);
        }

        public override QueueTransportPump BuildQueueTransportPump(BindingContext context)
        {
            IServiceProvider serviceProvider = context.BindingParameters.Find<IServiceProvider>();
            IServiceDispatcher serviceDispatcher = context.BindingParameters.Find<IServiceDispatcher>();

            ILogger<AzureServiceBusTransportPump> logger =
                serviceProvider?.GetService<ILogger<AzureServiceBusTransportPump>>()
                ?? Microsoft.Extensions.Logging.Abstractions.NullLogger<AzureServiceBusTransportPump>.Instance;

            ServiceBusClient client = ResolveClient(serviceProvider);
            MessageEncoder replyEncoder = ResolveMessageEncoder(context);

            return new AzureServiceBusTransportPump(this, client, replyEncoder, serviceDispatcher, logger);
        }

        private static MessageEncoder ResolveMessageEncoder(BindingContext context)
        {
            MessageEncodingBindingElement encodingElement = null;

            // The encoding element is the inner-most non-transport element. Prefer
            // searching the binding's full element list (which is the snapshot we
            // were configured with) and fall back to whatever remains in the
            // context if the binding was hand-rolled by a caller.
            if (context.Binding != null)
            {
                encodingElement = context.Binding.Elements.Find<MessageEncodingBindingElement>();
            }

            if (encodingElement == null)
            {
                encodingElement = context.RemainingBindingElements.Find<MessageEncodingBindingElement>();
            }

            if (encodingElement == null)
            {
                // Default to text encoding to match AzureServiceBusBinding's default.
                encodingElement = new TextMessageEncodingBindingElement();
            }

            return encodingElement.CreateMessageEncoderFactory().Encoder;
        }

        private ServiceBusClient ResolveClient(IServiceProvider serviceProvider)
        {
            if (!string.IsNullOrEmpty(ConnectionString))
            {
                return ClientOptions != null
                    ? new ServiceBusClient(ConnectionString, ClientOptions)
                    : new ServiceBusClient(ConnectionString);
            }

            ServiceBusClient injected = serviceProvider?.GetService<ServiceBusClient>();
            if (injected != null)
            {
                return injected;
            }

            throw new InvalidOperationException(SR.MissingConnectionString);
        }
    }
}
