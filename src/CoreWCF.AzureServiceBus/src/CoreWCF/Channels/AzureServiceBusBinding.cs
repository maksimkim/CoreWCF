// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;

namespace CoreWCF.Channels
{
    /// <summary>
    /// Public <see cref="Binding"/> for the Azure Service Bus transport.
    /// Combines a SOAP message encoder (text or binary) with an
    /// <see cref="AzureServiceBusTransportBindingElement"/>.
    /// </summary>
    public class AzureServiceBusBinding : Binding
    {
        private readonly AzureServiceBusTransportBindingElement _transport;
        private readonly TextMessageEncodingBindingElement _textEncoding;
        private readonly BinaryMessageEncodingBindingElement _binaryEncoding;

        public AzureServiceBusBinding()
        {
            Name = "AzureServiceBusBinding";
            Namespace = "http://schemas.corewcf.io/2024/AzureServiceBus/";
            _transport = new AzureServiceBusTransportBindingElement();
            _textEncoding = new TextMessageEncodingBindingElement();
            _binaryEncoding = new BinaryMessageEncodingBindingElement();
        }

        public AzureServiceBusBinding(string connectionString)
            : this()
        {
            _transport.ConnectionString = connectionString;
        }

        /// <inheritdoc cref="AzureServiceBusTransportBindingElement.ConnectionString"/>
        public string ConnectionString
        {
            get => _transport.ConnectionString;
            set => _transport.ConnectionString = value;
        }

        /// <inheritdoc cref="AzureServiceBusTransportBindingElement.MessageEncoding"/>
        public AzureServiceBusMessageEncoding MessageEncoding
        {
            get => _transport.MessageEncoding;
            set => _transport.MessageEncoding = value;
        }

        /// <inheritdoc cref="AzureServiceBusTransportBindingElement.ErrorHandlingStrategy"/>
        public AzureServiceBusErrorHandlingStrategy ErrorHandlingStrategy
        {
            get => _transport.ErrorHandlingStrategy;
            set => _transport.ErrorHandlingStrategy = value;
        }

        /// <inheritdoc cref="AzureServiceBusTransportBindingElement.MaxConcurrentCalls"/>
        public int MaxConcurrentCalls
        {
            get => _transport.MaxConcurrentCalls;
            set => _transport.MaxConcurrentCalls = value;
        }

        /// <inheritdoc cref="AzureServiceBusTransportBindingElement.PrefetchCount"/>
        public int PrefetchCount
        {
            get => _transport.PrefetchCount;
            set => _transport.PrefetchCount = value;
        }

        /// <inheritdoc cref="AzureServiceBusTransportBindingElement.DeadLetterReason"/>
        public string DeadLetterReason
        {
            get => _transport.DeadLetterReason;
            set => _transport.DeadLetterReason = value;
        }

        public override string Scheme => _transport.Scheme;

        public override BindingElementCollection CreateBindingElements()
        {
            BindingElementCollection elements = new BindingElementCollection();

            switch (MessageEncoding)
            {
                case AzureServiceBusMessageEncoding.Binary:
                    elements.Add(_binaryEncoding);
                    break;
                case AzureServiceBusMessageEncoding.Text:
                default:
                    elements.Add(_textEncoding);
                    break;
            }

            elements.Add(_transport);

            return elements;
        }

        /// <summary>
        /// Direct access to the underlying transport binding element for advanced
        /// configuration not exposed by the binding's convenience properties
        /// (for example <see cref="AzureServiceBusTransportBindingElement.ClientOptions"/>).
        /// </summary>
        public AzureServiceBusTransportBindingElement Transport => _transport;
    }
}
