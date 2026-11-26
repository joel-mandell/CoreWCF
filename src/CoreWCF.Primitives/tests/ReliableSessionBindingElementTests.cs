// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.IO;
using System.Xml;
using CoreWCF.Channels;
using CoreWCF.Description;
using Xunit;

namespace CoreWCF.Primitives.Tests
{
    public class ReliableSessionBindingElementTests
    {
        [Theory]
        [InlineData(false, false)]
        [InlineData(false, true)]
        [InlineData(true, false)]
        [InlineData(true, true)]
        public void WsdlAdvertisesConfiguredReliabilityAndDeliveryAssurance(bool wsrm11, bool ordered)
        {
            ReliableSessionBindingElement reliability = new ReliableSessionBindingElement(ordered)
            {
                ReliableMessagingVersion = wsrm11
                    ? ReliableMessagingVersion.WSReliableMessaging11
                    : ReliableMessagingVersion.WSReliableMessagingFebruary2005,
                InactivityTimeout = TimeSpan.FromSeconds(45),
                AcknowledgementInterval = TimeSpan.FromMilliseconds(300)
            };
            CustomBinding binding = new CustomBinding(
                reliability, new TextMessageEncodingBindingElement(), new HttpTransportBindingElement());
            ServiceEndpoint endpoint = new ServiceEndpoint(ContractDescription.GetContract<IEcho>(typeof(IEcho)),
                binding, new EndpointAddress("http://localhost/reliable.svc"));
            WsdlExporter exporter = new WsdlExporter();
            exporter.ExportEndpoint(endpoint);
            Assert.DoesNotContain(exporter.Errors, error => !error.IsWarning);

            XmlDocument document = new XmlDocument();
            using (StringWriter text = new StringWriter())
            {
                using (XmlWriter writer = XmlWriter.Create(text))
                {
                    exporter.GetGeneratedMetadata().WriteTo(writer);
                }
                document.LoadXml(text.ToString());
            }

            XmlNamespaceManager namespaces = new XmlNamespaceManager(document.NameTable);
            namespaces.AddNamespace("rm", wsrm11
                ? "http://docs.oasis-open.org/ws-rx/wsrmp/200702"
                : "http://schemas.xmlsoap.org/ws/2005/02/rm/policy");
            XmlNode assertion = document.SelectSingleNode("//rm:RMAssertion", namespaces);
            Assert.NotNull(assertion);
            if (wsrm11)
            {
                Assert.NotNull(assertion.SelectSingleNode(".//rm:ExactlyOnce", namespaces));
                Assert.Equal(ordered, assertion.SelectSingleNode(".//rm:InOrder", namespaces) != null);
            }
            Assert.NotNull(assertion.SelectSingleNode(".//*[@Milliseconds='45000']"));
            Assert.NotNull(assertion.SelectSingleNode(".//*[@Milliseconds='300']"));
        }

        [Fact]
        public void ReliableInputAndReplySessionsCanBeBuiltOverHttp()
        {
            CustomBinding binding = new CustomBinding(
                new ReliableSessionBindingElement(), new TextMessageEncodingBindingElement(), new HttpTransportBindingElement());
            Assert.True(binding.CanBuildServiceDispatcher<IInputSessionChannel>(new BindingParameterCollection()));
            Assert.True(binding.CanBuildServiceDispatcher<IReplySessionChannel>(new BindingParameterCollection()));
        }

        [Theory]
        [InlineData(TransferMode.Streamed)]
        [InlineData(TransferMode.StreamedRequest)]
        [InlineData(TransferMode.StreamedResponse)]
        public void ReliableHttpRejectsUnbufferedTransfer(TransferMode transferMode)
        {
            ReliableSessionBindingElement reliability = new ReliableSessionBindingElement();
            CustomBinding innerBinding = new CustomBinding(
                new TextMessageEncodingBindingElement(),
                new HttpTransportBindingElement { TransferMode = transferMode });
            BindingContext context = new BindingContext(innerBinding, new BindingParameterCollection());

            Assert.Throws<InvalidOperationException>(() => reliability.BuildServiceDispatcher<IReplySessionChannel>(context, null));
        }

        [ServiceContract]
        public interface IEcho
        {
            [OperationContract]
            string Echo(string value);
        }
    }
}
