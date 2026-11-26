// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.Collections.Generic;
using CoreWCF.Configuration;
using Helpers;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace CoreWCF.Http.Tests
{
    public class ReliableSessionsTests
    {
        private readonly ITestOutputHelper _output;

        public ReliableSessionsTests(ITestOutputHelper output)
        {
            _output = output;
        }

        [Theory]
        [MemberData(nameof(GetTestVariations))]
        public void WSHttpBindingSimpleReliableSessions(ReliableMessagingVersion rmVersion, System.ServiceModel.ReliableMessagingVersion clientRmVersion, bool ordered)
        {
            string testString = new('a', 3000);
            var startupFilter = new RSStartup(rmVersion, ordered);
            IWebHost host = ServiceHelper.CreateWebHostBuilder(startupFilter, _output).Build();
            using (host)
            {
                host.Start();
                System.ServiceModel.WSHttpBinding wsHttpBinding = ClientHelper.GetBufferedModeWSHttpBinding("WSHttpBinding", System.ServiceModel.SecurityMode.None);
                wsHttpBinding.ReliableSession.Enabled = true;
                wsHttpBinding.ReliableSession.Ordered = ordered;
                System.ServiceModel.Channels.CustomBinding customBinding = new(wsHttpBinding);
                var reliableSessionBindingElement = customBinding.Elements.Find<System.ServiceModel.Channels.ReliableSessionBindingElement>();
                reliableSessionBindingElement.ReliableMessagingVersion = clientRmVersion;
                var factory = new System.ServiceModel.ChannelFactory<ClientContract.IEchoService>(customBinding,
                    new System.ServiceModel.EndpointAddress(startupFilter.GetServiceUri(host)));
                ClientContract.IEchoService channel = factory.CreateChannel();
                (channel as System.ServiceModel.IClientChannel).Open();
                string result = channel.EchoString(testString);
                Assert.Equal(testString, result);
                (channel as System.ServiceModel.IClientChannel).Close();
                factory.Close();
                // Create a new ChannelFactory to test connection reuse
                factory = new System.ServiceModel.ChannelFactory<ClientContract.IEchoService>(customBinding,
                    new System.ServiceModel.EndpointAddress(startupFilter.GetServiceUri(host)));
                channel = factory.CreateChannel();
                (channel as System.ServiceModel.IClientChannel).Open();
                result = channel.EchoString(testString);
                Assert.Equal(testString, result);
                (channel as System.ServiceModel.IClientChannel).Close();
            }
        }

        [Theory]
        [MemberData(nameof(GetTestVariations))]
        public void WSHttpBindingMultipleMessages(ReliableMessagingVersion rmVersion, System.ServiceModel.ReliableMessagingVersion clientRmVersion, bool ordered)
        {
            var startupFilter = new RSStartup(rmVersion, ordered);
            IWebHost host = ServiceHelper.CreateWebHostBuilder(startupFilter, _output).Build();
            using (host)
            {
                host.Start();
                System.ServiceModel.WSHttpBinding wsHttpBinding = ClientHelper.GetBufferedModeWSHttpBinding("WSHttpBinding", System.ServiceModel.SecurityMode.None);
                wsHttpBinding.ReliableSession.Enabled = true;
                wsHttpBinding.ReliableSession.Ordered = ordered;
                System.ServiceModel.Channels.CustomBinding customBinding = new(wsHttpBinding);
                var rsbe = customBinding.Elements.Find<System.ServiceModel.Channels.ReliableSessionBindingElement>();
                rsbe.ReliableMessagingVersion = clientRmVersion;
                var factory = new System.ServiceModel.ChannelFactory<ClientContract.IEchoService>(customBinding,
                    new System.ServiceModel.EndpointAddress(startupFilter.GetServiceUri(host)));
                ClientContract.IEchoService channel = factory.CreateChannel();
                (channel as System.ServiceModel.IClientChannel).Open();
                for (int i = 0; i < 20; i++)
                {
                    string testString = $"Message {i}: {new string((char)('A' + (i % 26)), 100)}";
                    string result = channel.EchoString(testString);
                    Assert.Equal(testString, result);
                }
                (channel as System.ServiceModel.IClientChannel).Close();
                factory.Close();
            }
        }

        [Fact]
        public void WSHttpBindingLargeMessage()
        {
            string testString = new('x', 64000);
            var startupFilter = new RSDefaultStartup();
            IWebHost host = ServiceHelper.CreateWebHostBuilder(startupFilter, _output).Build();
            using (host)
            {
                host.Start();
                System.ServiceModel.WSHttpBinding wsHttpBinding = ClientHelper.GetBufferedModeWSHttpBinding("WSHttpBinding", System.ServiceModel.SecurityMode.None);
                wsHttpBinding.ReliableSession.Enabled = true;
                var factory = new System.ServiceModel.ChannelFactory<ClientContract.IEchoService>(wsHttpBinding,
                    new System.ServiceModel.EndpointAddress(startupFilter.GetServiceUri(host)));
                ClientContract.IEchoService channel = factory.CreateChannel();
                (channel as System.ServiceModel.IClientChannel).Open();
                string result = channel.EchoString(testString);
                Assert.Equal(testString, result);
                (channel as System.ServiceModel.IClientChannel).Close();
                factory.Close();
            }
        }

        [Fact]
        public void WSHttpBindingConcurrentSessions()
        {
            var startupFilter = new RSDefaultStartup();
            IWebHost host = ServiceHelper.CreateWebHostBuilder(startupFilter, _output).Build();
            using (host)
            {
                host.Start();
                const int sessionCount = 3;
                var factories = new System.ServiceModel.ChannelFactory<ClientContract.IEchoService>[sessionCount];
                var channels = new ClientContract.IEchoService[sessionCount];
                try
                {
                    for (int i = 0; i < sessionCount; i++)
                    {
                        System.ServiceModel.WSHttpBinding wsHttpBinding = ClientHelper.GetBufferedModeWSHttpBinding("WSHttpBinding", System.ServiceModel.SecurityMode.None);
                        wsHttpBinding.ReliableSession.Enabled = true;
                        factories[i] = new System.ServiceModel.ChannelFactory<ClientContract.IEchoService>(wsHttpBinding,
                            new System.ServiceModel.EndpointAddress(startupFilter.GetServiceUri(host)));
                        channels[i] = factories[i].CreateChannel();
                        (channels[i] as System.ServiceModel.IClientChannel).Open();
                    }

                    for (int i = 0; i < sessionCount; i++)
                    {
                        string testString = $"Session {i} message";
                        string result = channels[i].EchoString(testString);
                        Assert.Equal(testString, result);
                    }
                }
                finally
                {
                    for (int i = 0; i < sessionCount; i++)
                    {
                        ServiceHelper.CloseServiceModelObjects(
                            (System.ServiceModel.ICommunicationObject)channels[i], factories[i]);
                    }
                }
            }
        }

        [Fact]
        public void WSHttpBindingAbortSession()
        {
            var startupFilter = new RSDefaultStartup();
            IWebHost host = ServiceHelper.CreateWebHostBuilder(startupFilter, _output).Build();
            using (host)
            {
                host.Start();
                System.ServiceModel.WSHttpBinding wsHttpBinding = ClientHelper.GetBufferedModeWSHttpBinding("WSHttpBinding", System.ServiceModel.SecurityMode.None);
                wsHttpBinding.ReliableSession.Enabled = true;
                var factory = new System.ServiceModel.ChannelFactory<ClientContract.IEchoService>(wsHttpBinding,
                    new System.ServiceModel.EndpointAddress(startupFilter.GetServiceUri(host)));
                ClientContract.IEchoService channel = factory.CreateChannel();
                (channel as System.ServiceModel.IClientChannel).Open();
                string result = channel.EchoString("test");
                Assert.Equal("test", result);
                // Abort instead of graceful close
                (channel as System.ServiceModel.IClientChannel).Abort();
                factory.Abort();

                // Verify new session works after abort
                factory = new System.ServiceModel.ChannelFactory<ClientContract.IEchoService>(wsHttpBinding,
                    new System.ServiceModel.EndpointAddress(startupFilter.GetServiceUri(host)));
                channel = factory.CreateChannel();
                (channel as System.ServiceModel.IClientChannel).Open();
                result = channel.EchoString("after abort");
                Assert.Equal("after abort", result);
                (channel as System.ServiceModel.IClientChannel).Close();
                factory.Close();
            }
        }

        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        [InlineData(2)]
        public void WS2007HttpBindingReliableSessions(int constructor)
        {
            var startupFilter = new WS2007RSStartup(constructor);
            IWebHost host = ServiceHelper.CreateWebHostBuilder(startupFilter, _output).Build();
            using (host)
            {
                host.Start();
                System.ServiceModel.WSHttpBinding wsHttpBinding = ClientHelper.GetBufferedModeWSHttpBinding("WS2007HttpBinding", System.ServiceModel.SecurityMode.None);
                wsHttpBinding.ReliableSession.Enabled = true;
                wsHttpBinding.OpenTimeout = TimeSpan.FromSeconds(10);
                System.ServiceModel.Channels.Binding clientBinding = wsHttpBinding;
#if !NETFRAMEWORK
                // Modern WCF clients default to February 2005 even for WS2007HttpBinding.
                System.ServiceModel.Channels.CustomBinding customBinding = new System.ServiceModel.Channels.CustomBinding(wsHttpBinding);
                customBinding.Elements.Find<System.ServiceModel.Channels.ReliableSessionBindingElement>().ReliableMessagingVersion =
                    System.ServiceModel.ReliableMessagingVersion.WSReliableMessaging11;
                clientBinding = customBinding;
#endif
                var factory = new System.ServiceModel.ChannelFactory<ClientContract.IEchoService>(clientBinding,
                    new System.ServiceModel.EndpointAddress(startupFilter.GetServiceUri(host)));
                ClientContract.IEchoService channel = factory.CreateChannel();
                (channel as System.ServiceModel.IClientChannel).Open();
                string result = channel.EchoString("WS2007 RS test");
                Assert.Equal("WS2007 RS test", result);
                (channel as System.ServiceModel.IClientChannel).Close();
                factory.Close();
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void ReliableMessageCredentialsRequireSecureConversation(bool ws2007)
        {
            WSHttpBinding binding = ws2007
                ? new WS2007HttpBinding(SecurityMode.TransportWithMessageCredential, true)
                : new WSHttpBinding(SecurityMode.TransportWithMessageCredential, true);
            binding.Security.Message.ClientCredentialType = MessageCredentialType.UserName;
            binding.Security.Message.EstablishSecurityContext = false;

            Assert.Throws<InvalidOperationException>(() => binding.CreateBindingElements());

            binding.ReliableSession.Enabled = false;
            Assert.NotNull(binding.CreateBindingElements().Find<Channels.SecurityBindingElement>());
        }

        [Fact]
        public void ReliableSessionOverHttps()
        {
            using (IWebHost host = ServiceHelper.CreateHttpsWebHostBuilder<HttpsReliableStartup>(_output).Build())
            {
                host.Start();
                System.ServiceModel.WSHttpBinding binding = new System.ServiceModel.WSHttpBinding(System.ServiceModel.SecurityMode.Transport, true);
                binding.Security.Transport.ClientCredentialType = System.ServiceModel.HttpClientCredentialType.None;
                System.ServiceModel.Channels.Binding clientBinding = binding;
#if NETFRAMEWORK
                // Desktop WSHttpBinding forbids this combination; its custom binding supports it.
                binding.ReliableSession.Enabled = false;
                System.ServiceModel.Channels.CustomBinding customBinding = new System.ServiceModel.Channels.CustomBinding(binding);
                customBinding.Elements.Insert(0, new System.ServiceModel.Channels.ReliableSessionBindingElement());
                clientBinding = customBinding;
#endif
                System.ServiceModel.ChannelFactory<ClientContract.IEchoService> factory = new System.ServiceModel.ChannelFactory<ClientContract.IEchoService>(
                    clientBinding, new System.ServiceModel.EndpointAddress($"https://localhost:{host.GetHttpsPort()}/reliable.svc"));
                factory.Credentials.ServiceCertificate.SslCertificateAuthentication = new System.ServiceModel.Security.X509ServiceCertificateAuthentication
                {
                    CertificateValidationMode = System.ServiceModel.Security.X509CertificateValidationMode.None
                };
                ClientContract.IEchoService channel = factory.CreateChannel();
                try
                {
                    Assert.Equal("secured", channel.EchoString("secured"));
                    ((System.ServiceModel.IClientChannel)channel).Close();
                    factory.Close();
                }
                finally
                {
                    ((System.ServiceModel.IClientChannel)channel).Abort();
                    factory.Abort();
                }
            }
        }

        internal sealed class HttpsReliableStartup
        {
            public void ConfigureServices(IServiceCollection services) => services.AddServiceModelServices();
            public void Configure(IApplicationBuilder app) => app.UseServiceModel(services =>
            {
                services.AddService<Services.EchoService>();
                WSHttpBinding binding = new WSHttpBinding(SecurityMode.Transport, true);
                binding.Security.Transport.ClientCredentialType = HttpClientCredentialType.None;
                services.AddServiceEndpoint<Services.EchoService, ServiceContract.IEchoService>(binding, "/reliable.svc");
            });
        }

        internal class RSStartup : IStartupFilter
        {
            private ReliableMessagingVersion _rmVersion;
            private bool _ordered;
            private const string ServicePath = "/wsHttpReliableSessions.svc";

            public RSStartup(ReliableMessagingVersion rmVersion, bool ordered)
            {
                _rmVersion = rmVersion;
                _ordered = ordered;
            }

            public Action<IApplicationBuilder> Configure(Action<IApplicationBuilder> next)
            {
                return builder =>
                {
                    builder.UseServiceModel(serviceBuilder =>
                    {
                        serviceBuilder.AddService<Services.EchoService>();
                        var binding = new WSHttpBinding(SecurityMode.None, true);
                        binding.ReliableSession.Ordered = _ordered;
                        var customBinding = new Channels.CustomBinding(binding);
                        var reliableSessionBindingElement = customBinding.Elements.Find<Channels.ReliableSessionBindingElement>();
                        reliableSessionBindingElement.ReliableMessagingVersion = _rmVersion;
                        serviceBuilder.AddServiceEndpoint<Services.EchoService, ServiceContract.IEchoService>(customBinding, ServicePath);
                    });
                    next(builder);
                };
            }

            public Uri GetServiceUri(IWebHost webHost)
            {
                return new Uri($"http://localhost:{webHost.GetHttpPort()}{ServicePath}");
            }
        }

        internal class RSDefaultStartup : IStartupFilter
        {
            private const string ServicePath = "/wsHttpReliableSessionsDefault.svc";

            public Action<IApplicationBuilder> Configure(Action<IApplicationBuilder> next)
            {
                return builder =>
                {
                    builder.UseServiceModel(serviceBuilder =>
                    {
                        serviceBuilder.AddService<Services.EchoService>();
                        var binding = new WSHttpBinding(SecurityMode.None, true);
                        serviceBuilder.AddServiceEndpoint<Services.EchoService, ServiceContract.IEchoService>(binding, ServicePath);
                    });
                    next(builder);
                };
            }

            public Uri GetServiceUri(IWebHost webHost)
            {
                return new Uri($"http://localhost:{webHost.GetHttpPort()}{ServicePath}");
            }
        }

        internal class WS2007RSStartup : IStartupFilter
        {
            private const string ServicePath = "/ws2007HttpReliableSessions.svc";
            private readonly int _constructor;

            public WS2007RSStartup(int constructor)
            {
                _constructor = constructor;
            }

            public Action<IApplicationBuilder> Configure(Action<IApplicationBuilder> next)
            {
                return builder =>
                {
                    builder.UseServiceModel(serviceBuilder =>
                    {
                        serviceBuilder.AddService<Services.EchoService>();
                        WS2007HttpBinding binding = _constructor switch
                        {
                            0 => new WS2007HttpBinding(),
                            1 => new WS2007HttpBinding(SecurityMode.None),
                            _ => new WS2007HttpBinding(SecurityMode.None, true)
                        };
                        binding.Security.Mode = SecurityMode.None;
                        binding.ReliableSession.Enabled = true;
                        serviceBuilder.AddServiceEndpoint<Services.EchoService, ServiceContract.IEchoService>(binding, ServicePath);
                    });
                    next(builder);
                };
            }

            public Uri GetServiceUri(IWebHost webHost)
            {
                return new Uri($"http://localhost:{webHost.GetHttpPort()}{ServicePath}");
            }
        }

        public static IEnumerable<object[]> GetTestVariations()
        {
            yield return new object[] { ReliableMessagingVersion.WSReliableMessaging11, System.ServiceModel.ReliableMessagingVersion.WSReliableMessaging11, true };
            yield return new object[] { ReliableMessagingVersion.WSReliableMessaging11, System.ServiceModel.ReliableMessagingVersion.WSReliableMessaging11, false };
            yield return new object[] { ReliableMessagingVersion.WSReliableMessagingFebruary2005, System.ServiceModel.ReliableMessagingVersion.WSReliableMessagingFebruary2005, true };
            yield return new object[] { ReliableMessagingVersion.WSReliableMessagingFebruary2005, System.ServiceModel.ReliableMessagingVersion.WSReliableMessagingFebruary2005, false };
        }
    }
}
