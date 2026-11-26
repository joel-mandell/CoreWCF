// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using CoreWCF.Configuration;
using Helpers;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace CoreWCF.Http.Tests
{
    public class ReliableSessionsRecoveryTests
    {
        private readonly ITestOutputHelper _output;

        public ReliableSessionsRecoveryTests(ITestOutputHelper output) => _output = output;

        [NetCoreOnlyFact]
        public void LostHttpReplyIsRecoveredWithoutRepeatingOperation()
        {
            RunLostReplyTest(false);
            RunLostReplyTest(true);
        }

        [Theory]
        [InlineData(false, false)]
        [InlineData(false, true)]
        [InlineData(true, false)]
        [InlineData(true, true)]
        public void OneWayOnlyContractUsesReliableHttpSession(bool wsrm11, bool abort)
        {
            SessionState state = new SessionState();
            using (IWebHost host = BuildHost(new SessionStartup(wsrm11, oneWay: true), state))
            {
                host.Start();
                System.ServiceModel.ChannelFactory<IOneWaySessionService> factory = new System.ServiceModel.ChannelFactory<IOneWaySessionService>(
                    CreateClientBinding(wsrm11), new System.ServiceModel.EndpointAddress($"http://localhost:{host.GetHttpPort()}/reliableRecovery.svc"));
                IOneWaySessionService channel = factory.CreateChannel();
                try
                {
                    channel.Notify();
                    Assert.True(state.Invoked.Wait(TimeSpan.FromSeconds(5)));
                    Assert.False(state.ServiceDisposed.IsSet);
                    if (abort)
                    {
                        ((System.ServiceModel.IClientChannel)channel).Abort();
                    }
                    else
                    {
                        ((System.ServiceModel.IClientChannel)channel).Close();
                    }
                    factory.Close();
                    Assert.Equal(1, state.Count);
                    Assert.True(state.ServiceDisposed.Wait(TimeSpan.FromSeconds(5)), "The closed session retained its service instance.");
                }
                finally
                {
                    ((System.ServiceModel.IClientChannel)channel).Abort();
                    factory.Abort();
                }
            }
        }

        private void RunLostReplyTest(bool wsrm11)
        {
            SessionState state = new SessionState();
            SessionStartup startup = new SessionStartup(wsrm11);
            using (IWebHost host = BuildHost(startup, state))
            {
                host.Start();
                System.ServiceModel.ChannelFactory<ISessionService> factory = CreateFactory(host, wsrm11);
                LoseReplyBehavior behavior = new LoseReplyBehavior();
                factory.Endpoint.EndpointBehaviors.Add(behavior);
                ISessionService channel = factory.CreateChannel();
                try
                {
                    Assert.Equal(1, channel.Increment());
                    Assert.Equal(2, channel.Increment());
                    Assert.Equal(1, behavior.DroppedCount);
                    Assert.Equal(2, state.Count);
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

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task GracefulCloseDeliversAcceptedOneWayMessages(bool wsrm11)
        {
            SessionState state = new SessionState { BlockOperations = true };
            using (IWebHost host = BuildHost(new SessionStartup(wsrm11, oneWay: true), state))
            {
                host.Start();
                System.ServiceModel.ChannelFactory<IOneWaySessionService> factory = new System.ServiceModel.ChannelFactory<IOneWaySessionService>(
                    CreateClientBinding(wsrm11), new System.ServiceModel.EndpointAddress($"http://localhost:{host.GetHttpPort()}/reliableRecovery.svc"));
                IOneWaySessionService channel = factory.CreateChannel();
                try
                {
                    channel.Notify();
                    Assert.True(state.Invoked.Wait(TimeSpan.FromSeconds(5)));
                    channel.Notify();
                    Task close = Task.Run(() => ((System.ServiceModel.IClientChannel)channel).Close(), TestContext.Current.CancellationToken);
                    await Task.WhenAny(close, Task.Delay(TimeSpan.FromMilliseconds(500), TestContext.Current.CancellationToken));
                    state.ReleaseOperations.Set();
                    await close;
                    Assert.True(state.CompletedTwo.Wait(TimeSpan.FromSeconds(5)), "Graceful close lost an accepted notification.");
                    Assert.Equal(2, state.Count);
                    factory.Close();
                }
                finally
                {
                    state.ReleaseOperations.Set();
                    ((System.ServiceModel.IClientChannel)channel).Abort();
                    factory.Abort();
                }
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task SessionScopeIsDisposedOnHostShutdown(bool wsrm11)
        {
            SessionState state = new SessionState();
            using (IWebHost host = BuildHost(new SessionStartup(wsrm11), state))
            {
                host.Start();
                System.ServiceModel.ChannelFactory<ISessionService> factory = CreateFactory(host, wsrm11);
                ISessionService channel = factory.CreateChannel();
                try
                {
                    Assert.Equal(1, channel.Increment());
                    Assert.Equal(0, state.ProbesDisposed);
                    await host.StopAsync(TestContext.Current.CancellationToken);
                    Assert.Equal(1, state.ProbesDisposed);
                    Assert.True(state.ServiceDisposed.Wait(TimeSpan.FromSeconds(5)), "Host shutdown retained its service instance.");
                }
                finally
                {
                    ((System.ServiceModel.IClientChannel)channel).Abort();
                    factory.Abort();
                }
            }
        }

        [Fact]
        public async Task DispatchInfrastructureFailureReleasesSessionWithoutWaitingForInactivity()
        {
            SessionState state = new SessionState();
            using (IWebHost host = BuildHost(new SessionStartup(false, true, state), state))
            {
                host.Start();
                System.ServiceModel.ChannelFactory<ISessionService> factory = CreateFactory(host, false);
                ISessionService channel = factory.CreateChannel();
                Task<Exception> request = Task.Run(() => Record.Exception(() => channel.Increment()), TestContext.Current.CancellationToken);
                try
                {
                    Assert.True(state.DispatchAttempted.Wait(TimeSpan.FromSeconds(5)));
                    Assert.True(state.Disposed.Wait(TimeSpan.FromSeconds(2)), "A failed dispatch retained the reliable session until inactivity expiry.");
                    Assert.Equal(1, state.ProbesDisposed);
                }
                finally
                {
                    ((System.ServiceModel.IClientChannel)channel).Abort();
                    factory.Abort();
                    Assert.NotNull(await request);
                }
            }
        }

        [Theory]
        [InlineData(false, false)]
        [InlineData(false, true)]
        [InlineData(true, false)]
        [InlineData(true, true)]
        public void SessionScopeIsDisposedAfterCloseOrInactivity(bool wsrm11, bool abort)
        {
            SessionState state = new SessionState();
            SessionStartup startup = new SessionStartup(wsrm11);
            using (IWebHost host = BuildHost(startup, state))
            {
                host.Start();
                System.ServiceModel.ChannelFactory<ISessionService> factory = CreateFactory(host, wsrm11);
                ISessionService channel = factory.CreateChannel();
                try
                {
                    Assert.Equal(1, channel.Increment());
                    Assert.Equal(1, state.ProbesCreated);
                    Assert.False(state.ServiceDisposed.IsSet);
                    if (abort)
                    {
                        ((System.ServiceModel.IClientChannel)channel).Abort();
                    }
                    else
                    {
                        ((System.ServiceModel.IClientChannel)channel).Close();
                    }
                    Assert.True(state.Disposed.Wait(TimeSpan.FromSeconds(8)), "The reliable session retained its scoped services.");
                    Assert.Equal(1, state.ProbesDisposed);
                    Assert.True(state.ServiceDisposed.Wait(TimeSpan.FromSeconds(5)), "The terminated session retained its service instance.");
                    using (System.ServiceModel.ChannelFactory<ISessionService> replacementFactory = CreateFactory(host, wsrm11))
                    {
                        ISessionService replacement = replacementFactory.CreateChannel();
                        try
                        {
                            Assert.Equal(2, replacement.Increment());
                            ((System.ServiceModel.IClientChannel)replacement).Close();
                        }
                        finally
                        {
                            ((System.ServiceModel.IClientChannel)replacement).Abort();
                        }
                    }
                }
                finally
                {
                    ((System.ServiceModel.IClientChannel)channel).Abort();
                    factory.Abort();
                }
            }
        }

        private IWebHost BuildHost(SessionStartup startup, SessionState state) =>
            ServiceHelper.CreateWebHostBuilder(startup, _output)
                .ConfigureServices(services => services.AddSingleton(state).AddScoped<SessionProbe>().AddScoped<SessionService>()).Build();

        private static System.ServiceModel.ChannelFactory<ISessionService> CreateFactory(IWebHost host, bool wsrm11) =>
            new System.ServiceModel.ChannelFactory<ISessionService>(
                CreateClientBinding(wsrm11), new System.ServiceModel.EndpointAddress($"http://localhost:{host.GetHttpPort()}/reliableRecovery.svc"));

        private static System.ServiceModel.Channels.CustomBinding CreateClientBinding(bool wsrm11)
        {
            System.ServiceModel.WSHttpBinding ws = new System.ServiceModel.WSHttpBinding(System.ServiceModel.SecurityMode.None, true);
            System.ServiceModel.Channels.CustomBinding binding = new System.ServiceModel.Channels.CustomBinding(ws)
            {
                OpenTimeout = TimeSpan.FromSeconds(10),
                SendTimeout = TimeSpan.FromSeconds(15),
                CloseTimeout = TimeSpan.FromSeconds(10)
            };
            binding.Elements.Find<System.ServiceModel.Channels.ReliableSessionBindingElement>().ReliableMessagingVersion = wsrm11
                ? System.ServiceModel.ReliableMessagingVersion.WSReliableMessaging11
                : System.ServiceModel.ReliableMessagingVersion.WSReliableMessagingFebruary2005;
            return binding;
        }

        [ServiceContract]
        [System.ServiceModel.ServiceContract]
        public interface ISessionService
        {
            [OperationContract]
            [System.ServiceModel.OperationContract]
            int Increment();
        }

        [ServiceContract]
        [System.ServiceModel.ServiceContract]
        public interface IOneWaySessionService
        {
            [OperationContract(IsOneWay = true)]
            [System.ServiceModel.OperationContract(IsOneWay = true)]
            void Notify();
        }

        internal sealed class SessionState
        {
            public int Count;
            public int ProbesCreated;
            public int ProbesDisposed;
            public bool BlockOperations;
            public ManualResetEventSlim ServiceDisposed { get; } = new ManualResetEventSlim();
            public ManualResetEventSlim ReleaseOperations { get; } = new ManualResetEventSlim();
            public ManualResetEventSlim CompletedTwo { get; } = new ManualResetEventSlim();
            public ManualResetEventSlim Disposed { get; } = new ManualResetEventSlim();
            public ManualResetEventSlim DispatchAttempted { get; } = new ManualResetEventSlim();
            public ManualResetEventSlim Invoked { get; } = new ManualResetEventSlim();
        }

        internal sealed class SessionProbe : IDisposable
        {
            private readonly SessionState _state;
            public SessionProbe(SessionState state)
            {
                _state = state;
                Interlocked.Increment(ref state.ProbesCreated);
            }
            public int Increment()
            {
                int count = Interlocked.Increment(ref _state.Count);
                _state.Invoked.Set();
                if (_state.BlockOperations && !_state.ReleaseOperations.Wait(TimeSpan.FromSeconds(15)))
                {
                    throw new TimeoutException("The test did not release notification dispatch.");
                }
                if (count == 2)
                {
                    _state.CompletedTwo.Set();
                }
                return count;
            }
            public void Dispose()
            {
                Interlocked.Increment(ref _state.ProbesDisposed);
                _state.Disposed.Set();
            }
        }

        internal sealed class SessionService : ISessionService, IOneWaySessionService, IDisposable
        {
            private readonly SessionState _state;
            public SessionService(SessionState state) => _state = state;
            public void Dispose() => _state.ServiceDisposed.Set();
            public int Increment() => OperationContext.Current.GetCallbackChannel<IContextChannel>().GetProperty<SessionProbe>().Increment();
            public void Notify() => Increment();
        }

        private sealed class SessionStartup : IStartupFilter
        {
            private readonly bool _wsrm11;
            private readonly bool _failDispatch;
            private readonly SessionState _state;
            private readonly bool _oneWay;
            public SessionStartup(bool wsrm11, bool failDispatch = false, SessionState state = null, bool oneWay = false)
            {
                _wsrm11 = wsrm11;
                _failDispatch = failDispatch;
                _state = state;
                _oneWay = oneWay;
            }
            public Action<IApplicationBuilder> Configure(Action<IApplicationBuilder> next) => builder =>
            {
                builder.UseServiceModel(services =>
                {
                    services.AddService<SessionService>();
                    Channels.CustomBinding binding = new Channels.CustomBinding(new WSHttpBinding(SecurityMode.None, true));
                    Channels.ReliableSessionBindingElement reliability = binding.Elements.Find<Channels.ReliableSessionBindingElement>();
                    reliability.InactivityTimeout = TimeSpan.FromSeconds(_failDispatch ? 30 : 2);
                    reliability.MaxPendingChannels = 1;
                    reliability.ReliableMessagingVersion = _wsrm11
                        ? ReliableMessagingVersion.WSReliableMessaging11
                        : ReliableMessagingVersion.WSReliableMessagingFebruary2005;
                    if (_failDispatch)
                    {
                        binding.Elements.Insert(0, new FailingDispatchBindingElement(_state));
                    }
                    if (_oneWay)
                    {
                        services.AddServiceEndpoint<SessionService, IOneWaySessionService>(binding, "/reliableRecovery.svc");
                    }
                    else
                    {
                        services.AddServiceEndpoint<SessionService, ISessionService>(binding, "/reliableRecovery.svc");
                    }
                });
                next(builder);
            };
        }

        private sealed class FailingDispatchBindingElement : Channels.BindingElement
        {
            private readonly SessionState _state;
            public FailingDispatchBindingElement(SessionState state) => _state = state;
            public override Channels.BindingElement Clone() => new FailingDispatchBindingElement(_state);
            public override T GetProperty<T>(Channels.BindingContext context) => context.GetInnerProperty<T>();
            public override bool CanBuildServiceDispatcher<TChannel>(Channels.BindingContext context) => context.CanBuildNextServiceDispatcher<TChannel>();
            public override IServiceDispatcher BuildServiceDispatcher<TChannel>(Channels.BindingContext context, IServiceDispatcher innerDispatcher) =>
                context.BuildNextServiceDispatcher<TChannel>(new FailingServiceDispatcher(innerDispatcher, _state));
        }

        private sealed class FailingServiceDispatcher : IServiceDispatcher
        {
            private readonly IServiceDispatcher _inner;
            private readonly SessionState _state;
            public FailingServiceDispatcher(IServiceDispatcher inner, SessionState state)
            {
                _inner = inner;
                _state = state;
            }
            public Uri BaseAddress => _inner.BaseAddress;
            public Channels.Binding Binding => _inner.Binding;
            public ServiceHostBase Host => _inner.Host;
            public IList<Type> SupportedChannelTypes => _inner.SupportedChannelTypes;
            public Task<IServiceChannelDispatcher> CreateServiceChannelDispatcherAsync(Channels.IChannel channel)
            {
                Assert.NotNull(channel.GetProperty<SessionProbe>());
                _state.DispatchAttempted.Set();
                throw new InvalidOperationException("Dispatch infrastructure failed.");
            }
        }

        private sealed class LoseReplyBehavior : System.ServiceModel.Description.IEndpointBehavior
        {
            private int _droppedCount;
            public int DroppedCount => Volatile.Read(ref _droppedCount);
            public void AddBindingParameters(System.ServiceModel.Description.ServiceEndpoint endpoint,
                System.ServiceModel.Channels.BindingParameterCollection parameters) =>
                parameters.Add(new Func<HttpClientHandler, HttpMessageHandler>(inner => new LoseReplyHandler(inner, this)));
            public void ApplyClientBehavior(System.ServiceModel.Description.ServiceEndpoint endpoint,
                System.ServiceModel.Dispatcher.ClientRuntime runtime)
            { }
            public void ApplyDispatchBehavior(System.ServiceModel.Description.ServiceEndpoint endpoint,
                System.ServiceModel.Dispatcher.EndpointDispatcher dispatcher)
            { }
            public void Validate(System.ServiceModel.Description.ServiceEndpoint endpoint) { }

            private sealed class LoseReplyHandler : DelegatingHandler
            {
                private readonly LoseReplyBehavior _owner;
                public LoseReplyHandler(HttpMessageHandler inner, LoseReplyBehavior owner) : base(inner) => _owner = owner;
                protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
                {
                    HttpResponseMessage response = await base.SendAsync(request, token);
                    string body = await response.Content.ReadAsStringAsync();
                    if (body.Contains("IncrementResponse") && Interlocked.CompareExchange(ref _owner._droppedCount, 1, 0) == 0)
                    {
                        response.Dispose();
                        return new HttpResponseMessage(HttpStatusCode.Accepted)
                        {
                            RequestMessage = request,
                            Content = new ByteArrayContent(Array.Empty<byte>())
                        };
                    }
                    return response;
                }
            }
        }
    }
}
