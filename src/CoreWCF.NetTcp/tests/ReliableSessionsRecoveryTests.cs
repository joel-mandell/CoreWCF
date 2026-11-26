// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using CoreWCF.Configuration;
using Helpers;
using Helpers.Interceptor;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using ClientMessage = System.ServiceModel.Channels.Message;

namespace CoreWCF.NetTcp
{
    public class ReliableSessionsRecoveryTests
    {
        private readonly ITestOutputHelper _output;

        public ReliableSessionsRecoveryTests(ITestOutputHelper output) => _output = output;

        [Theory]
        [InlineData(TransferMode.Streamed)]
        [InlineData(TransferMode.StreamedRequest)]
        [InlineData(TransferMode.StreamedResponse)]
        public void ReliableNetTcpRejectsUnbufferedTransfer(TransferMode transferMode)
        {
            NetTcpBinding binding = new NetTcpBinding(SecurityMode.None, true) { TransferMode = transferMode };
            Assert.Throws<InvalidOperationException>(() => binding.CreateBindingElements());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task GracefulCloseReleasesSessionScopeAndQuota(bool wsrm11)
        {
            RecoveryState state = new RecoveryState();
            RecoveryStartup startup = new RecoveryStartup(wsrm11, true);
            using (IWebHost host = ServiceHelper.CreateWebHostBuilder(startup, _output)
                .ConfigureServices(services => services.AddSingleton(state).AddScoped<RecoveryService>()).Build())
            {
                host.Start();
                System.ServiceModel.ChannelFactory<IRecoveryService> factory = new System.ServiceModel.ChannelFactory<IRecoveryService>(
                    CreateClientBinding(wsrm11, true, null),
                    new System.ServiceModel.EndpointAddress(host.GetNetTcpAddressInUse() + RecoveryStartup.Path));
                try
                {
                    for (int index = 1; index <= 5; index++)
                    {
                        IRecoveryService channel = factory.CreateChannel();
                        try
                        {
                            Assert.Equal(index, channel.Increment());
                            ((System.ServiceModel.IClientChannel)channel).Close();
                            Assert.True(await state.ServiceDisposed.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken),
                                $"Closed session {index} retained its service scope.");
                        }
                        finally
                        {
                            ((System.ServiceModel.IClientChannel)channel).Abort();
                        }
                    }
                    factory.Close();
                }
                finally
                {
                    factory.Abort();
                }
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task GracefulCloseDeliversAcceptedOneWayMessages(bool wsrm11)
        {
            RecoveryState state = new RecoveryState { BlockNotifications = true };
            using (IWebHost host = ServiceHelper.CreateWebHostBuilder(new RecoveryStartup(wsrm11, true), _output)
                .ConfigureServices(services => services.AddSingleton(state).AddScoped<RecoveryService>()).Build())
            {
                host.Start();
                System.ServiceModel.ChannelFactory<IRecoveryService> factory = new System.ServiceModel.ChannelFactory<IRecoveryService>(
                    CreateClientBinding(wsrm11, true, null),
                    new System.ServiceModel.EndpointAddress(host.GetNetTcpAddressInUse() + RecoveryStartup.Path));
                IRecoveryService channel = factory.CreateChannel();
                try
                {
                    channel.Notify(1);
                    Assert.True(state.OperationEntered.Wait(TimeSpan.FromSeconds(5)));
                    channel.Notify(2);
                    Task close = Task.Run(() => ((System.ServiceModel.IClientChannel)channel).Close(), TestContext.Current.CancellationToken);
                    await Task.WhenAny(close, Task.Delay(TimeSpan.FromMilliseconds(500), TestContext.Current.CancellationToken));
                    state.ReleaseOperation.Set();
                    await close;
                    Assert.True(state.NotificationsReceived.Wait(TimeSpan.FromSeconds(5)), "Graceful close lost an accepted notification.");
                    Assert.Equal(new[] { 1, 2 }, state.Notifications);
                    factory.Close();
                }
                finally
                {
                    state.ReleaseOperation.Set();
                    ((System.ServiceModel.IClientChannel)channel).Abort();
                    ServiceHelper.CloseServiceModelObjects(factory);
                }
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ReliableSessionWithUserNameOverTls(bool stopHost)
        {
            using (IWebHost host = ServiceHelper.CreateWebHostBuilder<ReliableCredentialsStartup>(_output).Build())
            {
                host.Start();
                System.ServiceModel.NetTcpBinding binding = new System.ServiceModel.NetTcpBinding(System.ServiceModel.SecurityMode.TransportWithMessageCredential, true);
                binding.Security.Message.ClientCredentialType = System.ServiceModel.MessageCredentialType.UserName;
                binding.OpenTimeout = TimeSpan.FromSeconds(10);
                binding.SendTimeout = TimeSpan.FromSeconds(15);
                binding.CloseTimeout = TimeSpan.FromSeconds(10);
                UriBuilder address = new UriBuilder(host.GetNetTcpAddressInUse() + Tests.TransportWithMessageCredentialNetTCPTest.WindowsAuthRelativePath)
                {
                    Host = "localhost"
                };
                System.ServiceModel.ChannelFactory<ClientContract.ITestService> factory = new System.ServiceModel.ChannelFactory<ClientContract.ITestService>(
                    binding, new System.ServiceModel.EndpointAddress(address.Uri));
                factory.Credentials.UserName.UserName = "testuser@corewcf";
                factory.Credentials.UserName.Password = Guid.NewGuid().ToString();
                factory.Credentials.ServiceCertificate.SslCertificateAuthentication = new System.ServiceModel.Security.X509ServiceCertificateAuthentication
                {
                    CertificateValidationMode = System.ServiceModel.Security.X509CertificateValidationMode.None
                };
                ClientContract.ITestService channel = factory.CreateChannel();
                try
                {
                    Assert.Equal("secured", channel.EchoString("secured"));
                    Assert.Equal("same session", channel.EchoString("same session"));
                    if (stopHost)
                    {
                        await host.StopAsync(TestContext.Current.CancellationToken);
                    }
                    else
                    {
                        Stopwatch closeTime = Stopwatch.StartNew();
                        ((System.ServiceModel.IClientChannel)channel).Close();
                        factory.Close();
                        Assert.True(closeTime.Elapsed < TimeSpan.FromSeconds(5), $"Secured reliable close took {closeTime.Elapsed}.");
                    }
                }
                finally
                {
                    ((System.ServiceModel.IClientChannel)channel).Abort();
                    // Close the WCF fault-helper session before falling back to factory abort.
                    ServiceHelper.CloseServiceModelObjects(factory);
                }
            }
        }

        internal sealed class ReliableCredentialsStartup : Tests.TransportWithMessageCredentialNetTCPTest.StartUpPermissionBaseForTC
        {
            public override Channels.Binding ChangeBinding(NetTcpBinding binding)
            {
                binding.ReliableSession.Enabled = true;
                return binding;
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ReconnectedTransportPreservesSessionAndOutstandingReply(bool wsrm11)
        {
            RecoveryState state = new RecoveryState { BlockOperation = true };
            TransportProxy proxy = new TransportProxy();
            using (IWebHost host = ServiceHelper.CreateWebHostBuilder(new RecoveryStartup(wsrm11, true, proxy.Address + RecoveryStartup.Path), _output)
                .ConfigureServices(services => services.AddSingleton(state).AddScoped<RecoveryService>()).Build())
            {
                host.Start();
                proxy.Start(new Uri(host.GetNetTcpAddressInUse()));
                System.ServiceModel.ChannelFactory<IRecoveryService> factory = new System.ServiceModel.ChannelFactory<IRecoveryService>(
                    CreateClientBinding(wsrm11, true, null),
                    new System.ServiceModel.EndpointAddress(proxy.Address + RecoveryStartup.Path));
                IRecoveryService channel = factory.CreateChannel();
                try
                {
                    ((System.ServiceModel.IClientChannel)channel).Open();
                    Task<int> reply = Task.Run(() => channel.Increment(), TestContext.Current.CancellationToken);
                    Assert.True(state.OperationEntered.Wait(TimeSpan.FromSeconds(5)));
                    proxy.Disconnect();
                    Task notification = Task.Run(() => channel.Notify(99), TestContext.Current.CancellationToken);
                    Assert.True(proxy.Reconnected.Wait(TimeSpan.FromSeconds(10)), "The client did not establish a replacement transport.");
                    state.ReleaseOperation.Set();
                    Assert.Equal(1, await reply);
                    await notification;
                    Assert.Equal(1, state.Count);
                    Assert.Equal(2, channel.Increment());
                    for (int expected = 3; expected <= 4; expected++)
                    {
                        proxy.Disconnect();
                        Assert.Equal(expected, channel.Increment());
                    }
                    ((System.ServiceModel.IClientChannel)channel).Close();
                    factory.Close();
                }
                finally
                {
                    state.ReleaseOperation.Set();
                    ((System.ServiceModel.IClientChannel)channel).Abort();
                    factory.Abort();
                    await proxy.StopAsync();
                }
            }
        }

        [WindowsNetCoreOnlyTheory]
        [InlineData(false, false)]
        [InlineData(false, true)]
        [InlineData(true, false)]
        [InlineData(true, true)]
        public void LostReplyOrDuplicateRequestDoesNotRepeatOperation(bool wsrm11, bool loseReply)
        {
            RecoveryState state = new RecoveryState();
            RecoveryStartup startup = new RecoveryStartup(wsrm11, true);
            using (IWebHost host = ServiceHelper.CreateWebHostBuilder(startup, _output)
                .ConfigureServices(services => services.AddSingleton(state).AddScoped<RecoveryService>()).Build())
            using (RecoveryInterceptor interceptor = new RecoveryInterceptor(loseReply))
            {
                host.Start();
                System.ServiceModel.Channels.CustomBinding binding = CreateClientBinding(wsrm11, true, interceptor);
                System.ServiceModel.ChannelFactory<IRecoveryService> factory = new System.ServiceModel.ChannelFactory<IRecoveryService>(
                    binding, new System.ServiceModel.EndpointAddress(host.GetNetTcpAddressInUse() + RecoveryStartup.Path));
                IRecoveryService channel = factory.CreateChannel();
                try
                {
                    Assert.Equal(1, channel.Increment());
                    Assert.Equal(2, channel.Increment());
                    Assert.Equal(2, state.Count);
                    Assert.Equal(1, interceptor.InjectedCount);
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

        [WindowsNetCoreOnlyTheory]
        [InlineData(false, false)]
        [InlineData(false, true)]
        [InlineData(true, false)]
        [InlineData(true, true)]
        public void MissingMessageIsRecoveredAndOrderedWhenRequested(bool wsrm11, bool ordered)
        {
            RecoveryState state = new RecoveryState();
            RecoveryStartup startup = new RecoveryStartup(wsrm11, ordered);
            using (IWebHost host = ServiceHelper.CreateWebHostBuilder(startup, _output)
                .ConfigureServices(services => services.AddSingleton(state).AddScoped<RecoveryService>()).Build())
            using (RecoveryInterceptor interceptor = new RecoveryInterceptor(false) { DropFirstNotification = true })
            {
                host.Start();
                System.ServiceModel.Channels.CustomBinding binding = CreateClientBinding(wsrm11, ordered, interceptor);
                System.ServiceModel.ChannelFactory<IRecoveryService> factory = new System.ServiceModel.ChannelFactory<IRecoveryService>(
                    binding, new System.ServiceModel.EndpointAddress(host.GetNetTcpAddressInUse() + RecoveryStartup.Path));
                IRecoveryService channel = factory.CreateChannel();
                try
                {
                    Assert.Equal(1, channel.Increment());
                    channel.Notify(1);
                    channel.Notify(2);
                    Assert.True(state.NotificationsReceived.Wait(TimeSpan.FromSeconds(15)));
                    int[] delivered = state.Notifications.ToArray();
                    Assert.Equal(new[] { 1, 2 }, ordered ? delivered : delivered.OrderBy(value => value).ToArray());
                    Assert.Equal(1, interceptor.InjectedCount);
                    ((System.ServiceModel.IClientChannel)channel).Close();
                    factory.Close();
                    Assert.Equal(2, state.Notifications.Count);
                }
                finally
                {
                    ((System.ServiceModel.IClientChannel)channel).Abort();
                    factory.Abort();
                }
            }
        }

        private static System.ServiceModel.Channels.CustomBinding CreateClientBinding(
            bool wsrm11, bool ordered, IMessageInterceptor interceptor)
        {
            System.ServiceModel.NetTcpBinding netTcp = new System.ServiceModel.NetTcpBinding(System.ServiceModel.SecurityMode.None, true);
            netTcp.ReliableSession.Ordered = ordered;
            System.ServiceModel.Channels.CustomBinding binding = new System.ServiceModel.Channels.CustomBinding(netTcp)
            {
                OpenTimeout = TimeSpan.FromSeconds(10),
                SendTimeout = TimeSpan.FromSeconds(15),
                CloseTimeout = TimeSpan.FromSeconds(10)
            };
            binding.Elements.Find<System.ServiceModel.Channels.ReliableSessionBindingElement>().ReliableMessagingVersion = wsrm11
                ? System.ServiceModel.ReliableMessagingVersion.WSReliableMessaging11
                : System.ServiceModel.ReliableMessagingVersion.WSReliableMessagingFebruary2005;
            if (interceptor != null)
            {
                binding.Elements.Insert(binding.Elements.Count - 1, new InterceptingBindingElement(interceptor));
            }
            return binding;
        }

        private sealed class TransportProxy
        {
            private readonly TcpListener _listener = new TcpListener(IPAddress.Loopback, 0);
            private readonly ConcurrentBag<TcpClient> _clients = new ConcurrentBag<TcpClient>();
            private readonly List<Task> _connections = new List<Task>();
            private Task _acceptLoop;
            private TcpClient _currentClient;
            private volatile bool _stopping;

            public TransportProxy()
            {
                _listener.Start();
                Address = $"net.tcp://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";
            }

            public string Address { get; }
            public ManualResetEventSlim Reconnected { get; } = new ManualResetEventSlim();

            public void Start(Uri target) => _acceptLoop = AcceptAsync(target);

            public void Disconnect()
            {
                Reconnected.Reset();
                TcpClient client = Volatile.Read(ref _currentClient);
                client.Client.LingerState = new LingerOption(true, 0);
                client.Close();
            }

            public async Task StopAsync()
            {
                _stopping = true;
                _listener.Stop();
                foreach (TcpClient client in _clients)
                {
                    client.Close();
                }
                await _acceptLoop;
                await Task.WhenAll(_connections);
                Reconnected.Dispose();
            }

            private async Task AcceptAsync(Uri target)
            {
                try
                {
                    while (!_stopping)
                    {
                        TcpClient incoming = await _listener.AcceptTcpClientAsync();
                        TcpClient outgoing = new TcpClient();
                        _clients.Add(incoming);
                        _clients.Add(outgoing);
                        await outgoing.ConnectAsync(target.Host, target.Port);
                        if (Interlocked.Exchange(ref _currentClient, incoming) != null)
                        {
                            Reconnected.Set();
                        }
                        _connections.Add(Task.WhenAll(
                            CopyAsync(incoming.GetStream(), outgoing.GetStream()),
                            CopyAsync(outgoing.GetStream(), incoming.GetStream())));
                    }
                }
                catch (SocketException) when (_stopping) { }
                catch (ObjectDisposedException) when (_stopping) { }
            }

            private static async Task CopyAsync(NetworkStream source, NetworkStream target)
            {
                try
                {
                    await source.CopyToAsync(target);
                }
                catch (IOException) { }
                catch (ObjectDisposedException) { }
                finally
                {
                    target.Dispose();
                }
            }
        }

        private sealed class RecoveryInterceptor : IMessageInterceptor, IDisposable
        {
            private readonly bool _loseReply;
            private System.ServiceModel.Channels.MessageBuffer _firstRequest;
            private int _requests;
            private int _notifications;
            private int _injectedCount;

            public RecoveryInterceptor(bool loseReply) => _loseReply = loseReply;
            public bool DropFirstNotification { get; set; }
            public int InjectedCount => Volatile.Read(ref _injectedCount);

            public InterceptDecision OnOutbound(ClientMessage message)
            {
                if (DropFirstNotification && message.Headers.Action.EndsWith("/Notify", StringComparison.Ordinal)
                    && Interlocked.Increment(ref _notifications) == 1)
                {
                    Interlocked.Increment(ref _injectedCount);
                    return InterceptDecision.Drop;
                }
                if (!_loseReply && !DropFirstNotification && message.Headers.Action.EndsWith("/Increment", StringComparison.Ordinal))
                {
                    int request = Interlocked.Increment(ref _requests);
                    if (request == 1)
                    {
                        _firstRequest = message.CreateBufferedCopy(65536);
                    }
                    else if (request == 2)
                    {
                        Interlocked.Increment(ref _injectedCount);
                        return InterceptDecision.Replace(_firstRequest.CreateMessage());
                    }
                }
                return InterceptDecision.PassThrough;
            }

            public InterceptDecision OnInbound(ClientMessage message)
            {
                if (_loseReply && message.Headers.Action.EndsWith("/IncrementResponse", StringComparison.Ordinal)
                    && Interlocked.CompareExchange(ref _injectedCount, 1, 0) == 0)
                {
                    return InterceptDecision.Drop;
                }
                return InterceptDecision.PassThrough;
            }

            public void Dispose() => _firstRequest?.Close();
        }

        internal sealed class RecoveryState
        {
            public int Count;
            public bool BlockOperation;
            public bool BlockNotifications;
            public SemaphoreSlim ServiceDisposed { get; } = new SemaphoreSlim(0);
            public ManualResetEventSlim OperationEntered { get; } = new ManualResetEventSlim();
            public ManualResetEventSlim ReleaseOperation { get; } = new ManualResetEventSlim();
            public List<int> Notifications { get; } = new List<int>();
            public ManualResetEventSlim NotificationsReceived { get; } = new ManualResetEventSlim();
        }

        [ServiceContract]
        [System.ServiceModel.ServiceContract]
        public interface IRecoveryService
        {
            [OperationContract]
            [System.ServiceModel.OperationContract]
            int Increment();

            [OperationContract(IsOneWay = true)]
            [System.ServiceModel.OperationContract(IsOneWay = true)]
            void Notify(int value);
        }

        [ServiceBehavior(InstanceContextMode = InstanceContextMode.PerSession)]
        internal sealed class RecoveryService : IRecoveryService, IDisposable
        {
            private readonly RecoveryState _state;
            public RecoveryService(RecoveryState state) => _state = state;
            public void Dispose() => _state.ServiceDisposed.Release();
            public int Increment()
            {
                int count = Interlocked.Increment(ref _state.Count);
                _state.OperationEntered.Set();
                if (_state.BlockOperation && !_state.ReleaseOperation.Wait(TimeSpan.FromSeconds(15)))
                {
                    throw new TimeoutException("The test did not release the operation.");
                }
                return count;
            }

            public void Notify(int value)
            {
                if (_state.BlockNotifications)
                {
                    _state.OperationEntered.Set();
                    if (!_state.ReleaseOperation.Wait(TimeSpan.FromSeconds(15)))
                    {
                        throw new TimeoutException("The test did not release notification dispatch.");
                    }
                }
                lock (_state.Notifications)
                {
                    _state.Notifications.Add(value);
                    if (_state.Notifications.Count == 2)
                    {
                        _state.NotificationsReceived.Set();
                    }
                }
            }
        }

        private sealed class RecoveryStartup : IStartupFilter
        {
            internal const string Path = "/reliableRecovery.svc";
            private readonly bool _wsrm11;
            private readonly bool _ordered;
            private readonly string _address;

            public RecoveryStartup(bool wsrm11, bool ordered, string address = null)
            {
                _wsrm11 = wsrm11;
                _ordered = ordered;
                _address = address;
            }

            public Action<IApplicationBuilder> Configure(Action<IApplicationBuilder> next) => builder =>
            {
                builder.UseServiceModel(services =>
                {
                    services.AddService<RecoveryService>();
                    Channels.CustomBinding binding = new Channels.CustomBinding(new NetTcpBinding(SecurityMode.None, true));
                    Channels.ReliableSessionBindingElement reliability = binding.Elements.Find<Channels.ReliableSessionBindingElement>();
                    reliability.Ordered = _ordered;
                    reliability.MaxPendingChannels = 1;
                    reliability.ReliableMessagingVersion = _wsrm11
                        ? ReliableMessagingVersion.WSReliableMessaging11
                        : ReliableMessagingVersion.WSReliableMessagingFebruary2005;
                    services.AddServiceEndpoint<RecoveryService, IRecoveryService>(binding, _address ?? Path);
                });
                next(builder);
            };
        }
    }
}
