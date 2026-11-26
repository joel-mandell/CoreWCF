// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using CoreWCF.Channels;
using Xunit;

namespace CoreWCF.Primitives.Tests
{
    public class ReliableSessionGuardTests
    {
        [Fact]
        public async Task TransportEofDoesNotWaitForReplacementReceiveWhileHoldingProtocolGate()
        {
            Type channelType = typeof(ReliableSession).Assembly.GetType("CoreWCF.Channels.ServerReliableDuplexSessionChannel", true);
            Type reliableChannelType = channelType.BaseType;
            // Only channel identity and receive-lease coordination are exercised; no transport is opened.
#if NETFRAMEWORK
            object channel = System.Runtime.Serialization.FormatterServices.GetUninitializedObject(channelType);
#else
            object channel = System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(channelType);
#endif
            Type binderType = typeof(ReliableSession).Assembly.GetType("CoreWCF.Channels.ServerReliableChannelBinder`1", true)
                .MakeGenericType(typeof(IDuplexSessionChannel));
            Type faultModeType = typeof(ReliableSession).Assembly.GetType("CoreWCF.Channels.TolerateFaultsMode", true);
            object binder = binderType.GetMethod("CreateBinder").Invoke(null, new object[]
            {
                channel, null, null, Enum.Parse(faultModeType, "Always"), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5)
            });
            const BindingFlags Flags = BindingFlags.Instance | BindingFlags.NonPublic;
            reliableChannelType.GetField("_binder", Flags).SetValue(channel, binder);
            TaskCompletionSource<bool> replacementReceive = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            reliableChannelType.GetField("_pendingBinderTryGetChannelTask", Flags).SetValue(channel, replacementReceive.Task);
            using (SemaphoreSlim protocolGate = new SemaphoreSlim(1))
            {
                reliableChannelType.GetField("<ProtocolLock>k__BackingField", Flags).SetValue(channel, protocolGate);
                Task eof = (Task)reliableChannelType.GetMethod("OnInnerChannelEofAsync", Flags).Invoke(channel, new[] { channel });
                try
                {
                    Task completed = await Task.WhenAny(eof, Task.Delay(TimeSpan.FromSeconds(1), TestContext.Current.CancellationToken));
                    Assert.Same(eof, completed);
                    await eof;
                }
                finally
                {
                    replacementReceive.TrySetResult(false);
                    await eof;
                }
            }
        }

        [Fact]
        public async Task AbortReleasesCloseWithoutInvalidatingOutstandingOperations()
        {
            Type guardType = typeof(ReliableSession).Assembly.GetType("CoreWCF.Channels.Guard", true);
            object guard = Activator.CreateInstance(guardType, new object[] { 2 });
            Assert.True(await (Task<bool>)guardType.GetMethod("EnterAsync").Invoke(guard, null));
            Assert.True(await (Task<bool>)guardType.GetMethod("EnterAsync").Invoke(guard, null));
            Task close = (Task)guardType.GetMethod("CloseAsync").Invoke(guard, new object[] { CancellationToken.None });
            Assert.False(close.IsCompleted);

            guardType.GetMethod("Abort").Invoke(guard, null);
            await close;
            Assert.False(await (Task<bool>)guardType.GetMethod("EnterAsync").Invoke(guard, null));
            guardType.GetMethod("Exit").Invoke(guard, null);
            guardType.GetMethod("Exit").Invoke(guard, null);
            await (Task)guardType.GetMethod("CloseAsync").Invoke(guard, new object[] { CancellationToken.None });
        }
    }
}
