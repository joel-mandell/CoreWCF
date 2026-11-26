// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using CoreWCF.Configuration;
using CoreWCF.Runtime;

namespace CoreWCF.Channels
{
    internal abstract class InputQueueServiceChannelDispatcher<TItemType> : ServiceChannelBase where TItemType : class, IDisposable
    {
        private readonly ConcurrentQueue<(TItemType item, Action callback)> _itemQueue = new ConcurrentQueue<(TItemType item, Action callback)>();
        private int _dispatching;
        private Task _dispatchTask = Task.CompletedTask;
        private int _dispatchEnded;

        protected InputQueueServiceChannelDispatcher(IDefaultCommunicationTimeouts timeouts) : base(timeouts)
        {
        }

        public int InternalPendingItems => _itemQueue.Count;

        // DispatchAsync is called by a ReliableServiceDispatcher as part of the regular dispatch layer mechanism
        // Once the message has been processed by the reliable layer, InnerDispatchAsync is called to dispatch
        // to the actual service itself.
        public abstract Task DispatchAsync(TItemType item);

        public abstract Task InnerDispatchAsync(TItemType item);

        protected abstract Task OnDispatchEndedAsync();

        protected Task EndDispatchAsync() =>
            Interlocked.Exchange(ref _dispatchEnded, 1) == 0 ? OnDispatchEndedAsync() : Task.CompletedTask;

        protected override Task OnCloseAsync(CancellationToken token) => EndDispatchAsync();

        protected override void OnAbort()
        {
            _ = Task.Run(async () =>
            {
                try
                {
                    await EndDispatchAsync();
                }
                catch (Exception exception)
                {
                    if (Fx.IsFatal(exception))
                    {
                        throw;
                    }

                    DiagnosticUtility.TraceHandledException(exception, TraceEventType.Warning);
                }
            });
        }

        protected override void OnFaulted()
        {
            base.OnFaulted();
            Abort();
        }

        protected override void OnClosed()
        {
            while (_itemQueue.TryDequeue(out var entry))
            {
                entry.item.Dispose();
                entry.callback?.Invoke();
            }

            base.OnClosed();
        }

        private async Task DispatchAsync()
        {
            Fx.Assert(_dispatching == 1, "Method should only be called when _dispatching == 1");
            try
            {
                while (_itemQueue.TryDequeue(out var entry))
                {
                    try
                    {
                        await InnerDispatchAsync(entry.item);
                    }
                    catch (Exception exception)
                    {
                        if (Fx.IsFatal(exception))
                        {
                            throw;
                        }

                        entry.item.Dispose();
                        Fault(exception);
                        return;
                    }
                    finally
                    {
                        entry.callback?.Invoke();
                    }
                }
            }
            finally
            {
                Interlocked.Exchange(ref _dispatching, 0);
                // An item may have arrived after the queue emptied but before dispatching was reset.
                EnsureDispatching();
            }
        }

        internal void Enqueue(Exception exception, Action dequeueCallback)
        {
            // TODO: Should we do anything with the exception? Maybe log it? There isn't a 1:1 mapping
            // of an incoming request to a dispatcher call so it's not clear what we could do with it as
            // there isn't a specific request to return it to.
            if (dequeueCallback != null) dequeueCallback();
        }

        internal void Enqueue(TItemType item, Action dequeueCallback)
        {
            lock (ThisLock)
            {
                if (State != CommunicationState.Closing && State != CommunicationState.Closed && State != CommunicationState.Faulted)
                {
                    _itemQueue.Enqueue((item, dequeueCallback));
                    EnsureDispatching();
                    return;
                }
            }

            item.Dispose();
            dequeueCallback?.Invoke();
        }

        internal void EnsureDispatching()
        {
            lock (ThisLock)
            {
                if (_itemQueue.Count > 0 && Interlocked.CompareExchange(ref _dispatching, 1, 0) == 0)
                {
                    _dispatchTask = Task.Run(DispatchAsync);
                }
            }
        }

        protected async Task WaitForPendingDispatchAsync(CancellationToken token)
        {
            while (true)
            {
                Task dispatchTask;
                lock (ThisLock)
                {
                    if (_itemQueue.IsEmpty && _dispatching == 0)
                    {
                        return;
                    }

                    dispatchTask = _dispatchTask;
                }

                if (!await dispatchTask.WaitWithCancellationAsync(token))
                {
                    throw DiagnosticUtility.ExceptionUtility.ThrowHelperError(new TimeoutException(
                        SR.Format(SR.CloseTimedOut, TimeoutHelper.GetOriginalTimeout(token))));
                }

                await dispatchTask;
            }
        }
    }
}
