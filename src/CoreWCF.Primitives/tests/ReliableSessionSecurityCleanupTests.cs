// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using System.Xml;
using CoreWCF.Security.Tokens;
using Xunit;

namespace CoreWCF.Primitives.Tests
{
    public class ReliableSessionSecurityCleanupTests
    {
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task PendingSecurityNegotiationsDoNotCreateNullChannelCloseTasks(bool secondGeneration)
        {
            Type settingsType = typeof(ReliableSession).Assembly.GetType("CoreWCF.Security.SecuritySessionServerSettings", true);
            object settings = Activator.CreateInstance(settingsType);
            Dictionary<UniqueId, SecurityContextSecurityToken> pending = new Dictionary<UniqueId, SecurityContextSecurityToken>
            {
                { new UniqueId(), null }
            };
            const BindingFlags Flags = BindingFlags.Instance | BindingFlags.NonPublic;
            settingsType.GetField(secondGeneration ? "_pendingSessions2" : "_pendingSessions1", Flags).SetValue(settings, pending);
            Task close = (Task)settingsType.GetMethod("ClosePendingChannelsAsync", Flags).Invoke(settings, new object[] { CancellationToken.None });
            await close;
        }
    }
}
