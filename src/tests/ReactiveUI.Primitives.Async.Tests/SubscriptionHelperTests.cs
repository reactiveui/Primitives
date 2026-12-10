// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Async.Disposables;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Tests for <see cref="SubscriptionHelper"/>.</summary>
public sealed class SubscriptionHelperTests
{
    /// <summary>Verifies subscription helper disposes a subscription when wiring fails.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSubscriptionHelperSubscribeThrows_ThenSubscriptionDisposed()
    {
        StrongBox<bool> disposed = new();
        var subscription = DisposableAsync.Create(disposed, static state =>
        {
            state.Value = true;
            return default;
        });
        await Assert
            .That(async () => await SubscriptionHelper.SubscribeAndDisposeOnFailureAsync(
                subscription,
                static () => throw new InvalidOperationException("subscribe failure")))
            .ThrowsExactly<InvalidOperationException>();
        await Assert.That(disposed.Value).IsTrue();
    }
}
