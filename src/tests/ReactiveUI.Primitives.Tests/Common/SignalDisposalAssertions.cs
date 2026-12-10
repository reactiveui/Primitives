// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks how a signal's observers and disposed state follow disposal of the signal and its subscription.</summary>
internal static class SignalDisposalAssertions
{
    /// <summary>
    /// Subscribes once, then disposes the signal and the subscription in the given order. Either disposal drops the
    /// observers, only disposing the signal marks it disposed, and the second disposal is safe.
    /// </summary>
    /// <param name="signal">The signal to check.</param>
    /// <param name="signalFirst">Whether the signal is disposed before the subscription.</param>
    /// <returns>A task representing the asynchronous check.</returns>
    internal static async Task HasObserversFollowsDisposalAsync(ISignal<int> signal, bool signalFirst)
    {
        await Assert.That(signal.HasObservers).IsFalse();
        await Assert.That(signal.IsDisposed).IsFalse();
        var subscription = signal.Subscribe(static _ => { });
        await Assert.That(signal.HasObservers).IsTrue();
        await Assert.That(signal.IsDisposed).IsFalse();
        (signalFirst ? signal : subscription).Dispose();
        await Assert.That(signal.HasObservers).IsFalse();
        await Assert.That(signal.IsDisposed).IsEqualTo(signalFirst);
        (signalFirst ? subscription : signal).Dispose();
        await Assert.That(signal.HasObservers).IsFalse();
        await Assert.That(signal.IsDisposed).IsTrue();
    }
}
