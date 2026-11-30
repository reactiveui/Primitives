// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Disposables;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks that reference-counted subscription handles release exactly one reference.</summary>
public class AutoShareSubscriptionTests
{
    /// <summary>The largest number of repeated disposals per handle.</summary>
    private const int DisposalLimit = 12;

    /// <summary>Repeated disposal of one handle leaves the shared connection open until the last handle is disposed.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task RepeatedDisposalsDoNotDisconnectOtherSubscribers() =>
        await Assert.That(static () => Gen.Select(Gen.Int[2, DisposalLimit], Gen.Int).Sample(static (disposals, value) =>
        {
            using Signal<int> upstream = new();
            var connects = 0;
            var disconnects = 0;
            var shared = Signal.Create<int>(observer =>
            {
                connects++;
                var subscription = upstream.Subscribe(observer);
                return new ActionDisposable(() =>
                {
                    subscription.Dispose();
                    disconnects++;
                });
            }).Publish().AutoShare();

            RecordingWitness<int> first = new();
            RecordingWitness<int> last = new();
            var firstSubscription = shared.Subscribe(first);
            var lastSubscription = shared.Subscribe(last);
            for (var i = 0; i < disposals; i++)
            {
                firstSubscription.Dispose();
            }

            upstream.OnNext(value);
            var lastStayedConnected = disconnects == 0 && last.Values.SequenceEqual([value]);
            lastSubscription.Dispose();
            return connects == 1 && disconnects == 1 && first.Values.Count == 0 && lastStayedConnected;
        })).ThrowsNothing();
}
