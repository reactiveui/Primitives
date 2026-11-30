// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Disposables;
using CsCheck;

namespace ReactiveUI.Primitives.Blazor.Reactive.Tests;

/// <summary>Checks coalesced dispatch after a series of rejected posts and individual cancellations.</summary>
public sealed partial class CoalescingDispatchStateTests
{
    /// <summary>The largest generated batch.</summary>
    private const int BatchLimit = 24;

    /// <summary>One accepted post drains all surviving work in order, even if earlier posts were rejected.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task RejectedPostsAndCancellationDoNotLoseLiveWork() =>
        await Assert.That(static () => Gen.Select(Gen.Bool, Gen.Int).Array[1, BatchLimit].Sample(static batch =>
        {
            var dispatcher = new TestDispatchScheduler { PostResult = false };
            using CompositeDisposable handles = new();
            List<int> actual = [];
            foreach (var (cancel, value) in batch)
            {
                var handle = dispatcher.Schedule((actual, value), static (_, item) =>
                {
                    item.actual.Add(item.value);
                    return Disposable.Empty;
                });
                handles.Add(handle);
                if (!cancel)
                {
                    continue;
                }

                handle.Dispose();
            }

            var rejectedPosts = dispatcher.PostCount;
            dispatcher.PostResult = true;
            dispatcher.RequestDrain();
            dispatcher.RequestDrain();
            var stillQueued = actual.Count == 0;
            dispatcher.RunPostedDrains();
            dispatcher.RequestDrain();

            return stillQueued && rejectedPosts == batch.Length && dispatcher.PostCount == rejectedPosts + 1
                && actual.SequenceEqual(batch.Where(static item => !item.Item1).Select(static item => item.Item2));
        })).ThrowsNothing();
}
