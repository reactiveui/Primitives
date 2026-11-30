// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Concurrency;
using System.Reactive.Disposables;
using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Reactive.Concurrency;

namespace ReactiveUI.Primitives.Reactive.Tests;

/// <summary>Checks the dispatch and cancellation handshake against a lifecycle model.</summary>
public sealed partial class DispatchWorkStateTests
{
    /// <summary>The maximum number of cancellation attempts before or after dispatch.</summary>
    private const int CancelLimit = 8;

    /// <summary>Cancellation either prevents the only dispatch or releases its result once, including when claimed inside the action.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DispatchAndCancellationFollowTheWorkItemLifetime() =>
        await Assert.That(static () => Gen.Select(Gen.Int[0, CancelLimit], Gen.Int[0, CancelLimit], Gen.Bool).Sample(static (before, after, cancelInside) =>
        {
            var calls = 0;
            StrongBox<int> releases = new();
            DispatchWorkState<int> work = default;
            work = new(Scheduler.Immediate, 0, (_, _) =>
            {
                calls++;
                if (cancelInside)
                {
                    _ = work.TryClaimDispose();
                }

                return Disposable.Create(releases, static count => count.Value++);
            });

            Cancel(ref work, before);
            work.Run();
            Cancel(ref work, after);

            var started = before == 0;
            var cancelled = !started || cancelInside || after > 0;
            var matches = calls == (started ? 1 : 0) && releases.Value == (started && cancelled ? 1 : 0) && work.IsDisposed == cancelled;
            Cancel(ref work, 1);
            return matches && releases.Value == (started ? 1 : 0);
        })).ThrowsNothing();

    /// <summary>Simulates cancellation through the same two steps as the dispatch item.</summary>
    /// <param name="work">The item's live mutable state.</param>
    /// <param name="attempts">The number of calls to dispose.</param>
    private static void Cancel(ref DispatchWorkState<int> work, int attempts)
    {
        for (var attempt = 0; attempt < attempts; attempt++)
        {
            if (work.TryClaimDispose())
            {
                work.ReleaseStartedWork();
            }
        }
    }
}
