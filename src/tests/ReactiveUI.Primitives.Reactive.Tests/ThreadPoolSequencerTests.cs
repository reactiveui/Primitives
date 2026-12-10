// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Disposables;
using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Reactive.Concurrency;

namespace ReactiveUI.Primitives.Reactive.Tests;

/// <summary>Verifies <see cref="ThreadPoolSequencer"/> forwards to System.Reactive's thread-pool scheduler.</summary>
public class ThreadPoolSequencerTests
{
    /// <summary>The shortest generated delay, in hours, so no timer can fire before the work is cancelled.</summary>
    private const int MinimumDelayHours = 1;

    /// <summary>The longest generated delay, in hours.</summary>
    /// <remarks>
    /// System.Reactive's thread-pool scheduler throws <see cref="ArgumentOutOfRangeException"/> for a delay longer than a
    /// <see cref="System.Threading.Timer"/> accepts (about 49.7 days), so the generated delays stay below that.
    /// </remarks>
    private const int MaximumDelayHours = 24 * 49;

    /// <summary>Verifies delayed work cancelled straight away never runs, for any delay of an hour or more.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task CancelledDelayedWorkNeverRunsForAnyDelay() =>
        await Assert.That(static () => Gen.Int[MinimumDelayHours, MaximumDelayHours].Sample(static hours =>
        {
            StrongBox<bool> ran = new();
            ThreadPoolSequencer.Instance.Schedule(
                ran,
                TimeSpan.FromHours(hours),
                static (_, box) =>
                {
                    box.Value = true;
                    return Disposable.Empty;
                }).Dispose();
            return !ran.Value;
        })).ThrowsNothing();

    /// <summary>Verifies the exposed instance is System.Reactive's thread-pool scheduler singleton.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenInstanceRead_ThenItIsTheThreadPoolScheduler() =>
        await Assert.That(ThreadPoolSequencer.Instance)
            .IsSameReferenceAs(System.Reactive.Concurrency.ThreadPoolScheduler.Instance);
}
