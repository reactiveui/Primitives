// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Tests disposal scheduled on a sequencer.</summary>
public class SequencedDisposableTests
{
    /// <summary>The most disposals one generated run makes.</summary>
    private const int MaxDisposals = 6;

    /// <summary>A null sequencer or resource is rejected.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ConstructorRejectsNullArguments()
    {
        await Assert.That(static () => new SequencedDisposable(null!, EmptyDisposable.Instance)).ThrowsExactly<ArgumentNullException>();
        await Assert.That(static () => new SequencedDisposable(new VirtualClock(), null!)).ThrowsExactly<ArgumentNullException>();
    }

    /// <summary>Disposal schedules once on the sequencer, which disposes the resource when it runs the work.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DisposeSchedulesTheResourceDisposalOnce()
    {
        VirtualClock clock = new();
        CountingDisposable resource = new();
        SequencedDisposable disposable = new(clock, resource);
        await Assert.That(disposable.Sequencer).IsSameReferenceAs(clock);

        disposable.Dispose();
        disposable.Dispose();
        await Assert.That(disposable.IsDisposed).IsTrue();
        await Assert.That(resource.DisposeCount).IsEqualTo(0);

        clock.AdvanceBy(TimeSpan.FromTicks(1));
        await Assert.That(resource.DisposeCount).IsEqualTo(1);
    }

    /// <summary>
    /// For any number of disposals, with the sequencer run after any of them, the resource is disposed exactly once if
    /// the disposable was disposed at all, and only by the sequencer.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AnyDisposalsDisposeTheResourceOnceOnTheSequencer() =>
        await Assert.That(static () => Gen.Bool.Array[0, MaxDisposals].Sample(static runAfter =>
        {
            VirtualClock clock = new();
            CountingDisposable resource = new();
            SequencedDisposable disposable = new(clock, resource);
            foreach (var run in runAfter)
            {
                disposable.Dispose();
                if (run)
                {
                    clock.AdvanceBy(TimeSpan.FromTicks(1));
                }
            }

            clock.AdvanceBy(TimeSpan.FromTicks(1));
            return resource.DisposeCount == (runAfter.Length == 0 ? 0 : 1) && disposable.IsDisposed == (runAfter.Length != 0);
        })).ThrowsNothing();
}
