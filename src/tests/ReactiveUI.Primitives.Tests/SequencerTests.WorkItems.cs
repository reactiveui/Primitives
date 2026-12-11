// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Verifies the queued work-item shapes: run-once execution, cancellation, and delay conversion.</summary>
public partial class SequencerTests
{
    /// <summary>A monotonic timestamp delta that drives the delay conversions.</summary>
    private const long DueTimestamp = 1000;

    /// <summary>The number of work items raced in each callback test.</summary>
    private const int WorkItemRaceIterations = 1_000;

    /// <summary>The limit for reaching a work-item synchronization point.</summary>
    private const int WorkItemWaitSeconds = 10;

    /// <summary>Verifies a monotonic delta at or before the current instant converts to no delay at all.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task TimestampDeltaAtOrBeforeNowConvertsToZeroDelay()
    {
        await Assert.That(Sequencer.ToTimeSpanDelta(0)).IsEqualTo(TimeSpan.Zero);
        await Assert.That(Sequencer.ToTimeSpanDelta(-DueTimestamp)).IsEqualTo(TimeSpan.Zero);
        await Assert.That(Sequencer.ToTimeSpanDelta(DueTimestamp) > TimeSpan.Zero).IsTrue();
    }

    /// <summary>Verifies the immediate sequencer runs an action inline and hands back the shared empty disposable.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ImmediateSequencerRunsActionsInline()
    {
        var ran = 0;

        var subscription = ImmediateSequencer.Schedule(() => ran++);

        await Assert.That(ran).IsEqualTo(1);
        await Assert.That(subscription).IsSameReferenceAs(EmptyDisposable.Instance);
    }

    /// <summary>Verifies the immediate sequencer drops work items cancelled before it could run them.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ImmediateSequencerSkipsCancelledWorkItems()
    {
        CancellableWorkItem item = new();
        item.Dispose();

        Sequencer.Immediate.Schedule(item);
        Sequencer.Immediate.Schedule(item, Sequencer.Immediate.Timestamp - DueTimestamp);

        await Assert.That(item.ExecuteCount).IsEqualTo(0);
    }

    /// <summary>Verifies a cancelled action work item releases its action and never runs it again.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ActionWorkItemDoesNotRunAfterCancellation()
    {
        var ran = 0;
        Sequencer.ActionWorkItem<int> item = new(One, _ => ran++);

        item.Execute();
        item.Dispose();
        item.Dispose();
        item.Execute();

        Sequencer.ActionWorkItem<int> canceledItem = new(One, _ => ran++);
        canceledItem.Dispose();
        canceledItem.Execute();

        await Assert.That(ran).IsEqualTo(1);
        await Assert.That(item.IsDisposed).IsTrue();
        await Assert.That(canceledItem.IsDisposed).IsTrue();
    }

    /// <summary>Verifies a delegate work item cancelled before it started never invokes its action.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task DelegateWorkItemDoesNotRunAfterCancellation()
    {
        var ran = 0;
        Sequencer.DelegateWorkItem<int> item = new(Sequencer.Immediate, One, (_, _) =>
        {
            ran++;
            return EmptyDisposable.Instance;
        });

        item.Dispose();
        item.Execute();

        await Assert.That(ran).IsEqualTo(0);
        await Assert.That(item.IsDisposed).IsTrue();
    }

    /// <summary>Overlapping execution invokes a delegate once and disposes a result returned after cancellation.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task DelegateWorkItemExecutesOnceAndReleasesLateResultAfterDisposal()
    {
        var timeout = TimeSpan.FromSeconds(WorkItemWaitSeconds);
        using ManualResetEventSlim release = new();
        TaskCompletionSource<bool> started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var invocations = 0;
        RecordingDisposable result = new();
        var observedState = 0;
        Sequencer.DelegateWorkItem<int> item = new(Sequencer.Immediate, One, (scheduler, state) =>
        {
            if (Interlocked.Increment(ref invocations) == 1)
            {
                observedState = state;
                _ = started.TrySetResult(true);
                release.Wait();
            }

            return result;
        });

        var first = Task.Run(item.Execute);
        try
        {
            _ = await started.Task.WaitAsync(timeout);
            await Task.Run(item.Execute).WaitAsync(timeout);
            item.Dispose();
        }
        finally
        {
            release.Set();
            await first;
        }

        item.Dispose();
        item.Execute();
        await Assert.That(invocations).IsEqualTo(1);
        await Assert.That(observedState).IsEqualTo(One);
        await Assert.That(result.DisposeCount).IsEqualTo(1);
        await Assert.That(item.IsDisposed).IsTrue();
    }

    /// <summary>Verifies concurrent cancellation preserves the complete state and disposes each returned result.</summary>
    /// <param name="returnsDisposable">Whether the scheduled callback returns a disposable.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WorkItemCancellationRacePreservesStateAndResultOwnership(bool returnsDisposable)
    {
        var invalidStates = 0;
        var duplicateInvocations = 0;
        var resultOwnershipFailures = 0;
        (long, long, long, long) expected = (One, Two, long.MinValue, long.MaxValue);

        _ = Parallel.For(0, WorkItemRaceIterations, iteration =>
        {
            var calls = 0;
            RecordingDisposable result = new();

            void ObserveState((long, long, long, long) state)
            {
                if (state != expected)
                {
                    _ = Interlocked.Increment(ref invalidStates);
                }

                _ = Interlocked.Increment(ref calls);
            }

            IWorkItem item = returnsDisposable
                ? new Sequencer.DelegateWorkItem<(long, long, long, long)>(Sequencer.Immediate, expected, (_, state) =>
                {
                    ObserveState(state);
                    return result;
                })
                : new Sequencer.ActionWorkItem<(long, long, long, long)>(expected, ObserveState);
            Parallel.Invoke(item.Execute, item.Execute, ((IDisposable)item).Dispose);
            if (calls > 1)
            {
                _ = Interlocked.Increment(ref duplicateInvocations);
            }

            if (returnsDisposable && result.DisposeCount != calls)
            {
                _ = Interlocked.Increment(ref resultOwnershipFailures);
            }
        });

        await Assert.That(invalidStates).IsEqualTo(0);
        await Assert.That(duplicateInvocations).IsEqualTo(0);
        await Assert.That(resultOwnershipFailures).IsEqualTo(0);
    }

    /// <summary>Verifies a thread-pool work item holds the disposable its action returned until it is cancelled.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ScheduledWorkItemReleasesItsActionResultOnCancellation()
    {
        var disposed = 0;
        ThreadPoolSequencer.ScheduledWorkItem<int> item = new(
            ThreadPoolSequencer.Instance,
            One,
            (_, _) => new ActionDisposable(() => disposed++));

        item.Execute();
        await Assert.That(disposed).IsEqualTo(0);

        item.Dispose();
        await Assert.That(disposed).IsEqualTo(1);

        item.Dispose();
        await Assert.That(disposed).IsEqualTo(1);
        await Assert.That(item.IsDisposed).IsTrue();
    }

    /// <summary>Verifies a thread-pool work item cancelled before it started never invokes its action.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ScheduledWorkItemDoesNotRunAfterCancellation()
    {
        var ran = 0;
        ThreadPoolSequencer.ScheduledWorkItem<int> item = new(
            ThreadPoolSequencer.Instance,
            One,
            (_, _) =>
            {
                ran++;
                return EmptyDisposable.Instance;
            });

        item.Dispose();
        item.Execute();

        await Assert.That(ran).IsEqualTo(0);
    }

    /// <summary>Verifies queueing a thread-pool work item hands it to the pool for execution.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ScheduledWorkItemQueuesItsExecutionCallback()
{
        using ManualThreadPool pool = new();
        var ran = false;
        ThreadPoolSequencer.ScheduledWorkItem<int> item = new(pool.Sequencer, One, (_, _) =>
        {
            ran = true;
            return EmptyDisposable.Instance;
        });
        item.Queue();
        await Assert.That(ran).IsFalse();
        pool.RunReady();
        await Assert.That(ran).IsTrue();
    }

    /// <summary>Verifies the stateful scheduling overloads that take a due time run their callbacks.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ScheduleActionDueTimeOverloadsRunTheirCallbacks()
    {
        List<int> values = [];

        Sequencer.Immediate.ScheduleAction(One, TimeSpan.Zero, value =>
        {
            values.Add(value);
            return EmptyDisposable.Instance;
        }).Dispose();
        Sequencer.Immediate.ScheduleAction(Two, AbsoluteDueTime, values.Add).Dispose();
        ((ISequencer)Sequencer.Immediate).Schedule(One, Sequencer.Immediate.Timestamp, values.Add).Dispose();

        await Assert.That(values.SequenceEqual([One, Two, One])).IsTrue();
    }

    /// <summary>Verifies a work item scheduled with a due timestamp drains nested trampoline work before returning.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CurrentThreadWorkItemWithTimestampDrainsNestedQueue()
    {
        List<int> steps = [];
        using NestedCurrentThreadWorkItem outer = new(steps);

        CurrentThreadSequencer.Instance.Schedule(outer, CurrentThreadSequencer.Instance.Timestamp);

        await Assert.That(steps.SequenceEqual(ExpectedOneTwo)).IsTrue();
    }

    /// <summary>Timed work item equality and hashing use work item identity and due timestamp.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task TimedWorkItemComparesByWorkItemIdentityAndDueTimestamp()
    {
        CancellableWorkItem first = new();
        CancellableWorkItem second = new();

        ThreadPoolSequencer.TimedWorkItem item = new(first, DueTimestamp, null);
        ThreadPoolSequencer.TimedWorkItem same = new(first, DueTimestamp, null);
        ThreadPoolSequencer.TimedWorkItem otherItem = new(second, DueTimestamp, null);
        ThreadPoolSequencer.TimedWorkItem otherDueTimestamp = new(first, DueTimestamp + One, null);

        await Assert.That(item.Equals(same)).IsTrue();
        await Assert.That(item.GetHashCode()).IsEqualTo(same.GetHashCode());

        // Identity, not structure: a different work item due at the same instant is a different entry.
        await Assert.That(item.Equals(otherItem)).IsFalse();
        await Assert.That(item.Equals(otherDueTimestamp)).IsFalse();

        await Assert.That(item.Equals((object)same)).IsTrue();
        await Assert.That(item.Equals((object)otherItem)).IsFalse();
        await Assert.That(item.Equals(new object())).IsFalse();
    }

    /// <summary>Cancellation during invocation disposes the action's returned resource exactly once.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ScheduledWorkItemReleasesItsActionResultWhenCanceledDuringInvocation()
    {
        var disposed = 0;
        ThreadPoolSequencer.ScheduledWorkItem<int>? item = null;
        item = new(ThreadPoolSequencer.Instance, One, (_, _) =>
        {
            item!.Dispose();
            return new ActionDisposable(() => disposed++);
        });
        item.Execute();
        item.Dispose();
        await Assert.That(item.IsDisposed).IsTrue();
        await Assert.That(disposed).IsEqualTo(1);
    }

    /// <summary>A delegate work item whose action returns no disposable runs and cancels cleanly.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task DelegateWorkItemToleratesANullActionResult()
    {
        var ran = 0;
        Sequencer.DelegateWorkItem<int> item = new(Sequencer.Immediate, One, (_, _) =>
        {
            ran++;
            return null!;
        });

        item.Execute();
        item.Dispose();

        await Assert.That(ran).IsEqualTo(1);
        await Assert.That(item.IsDisposed).IsTrue();
    }

    /// <summary>A thread-pool work item whose action returns no disposable runs and cancels cleanly.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ScheduledWorkItemToleratesANullActionResult()
    {
        var ran = 0;
        ThreadPoolSequencer.ScheduledWorkItem<int> item = new(ThreadPoolSequencer.Instance, One, (_, _) =>
        {
            ran++;
            return null!;
        });

        item.Execute();
        item.Dispose();

        await Assert.That(ran).IsEqualTo(1);
        await Assert.That(item.IsDisposed).IsTrue();
    }

    /// <summary>Verifies an immediate stateful schedule returns the action's handle, or the empty handle when the action returns none.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ScheduleWithState_ImmediateActionReturnsNullOrHandle_ReturnsHandleOrEmpty()
    {
        using MultipleDisposable handle = [];

        var fromNull = Sequencer.Schedule(ImmediateSequencer.Instance, One, static (_, _) => null!);
        var fromHandle = Sequencer.Schedule(ImmediateSequencer.Instance, handle, static (_, state) => state);

        await Assert.That(fromNull).IsSameReferenceAs(EmptyDisposable.Instance);
        await Assert.That(fromHandle).IsSameReferenceAs(handle);
    }

    /// <summary>Work item that counts executions and can be cancelled before a sequencer reaches it.</summary>
    private sealed class CancellableWorkItem : IWorkItem, IsDisposed
    {
        /// <summary>Gets the number of executions.</summary>
        public int ExecuteCount { get; private set; }

        /// <inheritdoc/>
        public bool IsDisposed { get; private set; }

        /// <inheritdoc/>
        public void Dispose() => IsDisposed = true;

        /// <inheritdoc/>
        public void Execute() => ExecuteCount++;
    }

    /// <summary>Work item that enqueues a nested action onto <see cref="CurrentThreadSequencer.Instance"/> during execution.</summary>
    /// <param name="steps">List recording execution order.</param>
    private sealed class NestedCurrentThreadWorkItem(List<int> steps) : IWorkItem, IsDisposed
    {
        /// <inheritdoc/>
        public bool IsDisposed { get; private set; }

        /// <inheritdoc/>
        public void Dispose() => IsDisposed = true;

        /// <inheritdoc/>
        public void Execute()
        {
            steps.Add(One);
            _ = CurrentThreadSequencer.Instance.Schedule(() => steps.Add(Two));
        }
    }
}
