// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Concurrency;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Tests continuation dispatch through asynchronous contexts.</summary>
public sealed class AsyncContextTests
{
    /// <summary>A forced default-context switch dispatches its continuation to the thread pool.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task SwitchContextAsync_DefaultContext_QueuesContinuation()
    {
        TaskCompletionSource<bool> completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var awaiter = AsyncContext.Default.SwitchContextAsync(true, CancellationToken.None).GetAwaiter();

        await Assert.That(awaiter.IsCompleted).IsFalse();
        awaiter.OnCompleted(() => completed.SetResult(Thread.CurrentThread.IsThreadPoolThread));

        await Assert.That(await completed.Task).IsTrue();
        awaiter.GetResult();
    }

    /// <summary>Verifies that context capture prefers the current synchronization context.</summary>
    /// <param name="installContext">Whether a synchronization context is installed.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WhenCapturingCurrentContext_ThenSynchronizationContextTakesPrecedence(bool installContext)
    {
        var originalContext = SynchronizationContext.Current;
        var originalScheduler = TaskScheduler.Current;
        var context = installContext ? new SynchronizationContext() : null;
        AsyncContext captured;
        try
        {
            SynchronizationContext.SetSynchronizationContext(context);
            captured = AsyncContext.GetCurrent();
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(originalContext);
        }

        await Assert.That(captured.SynchronizationContext).IsSameReferenceAs(context);
        await Assert.That(captured.TaskScheduler).IsSameReferenceAs(installContext ? null : originalScheduler);
    }

    /// <summary>Verifies that context capture retains a manually executed task's scheduler.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task WhenCapturingContextInsideScheduledTask_ThenUsesItsScheduler()
    {
        QueuedSequencer sequencer = new();
        AsyncContext.SequencerTaskScheduler scheduler = new(sequencer);
        var pending = Task.Factory.StartNew(
            static () =>
            {
                var originalContext = SynchronizationContext.Current;
                try
                {
                    SynchronizationContext.SetSynchronizationContext(null);
                    return AsyncContext.GetCurrent();
                }
                finally
                {
                    SynchronizationContext.SetSynchronizationContext(originalContext);
                }
            },
            CancellationToken.None,
            TaskCreationOptions.DenyChildAttach,
            scheduler);
        await Assert.That(pending.IsCompleted).IsFalse();
        sequencer.DrainAll();
        var captured = await pending;
        await Assert.That(captured.TaskScheduler).IsSameReferenceAs(scheduler);
        await Assert.That(captured.SynchronizationContext).IsNull();
    }

    /// <summary>Verifies default-context and sequencer scheduler behavior.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AsyncContextRenamedMembersExposeDefaultAndSequencerSchedulerPaths()
    {
        QueuedSequencer sequencer = new();
        var sequencerContext = AsyncContext.From(sequencer);
        AsyncContext.SequencerTaskScheduler scheduler = new(sequencer);
        SynchronizationSequencer syncSequencer = new();
        var syncSequencerContext = AsyncContext.From((ISequencer)syncSequencer);
        SequencerContextProbe probe = new(sequencerContext);
        await Assert.That(AsyncContext.Default.UsesDefaultSequencer).IsTrue();
        await Assert.That(sequencerContext.UsesDefaultSequencer).IsFalse();
        await Assert.That(AsyncContext.From(new SynchronizationContext()).UsesDefaultSequencer).IsFalse();
        await Assert.That(AsyncContext.From(new CustomTaskScheduler()).UsesDefaultSequencer).IsFalse();
        await Assert.That(syncSequencerContext.SynchronizationContext).IsSameReferenceAs(syncSequencer);
        await Assert.That(sequencerContext.IsSameAsCurrentAsyncContext()).IsFalse();
        await Assert.That(scheduler.Sequencer).IsSameReferenceAs(sequencer);
        await Assert.That(scheduler.GetScheduledTasksForTesting()).IsNull();
        var task = Task.Factory.StartNew(
            static state =>
            {
                var probe = (SequencerContextProbe)state!;
                probe.ObservedSameContext = probe.Context.IsSameAsCurrentAsyncContext();
                probe.Ran = true;
            },
            probe,
            CancellationToken.None,
            TaskCreationOptions.DenyChildAttach,
            scheduler);
        await Assert.That(task.IsCompleted).IsFalse();
        sequencer.DrainAll();
        await task.ConfigureAwait(false);
        await Assert.That(probe.Ran).IsTrue();
        await Assert.That(probe.ObservedSameContext).IsTrue();
        await Assert.That(
            scheduler.TryExecuteTaskInlineForTesting(
                new(static () => { }),
                false)).IsFalse();
    }

    /// <summary>Verifies explicit awaiter scheduling branches.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AsyncContextSwitcherBranchesCoverCustomSchedulersAndCancellation()
    {
        var cancellationCallbacks = 0;
        using CancellationTokenSource cancellation = new();
        await cancellation.CancelAsync().ConfigureAwait(false);
        var canceledAwaitable = AsyncContext.Default.SwitchContextAsync(true, cancellation.Token);
        canceledAwaitable.OnCompleted(() => cancellationCallbacks++);
        await Assert.That(cancellationCallbacks).IsEqualTo(1);
        TaskCompletionSource scheduled = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var schedulerAwaitable = AsyncContext.From(new CustomTaskScheduler())
            .SwitchContextAsync(true, CancellationToken.None);
        schedulerAwaitable.OnCompleted(scheduled.SetResult);
        await scheduled.Task.ConfigureAwait(false);
    }

    /// <summary>Carries the context under test into sequencer-scheduled work and records what that work observed.</summary>
    /// <param name = "context">The context the scheduled work compares against the ambient one.</param>
    private sealed class SequencerContextProbe(AsyncContext context)
    {
        /// <summary>Gets the context the scheduled work compares against the ambient one.</summary>
        public AsyncContext Context { get; } = context;

        /// <summary>Gets or sets a value indicating whether the scheduled work ran on the same context.</summary>
        public bool ObservedSameContext { get; set; }

        /// <summary>Gets or sets a value indicating whether the scheduled work ran at all.</summary>
        public bool Ran { get; set; }
    }

    /// <summary>Synchronization-context-backed sequencer used to exercise <see cref = "AsyncContext.From(ISequencer)"/>.</summary>
    private sealed class SynchronizationSequencer : SynchronizationContext, ISequencer
    {
        /// <inheritdoc/>
        public DateTimeOffset Now => DateTimeOffset.UnixEpoch;

        /// <inheritdoc/>
        public long Timestamp => 0;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Schedule(IWorkItem item) => item.Execute();

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Schedule(IWorkItem item, long dueTimestamp) => Schedule(item);
    }

    /// <summary>Sequencer that queues scheduled work until the test drains it.</summary>
    private sealed class QueuedSequencer : ISequencer
    {
        /// <summary>Fixed deterministic timestamp.</summary>
        private static readonly DateTimeOffset FixedNow = new(2024, 1, 1, 0, 0, 0, TimeSpan.Zero);

        /// <summary>Scheduled work items.</summary>
        private readonly ConcurrentQueue<IWorkItem> _items = new();

        /// <inheritdoc/>
        public DateTimeOffset Now => FixedNow;

        /// <inheritdoc/>
        public long Timestamp => FixedNow.Ticks;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Schedule(IWorkItem item) => _items.Enqueue(item);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Schedule(IWorkItem item, long dueTimestamp) => Schedule(item);

        /// <summary>Executes all queued work items.</summary>
        public void DrainAll()
        {
            while (_items.TryDequeue(out var item))
            {
                item.Execute();
            }
        }
    }
}
