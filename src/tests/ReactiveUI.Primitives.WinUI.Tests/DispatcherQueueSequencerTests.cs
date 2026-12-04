// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using Microsoft.UI.Dispatching;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Disposables;
using TUnit.Assertions.Enums;

namespace ReactiveUI.Primitives.WinUI.Tests;

/// <summary>Tests dispatcher queue batching, rejection, and cancellation through controlled callbacks.</summary>
public sealed class DispatcherQueueSequencerTests
{
    /// <summary>The second value in a scheduled batch.</summary>
    private const int SecondValue = 2;

    /// <summary>The number of milliseconds in a second, used to schedule work one millisecond ahead.</summary>
    private const long MillisecondsPerSecond = 1000;

    /// <summary>The longest wait for real dispatcher queue timers to fire.</summary>
    private static readonly TimeSpan TimerWaitLimit = TimeSpan.FromSeconds(30);

    /// <summary>Expected values after both queued items run.</summary>
    private static readonly int[] BatchValues = [1, SecondValue];

    /// <summary>Expected values before the reentrant batch runs.</summary>
    private static readonly int[] FirstBatchValues = [1];

    /// <summary>Public constructors reject a missing dispatcher queue.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ConstructorRejectsNullDispatcherQueue()
    {
        await Assert.That(static () => new DispatcherQueueSequencer(null!)).ThrowsExactly<ArgumentNullException>();
        await Assert.That(static () => new DispatcherQueueSequencer(null!, DispatcherQueuePriority.High))
            .ThrowsExactly<ArgumentNullException>();
        await Assert.That(static () => ((DispatcherQueue)null!).ToSequencer()).ThrowsExactly<ArgumentNullException>();
    }

    /// <summary>Public constructors retain a live queue and the selected priority.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Constructors_RetainDispatcherQueueAndPriority()
    {
        var controller = DispatcherQueueController.CreateOnDedicatedThread();
        try
        {
            var queue = controller.DispatcherQueue;
            DispatcherQueueSequencer defaults = new(queue);
            DispatcherQueueSequencer selected = new(queue, DispatcherQueuePriority.High);
            var adapted = queue.ToSequencer();
            var before = System.Diagnostics.Stopwatch.GetTimestamp();
            var timestamp = selected.Timestamp;
            var after = System.Diagnostics.Stopwatch.GetTimestamp();

            await Assert.That(defaults.DispatcherQueue).IsSameReferenceAs(queue);
            await Assert.That(defaults.Priority).IsEqualTo(DispatcherQueuePriority.Normal);
            await Assert.That(selected.DispatcherQueue).IsSameReferenceAs(queue);
            await Assert.That(selected.Priority).IsEqualTo(DispatcherQueuePriority.High);
            await Assert.That(adapted.DispatcherQueue).IsSameReferenceAs(queue);
            await Assert.That(adapted.Priority).IsEqualTo(DispatcherQueuePriority.Normal);
            await Assert.That(timestamp).IsGreaterThanOrEqualTo(before);
            await Assert.That(timestamp).IsLessThanOrEqualTo(after);
        }
        finally
        {
            await controller.ShutdownQueueAsync();
        }
    }

    /// <summary>Queued work preserves order and cancellation until the drain runs.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ScheduleCoalescesOrderedWorkAndSkipsCancellation()
    {
        ManualDispatcher dispatcher = new();
        var sequencer = dispatcher.Create();
        List<int> values = [];
        RecordingWorkItem cancelled = new(() => values.Add(0));
        sequencer.Schedule(new RecordingWorkItem(() => values.Add(1)));
        sequencer.Schedule(cancelled);
        sequencer.Schedule(new RecordingWorkItem(() => values.Add(SecondValue)), 0);
        cancelled.Dispose();
        await Assert.That(values).IsEmpty();
        await Assert.That(dispatcher.Drains).Count().IsEqualTo(1);
        await Assert.That(dispatcher.LastPriority).IsEqualTo(DispatcherQueuePriority.High);
        await Assert.That(sequencer.Priority).IsEqualTo(DispatcherQueuePriority.High);
        await Assert.That(sequencer.Now.Offset).IsEqualTo(TimeSpan.Zero);
        await Assert.That(sequencer.DebuggerDisplay).IsEqualTo(typeof(DispatcherQueueSequencer).FullName);
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo(BatchValues, EqualityComparer<int>.Default, CollectionOrdering.Matching);
    }

    /// <summary>A rejected post retains queued work and reuses its cached callback on retry.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task RejectedPostCanRetryWithoutLosingQueuedWork()
    {
        ManualDispatcher dispatcher = new() { AcceptsPosts = false };
        var sequencer = dispatcher.Create();
        List<int> values = [];
        await Assert.That(() => sequencer.Schedule(new RecordingWorkItem(() => values.Add(1))))
            .ThrowsExactly<InvalidOperationException>();
        await Assert.That(values).IsEmpty();
        var rejectedHandler = dispatcher.LastHandler;
        dispatcher.AcceptsPosts = true;
        sequencer.Schedule(new RecordingWorkItem(() => values.Add(SecondValue)));
        await Assert.That(dispatcher.LastHandler).IsSameReferenceAs(rejectedHandler);
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo(BatchValues, EqualityComparer<int>.Default, CollectionOrdering.Matching);
    }

    /// <summary>Work queued from inside a callback waits for a later drain.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ReentrantScheduleRunsInTheNextBatch()
    {
        ManualDispatcher dispatcher = new();
        var sequencer = dispatcher.Create();
        List<int> values = [];
        sequencer.Schedule(new RecordingWorkItem(() =>
        {
            values.Add(1);
            sequencer.Schedule(new RecordingWorkItem(() => values.Add(SecondValue)));
        }));
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo(FirstBatchValues, EqualityComparer<int>.Default, CollectionOrdering.Matching);
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo(BatchValues, EqualityComparer<int>.Default, CollectionOrdering.Matching);
    }

    /// <summary>Delayed callbacks retain their due time and honor cancellation.</summary>
    /// <param name="cancel">Whether cancellation precedes delivery.</param>
    /// <returns>The test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DelayedScheduleWaitsForItsCallback(bool cancel)
    {
        ManualDispatcher dispatcher = new();
        var sequencer = dispatcher.Create();
        var calls = 0;
        RecordingWorkItem item = new(() => calls++);
        sequencer.Schedule(item, long.MaxValue);
        await Assert.That(calls).IsEqualTo(0);
        await Assert.That(dispatcher.Drains).IsEmpty();
        var pending = dispatcher.Delays.Dequeue();
        await Assert.That(pending.Due).IsEqualTo(long.MaxValue);
        if (cancel)
        {
            item.Dispose();
        }

        DispatchSequencerState.RunIfActive(pending.Item);
        await Assert.That(calls).IsEqualTo(cancel ? 0 : 1);
    }

    /// <summary>A thread without a dispatcher queue gets an error rather than a sequencer that could never run work.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task CurrentThrowsWhenTheThreadHasNoDispatcherQueue() =>
        await Assert.That(static () => RunOnNewThread<DispatcherQueueSequencer?>(static () => DispatcherQueueSequencer.Current))
            .ThrowsExactly<InvalidOperationException>();

    /// <summary>Each dispatcher queue thread gets its own cached sequencer bound to that thread's queue.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task CurrentIsCachedPerThreadAndBoundToThatThreadsQueue()
    {
        var firstController = DispatcherQueueController.CreateOnDedicatedThread();
        var secondController = DispatcherQueueController.CreateOnDedicatedThread();
        try
        {
            var first = await RunOnQueue(firstController.DispatcherQueue, CaptureCurrent);
            var second = await RunOnQueue(secondController.DispatcherQueue, CaptureCurrent);

            await Assert.That(first.Repeat).IsSameReferenceAs(first.Sequencer);
            await Assert.That(first.Sequencer.DispatcherQueue).IsSameReferenceAs(firstController.DispatcherQueue);
            await Assert.That(first.Sequencer.Priority).IsEqualTo(DispatcherQueuePriority.Normal);
            await Assert.That(second.Sequencer).IsNotSameReferenceAs(first.Sequencer);
            await Assert.That(second.Sequencer.DispatcherQueue).IsSameReferenceAs(secondController.DispatcherQueue);
        }
        finally
        {
            await firstController.ShutdownQueueAsync();
            await secondController.ShutdownQueueAsync();
        }
    }

    /// <summary>Once a UI thread binds Main, a thread without a dispatcher queue gets the same sequencer.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task MainIsSharedWithEveryThreadOnceAUiThreadBindsIt()
    {
        var controller = DispatcherQueueController.CreateOnDedicatedThread();
        try
        {
            var onQueue = await RunOnQueue(controller.DispatcherQueue, static () => DispatcherQueueSequencer.Main);
            var offQueue = await RunOnNewThread(static () => DispatcherQueueSequencer.Main);

            await Assert.That(offQueue).IsSameReferenceAs(onQueue);
        }
        finally
        {
            await controller.ShutdownQueueAsync();
        }
    }

    /// <summary>Without a dispatcher queue there is nothing to bind, and nothing is cached.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task BindMainReturnsNullWithoutADispatcherQueue()
    {
        DispatcherQueueSequencer? slot = null;
        await Assert.That(DispatcherQueueSequencer.BindMain(ref slot, null)).IsNull();
        await Assert.That(slot).IsNull();
    }

    /// <summary>The first dispatcher queue bound stays bound.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task BindMainKeepsTheFirstBinding()
    {
        var firstController = DispatcherQueueController.CreateOnDedicatedThread();
        var secondController = DispatcherQueueController.CreateOnDedicatedThread();
        try
        {
            DispatcherQueueSequencer? slot = null;

            var bound = DispatcherQueueSequencer.BindMain(ref slot, firstController.DispatcherQueue);
            var rebound = DispatcherQueueSequencer.BindMain(ref slot, secondController.DispatcherQueue);

            await Assert.That(bound).IsNotNull();
            await Assert.That(bound!.DispatcherQueue).IsSameReferenceAs(firstController.DispatcherQueue);
            await Assert.That(slot).IsSameReferenceAs(bound);
            await Assert.That(rebound).IsSameReferenceAs(bound);
        }
        finally
        {
            await firstController.ShutdownQueueAsync();
            await secondController.ShutdownQueueAsync();
        }
    }

    /// <summary>The calling thread owns the sequencer exactly when it runs the dispatcher queue.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task CheckAccessFollowsTheDispatcherQueue()
    {
        var controller = DispatcherQueueController.CreateOnDedicatedThread();
        try
        {
            DispatcherQueueSequencer sequencer = new(controller.DispatcherQueue);

            await Assert.That(sequencer.CheckAccess()).IsFalse();
            await Assert.That(await RunOnQueue(controller.DispatcherQueue, sequencer.CheckAccess)).IsTrue();
        }
        finally
        {
            await controller.ShutdownQueueAsync();
        }
    }

    /// <summary>The per-queue lookup rejects a missing dispatcher queue.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ForRejectsNullDispatcherQueue() =>
        await Assert.That(static () => DispatcherQueueSequencer.For(null!)).ThrowsExactly<ArgumentNullException>();

    /// <summary>The lookup returns the bound main sequencer for its queue and one cached sequencer for any other.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ForCachesOneSequencerPerDispatcherQueue()
    {
        var mainController = DispatcherQueueController.CreateOnDedicatedThread();
        var otherController = DispatcherQueueController.CreateOnDedicatedThread();
        try
        {
            var other = otherController.DispatcherQueue;
            DispatcherQueueSequencer main = new(mainController.DispatcherQueue);

            var cached = DispatcherQueueSequencer.For(other, main);

            await Assert.That(DispatcherQueueSequencer.For(mainController.DispatcherQueue, main)).IsSameReferenceAs(main);
            await Assert.That(cached.DispatcherQueue).IsSameReferenceAs(other);
            await Assert.That(cached.Priority).IsEqualTo(DispatcherQueuePriority.Normal);
            await Assert.That(DispatcherQueueSequencer.For(other, null)).IsSameReferenceAs(cached);
            await Assert.That(DispatcherQueueSequencer.For(other)).IsSameReferenceAs(cached);
        }
        finally
        {
            await mainController.ShutdownQueueAsync();
            await otherController.ShutdownQueueAsync();
        }
    }

    /// <summary>Delayed work on a real dispatcher queue timer can be collected once its timer has fired.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [System.Diagnostics.CodeAnalysis.SuppressMessage(
        "Performance",
        "PSH1021:Remove this GC.Collect call",
        Justification = "The test checks that fired timers release their work, which only a forced collection can show.")]
    public async Task DelayedScheduleReleasesWorkAfterTheTimerFires()
    {
        const int Count = 200;
        var controller = DispatcherQueueController.CreateOnDedicatedThread();
        try
        {
            DispatcherQueueSequencer sequencer = new(controller.DispatcherQueue);
            TaskCompletionSource allRan = new(TaskCreationOptions.RunContinuationsAsynchronously);
            var payloads = ScheduleTrackedPayloads(sequencer, Count, allRan);

            await allRan.Task.WaitAsync(TimerWaitLimit);

            // Every posted work item has returned once a later queue item runs.
            _ = await RunOnQueue(controller.DispatcherQueue, static () => true);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            await Assert.That(payloads.Count(static payload => payload.IsAlive)).IsEqualTo(0);
        }
        finally
        {
            await controller.ShutdownQueueAsync();
        }
    }

    /// <summary>Chains of delayed work keep running while other threads add and remove WinRT event handlers.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DelayedScheduleKeepsRunningWhileOtherThreadsChangeEventHandlers()
    {
        const int Chains = 50;
        const int Rounds = 20;
        const int ChurnThreads = 4;
        var controller = DispatcherQueueController.CreateOnDedicatedThread();
        using CancellationTokenSource churn = new();
        var churners = new Task[ChurnThreads];
        for (var i = 0; i < churners.Length; i++)
        {
            churners[i] = Task.Run(() => ChurnTimerHandlers(controller.DispatcherQueue, churn.Token), CancellationToken.None);
        }

        try
        {
            DispatcherQueueSequencer sequencer = new(controller.DispatcherQueue);
            TaskCompletionSource allDone = new(TaskCreationOptions.RunContinuationsAsynchronously);
            var remaining = Chains;
            for (var i = 0; i < Chains; i++)
            {
                ScheduleChain(sequencer, Rounds, () =>
                {
                    if (Interlocked.Decrement(ref remaining) == 0)
                    {
                        allDone.SetResult();
                    }
                });
            }

            await allDone.Task.WaitAsync(TimerWaitLimit);
        }
        finally
        {
            await churn.CancelAsync();
            await Task.WhenAll(churners);
            await controller.ShutdownQueueAsync();
        }
    }

    /// <summary>Adds and removes a dispatcher queue timer handler in a loop, which takes CsWinRT's shared event lock.</summary>
    /// <param name="queue">The dispatcher queue that creates the timer.</param>
    /// <param name="cancellationToken">Stops the loop.</param>
    private static void ChurnTimerHandlers(DispatcherQueue queue, CancellationToken cancellationToken)
    {
        var timer = queue.CreateTimer();
        Windows.Foundation.TypedEventHandler<DispatcherQueueTimer, object> handler = static (_, _) => { };
        while (!cancellationToken.IsCancellationRequested)
        {
            timer.Tick += handler;
            timer.Tick -= handler;
        }
    }

    /// <summary>Schedules delayed work one millisecond ahead that schedules the next round when it runs.</summary>
    /// <param name="sequencer">The sequencer to schedule on.</param>
    /// <param name="rounds">The number of rounds left, including this one.</param>
    /// <param name="done">Called when the last round runs.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ScheduleChain(DispatcherQueueSequencer sequencer, int rounds, Action done) =>
        sequencer.Schedule(
            new RecordingWorkItem(() =>
            {
                if (rounds == 1)
                {
                    done();
                    return;
                }

                ScheduleChain(sequencer, rounds - 1, done);
            }),
            sequencer.Timestamp + (System.Diagnostics.Stopwatch.Frequency / MillisecondsPerSecond));

    /// <summary>Schedules delayed work items that each hold a payload, and tracks the payloads weakly.</summary>
    /// <param name="sequencer">The sequencer to schedule on.</param>
    /// <param name="count">The number of work items.</param>
    /// <param name="allRan">Completed when every work item has run.</param>
    /// <returns>Weak references to the payloads.</returns>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference[] ScheduleTrackedPayloads(DispatcherQueueSequencer sequencer, int count, TaskCompletionSource allRan)
    {
        var remaining = count;
        var payloads = new WeakReference[count];
        var dueTimestamp = sequencer.Timestamp + (System.Diagnostics.Stopwatch.Frequency / MillisecondsPerSecond);
        for (var i = 0; i < count; i++)
        {
            var payload = new byte[1024];
            payloads[i] = new(payload);
            sequencer.Schedule(
                new RecordingWorkItem(() =>
                {
                    GC.KeepAlive(payload);
                    if (Interlocked.Decrement(ref remaining) == 0)
                    {
                        allRan.SetResult();
                    }
                }),
                dueTimestamp);
        }

        return payloads;
    }

    /// <summary>Reads <see cref="DispatcherQueueSequencer.Current"/> twice on the calling thread.</summary>
    /// <returns>Both reads.</returns>
    private static (DispatcherQueueSequencer Sequencer, DispatcherQueueSequencer Repeat) CaptureCurrent() =>
        (DispatcherQueueSequencer.Current, DispatcherQueueSequencer.Current);

    /// <summary>Runs a function on a dispatcher queue's thread and returns its result or exception.</summary>
    /// <typeparam name="T">The result type.</typeparam>
    /// <param name="queue">The dispatcher queue whose thread runs the function.</param>
    /// <param name="func">The function to run.</param>
    /// <returns>The function's result.</returns>
    private static Task<T> RunOnQueue<T>(DispatcherQueue queue, Func<T> func)
    {
        TaskCompletionSource<T> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!queue.TryEnqueue(() => Complete(completion, func)))
        {
            completion.SetException(new InvalidOperationException("The dispatcher queue rejected the work."));
        }

        return completion.Task;
    }

    /// <summary>Runs a function on a fresh thread that has no dispatcher queue and returns its result or exception.</summary>
    /// <typeparam name="T">The result type.</typeparam>
    /// <param name="func">The function to run.</param>
    /// <returns>The function's result.</returns>
    private static Task<T> RunOnNewThread<T>(Func<T> func)
    {
        TaskCompletionSource<T> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Thread thread = new(() => Complete(completion, func));
        thread.Start();
        return completion.Task;
    }

    /// <summary>Completes a task with a function's result or exception.</summary>
    /// <typeparam name="T">The result type.</typeparam>
    /// <param name="completion">The task to complete.</param>
    /// <param name="func">The function to run.</param>
    private static void Complete<T>(TaskCompletionSource<T> completion, Func<T> func)
    {
        try
        {
            completion.SetResult(func());
        }
        catch (Exception ex)
        {
            completion.SetException(ex);
        }
    }

    /// <summary>Retains callbacks until they are explicitly delivered.</summary>
    private sealed class ManualDispatcher
    {
        /// <summary>Gets the queued drains.</summary>
        public Queue<DispatcherQueueHandler> Drains { get; } = new();

        /// <summary>Gets delayed work and requested timestamps.</summary>
        public Queue<(IWorkItem Item, long Due)> Delays { get; } = new();

        /// <summary>Gets or sets whether enqueue attempts succeed.</summary>
        public bool AcceptsPosts { get; set; } = true;

        /// <summary>Gets the most recently posted handler.</summary>
        public DispatcherQueueHandler? LastHandler { get; private set; }

        /// <summary>Gets the priority of the most recent post.</summary>
        public DispatcherQueuePriority LastPriority { get; private set; }

        /// <summary>Creates a sequencer using the retained callbacks.</summary>
        /// <returns>The sequencer.</returns>
        public DispatcherQueueSequencer Create() =>
            new(DispatcherQueuePriority.High, TryEnqueue, (item, due) => Delays.Enqueue((item, due)));

        /// <summary>Accepts or rejects a drain without executing it.</summary>
        /// <param name="priority">The requested priority.</param>
        /// <param name="handler">The drain callback.</param>
        /// <returns>Whether the callback was accepted.</returns>
        private bool TryEnqueue(DispatcherQueuePriority priority, DispatcherQueueHandler handler)
        {
            LastPriority = priority;
            LastHandler = handler;
            if (!AcceptsPosts)
            {
                return false;
            }

            Drains.Enqueue(handler);
            return true;
        }
    }

    /// <summary>Records execution and supports cancellation.</summary>
    /// <param name="action">The callback to run.</param>
    private sealed class RecordingWorkItem(Action action) : IWorkItem, IsDisposed
    {
        /// <inheritdoc/>
        public bool IsDisposed { get; private set; }

        /// <inheritdoc/>
        public void Dispose() => IsDisposed = true;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Execute() => action();
    }
}
