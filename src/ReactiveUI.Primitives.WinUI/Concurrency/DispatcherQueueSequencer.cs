// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using Microsoft.UI.Dispatching;
using ReactiveUI.Primitives.Advanced;

namespace ReactiveUI.Primitives.Concurrency;

/// <summary>WinUI dispatcher queue sequencer that coalesces scheduled work through a <see cref="DispatcherQueue"/>.</summary>
/// <remarks>Callbacks run in posted dispatcher queue batches without inline reentrancy; cancellation suppresses unstarted work.</remarks>
/// <seealso cref="ISequencer" />
[System.Diagnostics.DebuggerDisplay("DispatcherQueueSequencer")]
public sealed class DispatcherQueueSequencer : ISequencer, IThreadAffineSequencer
{
    /// <summary>The sequencer created for each dispatcher queue other than <see cref="Main"/>'s, kept while its queue lives.</summary>
    private static readonly ConditionalWeakTable<DispatcherQueue, DispatcherQueueSequencer> ByDispatcherQueue = new();

    /// <summary>The shared main-thread sequencer, set once a UI thread first reads it.</summary>
    private static DispatcherQueueSequencer? _main;

    /// <summary>The sequencer for the calling thread's dispatcher queue, cached per thread.</summary>
    [ThreadStatic]
    private static DispatcherQueueSequencer? _current;

    /// <summary>Enqueues a callback on the dispatcher queue, or through the test hook.</summary>
    private readonly Func<DispatcherQueuePriority, DispatcherQueueHandler, bool> _tryEnqueue;

    /// <summary>Coalescing dispatch engine.</summary>
    private DispatchSequencerState _state;

    /// <summary>Cached dispatcher queue handler used for the drain.</summary>
    [System.Diagnostics.CodeAnalysis.SuppressMessage(
        "Maintainability",
        "SST1422:Move this field into the method that uses it",
        Justification = "The handler delegate is cached across every post, so it cannot be a method local.")]
    private DispatcherQueueHandler? _handler;

    /// <summary>Initializes a new instance of the <see cref="DispatcherQueueSequencer"/> class.</summary>
    /// <param name="dispatcherQueue">The dispatcher queue used to marshal work to the UI thread.</param>
    /// <exception cref="ArgumentNullException"><paramref name="dispatcherQueue"/> is <see langword="null"/>.</exception>
    public DispatcherQueueSequencer(DispatcherQueue dispatcherQueue)
        : this(dispatcherQueue, DispatcherQueuePriority.Normal)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="DispatcherQueueSequencer"/> class.</summary>
    /// <param name="dispatcherQueue">The dispatcher queue used to marshal work to the UI thread.</param>
    /// <param name="priority">Dispatcher queue priority used for posted drains.</param>
    /// <exception cref="ArgumentNullException"><paramref name="dispatcherQueue"/> is <see langword="null"/>.</exception>
    public DispatcherQueueSequencer(DispatcherQueue dispatcherQueue, DispatcherQueuePriority priority)
    {
        DispatcherQueue = dispatcherQueue ?? throw new ArgumentNullException(nameof(dispatcherQueue));
        Priority = priority;
        _tryEnqueue = DispatcherQueue.TryEnqueue;
        _state = new(this, Post, RunDrain, ScheduleDelayed);
    }

    /// <summary>Initializes a new instance of the <see cref="DispatcherQueueSequencer"/> class.</summary>
    /// <param name="priority">Priority passed to the enqueue callback.</param>
    /// <param name="tryEnqueue">Attempts to enqueue each drain.</param>
    /// <param name="scheduleDelayed">Schedules delayed work.</param>
    internal DispatcherQueueSequencer(
        DispatcherQueuePriority priority,
        Func<DispatcherQueuePriority, DispatcherQueueHandler, bool> tryEnqueue,
        Action<IWorkItem, long> scheduleDelayed)
    {
        DispatcherQueue = null!;
        Priority = priority;
        _tryEnqueue = tryEnqueue;
        _state = new(this, Post, RunDrain, scheduleDelayed);
    }

    /// <summary>Gets the shared sequencer for the WinUI main (UI) thread.</summary>
    /// <exception cref="InvalidOperationException">Main is not bound yet and the calling thread has no dispatcher queue.</exception>
    /// <remarks>
    /// WinUI has no dispatcher queue that any thread can reach, so the first read from a UI thread binds Main to that
    /// thread's dispatcher queue. After that, every thread gets the same sequencer. A read from a thread without a
    /// dispatcher queue before then throws, and nothing is cached, so a later read from the UI thread still binds.
    /// </remarks>
    public static DispatcherQueueSequencer Main =>
        Volatile.Read(ref _main) ?? BindMainOrThrow(ref _main, DispatcherQueue.GetForCurrentThread());

    /// <summary>Gets the sequencer for the calling thread's dispatcher queue.</summary>
    /// <exception cref="InvalidOperationException">The calling thread has no dispatcher queue.</exception>
    /// <remarks>
    /// Cached per thread, for applications that run UI on more than one thread. Never creates a dispatcher queue: a
    /// thread that has none cannot run the scheduled work.
    /// </remarks>
    public static DispatcherQueueSequencer Current =>
        _current ??= new(DispatcherQueue.GetForCurrentThread() ?? throw NoDispatcherQueue());

    /// <summary>Gets the dispatcher queue used to marshal work to the UI thread.</summary>
    public DispatcherQueue DispatcherQueue { get; }

    /// <summary>Gets the dispatcher queue priority used for posted drains.</summary>
    public DispatcherQueuePriority Priority { get; }

    /// <inheritdoc/>
    public DateTimeOffset Now => DispatchSequencerState.Now;

    /// <inheritdoc/>
    public long Timestamp => DispatchSequencerState.Timestamp;

    /// <summary>Returns the sequencer for <paramref name="dispatcherQueue"/>, created once per dispatcher queue.</summary>
    /// <param name="dispatcherQueue">The dispatcher queue whose thread runs the scheduled work.</param>
    /// <returns>
    /// <see cref="Main"/> once it is bound to <paramref name="dispatcherQueue"/>; otherwise one sequencer per dispatcher queue at
    /// <see cref="DispatcherQueuePriority.Normal"/>, kept while the queue lives.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="dispatcherQueue"/> is <see langword="null"/>.</exception>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static DispatcherQueueSequencer For(DispatcherQueue dispatcherQueue) => For(dispatcherQueue, Volatile.Read(ref _main));

    /// <summary>Returns whether the calling thread owns <see cref="DispatcherQueue"/>.</summary>
    /// <returns><see langword="true"/> when the calling thread may run work for this sequencer inline.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool CheckAccess() => DispatcherQueue.HasThreadAccess;

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Schedule(IWorkItem item) => _state.Schedule(item);

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Schedule(IWorkItem item, long dueTimestamp) => _state.Schedule(item, dueTimestamp);

    /// <summary>Returns <paramref name="main"/> when it runs on <paramref name="dispatcherQueue"/>, and otherwise the cached sequencer for it.</summary>
    /// <param name="dispatcherQueue">The dispatcher queue whose thread runs the scheduled work.</param>
    /// <param name="main">The shared main-thread sequencer, or <see langword="null"/> while it is unbound.</param>
    /// <returns>The sequencer for <paramref name="dispatcherQueue"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="dispatcherQueue"/> is <see langword="null"/>.</exception>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static DispatcherQueueSequencer For(DispatcherQueue dispatcherQueue, DispatcherQueueSequencer? main) =>
        SequencerLookup.MainFor(dispatcherQueue, main, main?.DispatcherQueue)
            ?? ByDispatcherQueue.GetValue(dispatcherQueue, static owner => new(owner));

    /// <summary>Caches the shared main-thread sequencer for a dispatcher queue, keeping the first one bound.</summary>
    /// <param name="slot">The field that holds the shared sequencer.</param>
    /// <param name="dispatcherQueue">The calling thread's dispatcher queue, or <see langword="null"/> when it has none.</param>
    /// <returns>The shared sequencer, or <see langword="null"/> when <paramref name="dispatcherQueue"/> is <see langword="null"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static DispatcherQueueSequencer? BindMain(ref DispatcherQueueSequencer? slot, DispatcherQueue? dispatcherQueue) =>
        SequencerLookup.BindMain(ref slot, dispatcherQueue, static key => new DispatcherQueueSequencer(key));

    /// <summary>Binds the shared sequencer to <paramref name="dispatcherQueue"/>, or throws when the calling thread has none.</summary>
    /// <param name="slot">The field that holds the shared sequencer.</param>
    /// <param name="dispatcherQueue">The calling thread's dispatcher queue, or <see langword="null"/> when it has none.</param>
    /// <returns>The shared sequencer.</returns>
    /// <exception cref="InvalidOperationException">Nothing is bound and <paramref name="dispatcherQueue"/> is <see langword="null"/>.</exception>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static DispatcherQueueSequencer BindMainOrThrow(ref DispatcherQueueSequencer? slot, DispatcherQueue? dispatcherQueue) =>
        BindMain(ref slot, dispatcherQueue) ?? throw NoDispatcherQueue();

    /// <summary>Creates the error for a thread that has no dispatcher queue.</summary>
    /// <returns>The exception to throw.</returns>
    internal static InvalidOperationException NoDispatcherQueue() =>
        new("The calling thread has no WinUI dispatcher queue. Use DispatcherQueueSequencer.Main or Current from a UI thread.");

    /// <summary>Marshals the cached drain callback through the dispatcher queue.</summary>
    /// <param name="drain">The drain callback.</param>
    /// <returns><see langword="true"/> when the drain was enqueued.</returns>
    /// <exception cref="InvalidOperationException">The dispatcher queue rejected the work.</exception>
    private bool Post(Action drain)
    {
        _handler ??= drain.Invoke;
        if (Enqueue(_handler))
        {
            return true;
        }

        throw new InvalidOperationException("The dispatcher queue is no longer accepting work.");
    }

    /// <summary>Enqueues a callback on the dispatcher queue, through the test hook when one was supplied.</summary>
    /// <param name="handler">The callback to enqueue.</param>
    /// <returns>Whether the dispatcher queue accepted the callback.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool Enqueue(DispatcherQueueHandler handler) => _tryEnqueue(Priority, handler);

    /// <summary>Runs delayed work on the dispatcher thread once its due time passes.</summary>
    /// <param name="item">Work item to execute at the due time.</param>
    /// <param name="dueTimestamp">Absolute monotonic timestamp at which to execute the item.</param>
    /// <remarks>
    /// Excluded from coverage: this arms a real thread-pool timer, which only the real dispatcher path uses. A test has to
    /// wait for it to fire with a time limit, which fails at random on a busy CI machine.
    /// </remarks>
    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ScheduleDelayed(IWorkItem item, long dueTimestamp) =>
        DelayedWorkTimer.Create(this, item).Start(DispatchSequencerState.DelayUntil(dueTimestamp));

    /// <summary>Runs one queued batch on the coalescing engine.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void RunDrain() => _state.RunDrain();

    /// <summary>Waits on a thread pool timer, then posts one delayed work item to the dispatcher queue.</summary>
    internal sealed class DelayedWorkTimer : IDisposable
    {
        /// <summary>The sequencer whose dispatcher queue runs the work item.</summary>
        private readonly DispatcherQueueSequencer _owner;

        /// <summary>The work item to run.</summary>
        private readonly IWorkItem _item;

        /// <summary>The timer that waits for the due time.</summary>
        private readonly Timer _timer;

        /// <summary>Initializes a new instance of the <see cref="DelayedWorkTimer"/> class.</summary>
        /// <param name="owner">The sequencer whose dispatcher queue runs the work item.</param>
        /// <param name="item">The work item to run.</param>
        /// <param name="timer">The disarmed timer that waits for the due time.</param>
        private DelayedWorkTimer(DispatcherQueueSequencer owner, IWorkItem item, Timer timer)
        {
            _owner = owner;
            _item = item;
            _timer = timer;
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Dispose() => _timer.Dispose();

        /// <summary>Creates a delayed work timer whose timer is not yet armed.</summary>
        /// <param name="owner">The sequencer whose dispatcher queue runs the work item.</param>
        /// <param name="item">The work item to run.</param>
        /// <returns>The delayed work timer; call <see cref="Start"/> to arm it.</returns>
        internal static DelayedWorkTimer Create(DispatcherQueueSequencer owner, IWorkItem item)
        {
            // Not a DispatcherQueueTimer: adding or removing its Tick handler takes the one process-wide lock CsWinRT
            // uses for every WinRT event. The UI thread pumps messages while it waits for that lock, and a nested tick
            // that needs the same lock then deadlocks the thread.
            // Created disarmed, so the box holds the finished object before the callback can run.
            StrongBox<DelayedWorkTimer?> box = new();
            Timer timer = new(static state => ((StrongBox<DelayedWorkTimer?>)state!).Value!.OnElapsed(), box, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            box.Value = new(owner, item, timer);
            return box.Value;
        }

        /// <summary>Starts waiting to post the work item.</summary>
        /// <param name="delay">The time to wait.</param>
        /// <remarks>
        /// Excluded from coverage: this arms a real thread-pool timer. A test has to wait for it to fire with a time limit,
        /// which fails at random on a busy CI machine. What the timer does when it fires is covered through <see cref="OnElapsed"/>.
        /// </remarks>
        [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void Start(TimeSpan delay) => _ = _timer.Change(delay, Timeout.InfiniteTimeSpan);

        /// <summary>Releases the timer and posts the work item to the dispatcher queue.</summary>
        /// <remarks>Internal so a test can run the timer callback without waiting on a real timer.</remarks>
        internal void OnElapsed()
        {
            Dispose();

            // A queue that has shut down rejects the post, and its thread can no longer run the work.
            _ = _owner.Enqueue(Run);
        }

        /// <summary>Runs the work item unless it was cancelled.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void Run() => DispatchSequencerState.RunIfActive(_item);
    }
}
