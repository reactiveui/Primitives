// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Concurrency;

/// <summary>A sequencer that schedules work on the thread pool.</summary>
/// <seealso cref="ISequencer" />
[System.Diagnostics.DebuggerDisplay("ThreadPoolSequencer: IsDisposed = {IsDisposed}")]
public sealed class ThreadPoolSequencer : ISequencer, IDisposable
{
    /// <summary>Gets the shared thread-pool scheduler instance.</summary>
    public static readonly ThreadPoolSequencer Instance = new();

    /// <summary>Cached queue callback for immediate work.</summary>
    private static readonly WaitCallback ImmediateCallback = static state => ExecuteQueued((IWorkItem)state!);

    /// <summary>Cached callback that runs delayed work under the execution context its caller scheduled it from.</summary>
    private static readonly ContextCallback DelayedCallback = static state => ExecuteQueued((IWorkItem)state!);

    /// <summary>Guards access to delayed work.</summary>
    private readonly Lock _gate = new();

    /// <summary>Pending delayed work, ordered by monotonic due timestamp.</summary>
    private readonly PriorityQueue<TimedWorkItem> _queue = new();

    /// <summary>The clock supplying time and the delay timer.</summary>
    private readonly SequencerClock _clock;

    /// <summary>Reads the monotonic clock used by the delay queue.</summary>
    private readonly Func<long> _timestamp;

    /// <summary>Queues an immediate callback.</summary>
    private readonly Action<WaitCallback, object> _queueImmediate;

    /// <summary>Updates the delay timer.</summary>
    private readonly Action<TimeSpan> _changeTimer;

    /// <summary>Whether work runs under the execution context of the caller that scheduled it.</summary>
    private readonly bool _flowExecutionContext;

    /// <summary>Single timer owned by the sequencer for all delayed work, created when the first delayed item arrives.</summary>
    private ITimer? _timer;

    /// <summary>Non-zero after disposal; writes hold the gate, and immediate scheduling reads without it.</summary>
    private int _isDisposed;

    /// <summary>Initializes a new instance of the <see cref="ThreadPoolSequencer"/> class that reads time and arms its delay timer through a <see cref="TimeProvider"/>.</summary>
    /// <param name="timeProvider">The provider supplying the current time, timestamps and the delay timer.</param>
    /// <exception cref="ArgumentNullException"><paramref name="timeProvider"/> is <see langword="null"/>.</exception>
    /// <remarks>Work runs under the execution context of the caller that scheduled it.</remarks>
    public ThreadPoolSequencer(TimeProvider timeProvider)
        : this(new SequencerClock(timeProvider), null, flowExecutionContext: true)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="ThreadPoolSequencer"/> class that reads time and arms its delay timer through a <see cref="TimeProvider"/>.</summary>
    /// <param name="timeProvider">The provider supplying the current time, timestamps and the delay timer.</param>
    /// <param name="flowExecutionContext">
    /// <see langword="true"/> to run work under the execution context of the caller that scheduled it, so its
    /// <c>AsyncLocal</c> values and impersonated identity apply; <see langword="false"/> to run work without the caller's
    /// context, which skips capturing and restoring it for each item.
    /// </param>
    /// <exception cref="ArgumentNullException"><paramref name="timeProvider"/> is <see langword="null"/>.</exception>
    public ThreadPoolSequencer(TimeProvider timeProvider, bool flowExecutionContext)
        : this(new SequencerClock(timeProvider), null, flowExecutionContext)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="ThreadPoolSequencer"/> class; callers use <see cref="Instance"/>.</summary>
    internal ThreadPoolSequencer()
        : this(SequencerClock.Default, null, flowExecutionContext: true)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="ThreadPoolSequencer"/> class.</summary>
    /// <param name="timeProvider">The provider supplying the current time, timestamps and the delay timer.</param>
    /// <param name="queueImmediate">Queues an immediate callback.</param>
    internal ThreadPoolSequencer(TimeProvider timeProvider, Action<WaitCallback, object> queueImmediate)
        : this(new SequencerClock(timeProvider), queueImmediate, flowExecutionContext: true)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="ThreadPoolSequencer"/> class that shares an existing clock.</summary>
    /// <param name="clock">The clock supplying time and the delay timer.</param>
    internal ThreadPoolSequencer(SequencerClock clock)
        : this(clock, null, flowExecutionContext: true)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="ThreadPoolSequencer"/> class.</summary>
    /// <param name="timestamp">Reads the monotonic clock.</param>
    /// <param name="queueImmediate">Queues an immediate callback.</param>
    /// <param name="changeTimer">Updates the delay timer.</param>
    internal ThreadPoolSequencer(
        Func<long> timestamp,
        Action<WaitCallback, object> queueImmediate,
        Action<TimeSpan> changeTimer)
    {
        _clock = SequencerClock.Default;
        _timestamp = timestamp;
        _queueImmediate = queueImmediate;
        _changeTimer = changeTimer;
        _flowExecutionContext = true;
    }

    /// <summary>Initializes a new instance of the <see cref="ThreadPoolSequencer"/> class.</summary>
    /// <param name="clock">The clock supplying time and the delay timer.</param>
    /// <param name="queueImmediate">Queues an immediate callback, or <see langword="null"/> to queue on the thread pool.</param>
    /// <param name="flowExecutionContext">Whether work runs under the execution context of the caller that scheduled it.</param>
    internal ThreadPoolSequencer(SequencerClock clock, Action<WaitCallback, object>? queueImmediate, bool flowExecutionContext)
    {
        _clock = clock;
        _timestamp = clock.GetTimestamp;
        _flowExecutionContext = flowExecutionContext;
        _queueImmediate = queueImmediate ?? SelectQueue(flowExecutionContext);
        _changeTimer = ChangeTimer;
    }

    /// <summary>Gets the scheduler's notion of current time.</summary>
    public DateTimeOffset Now => _clock.GetUtcNow();

    /// <summary>Gets the scheduler's monotonic timestamp.</summary>
    public long Timestamp => _timestamp();

    /// <summary>Gets a value indicating whether the sequencer has been disposed.</summary>
    private bool IsDisposed => Volatile.Read(ref _isDisposed) != 0;

    /// <summary>Schedules a work item to be executed through the thread pool.</summary>
    /// <param name="item">Work item to execute.</param>
    /// <exception cref="ArgumentExceptionHelper"><paramref name="item"/> is <see langword="null"/>.</exception>
    /// <exception cref="ObjectDisposedException">The sequencer has been disposed.</exception>
    public void Schedule(IWorkItem item)
    {
        ArgumentExceptionHelper.ThrowIfNull(item);
        ObjectDisposedExceptionHelper.ThrowIf(IsDisposed, this);

        _queueImmediate(ImmediateCallback, item);
    }

    /// <summary>Schedules a work item to be executed through the thread pool at a monotonic timestamp.</summary>
    /// <param name="item">Work item to execute.</param>
    /// <param name="dueTimestamp">Absolute monotonic timestamp at which to execute the item.</param>
    /// <exception cref="ArgumentExceptionHelper"><paramref name="item"/> is <see langword="null"/>.</exception>
    /// <exception cref="ObjectDisposedException">The sequencer has been disposed.</exception>
    public void Schedule(IWorkItem item, long dueTimestamp)
    {
        ArgumentExceptionHelper.ThrowIfNull(item);

        if (dueTimestamp <= Timestamp)
        {
            Schedule(item);
            return;
        }

        lock (_gate)
        {
            ObjectDisposedExceptionHelper.ThrowIf(IsDisposed, this);

            // Each item keeps the context of the caller that scheduled it. The shared timer that fires it is created
            // without any caller's context, so one caller's values never reach another caller's work.
            _queue.Enqueue(new(item, dueTimestamp, _flowExecutionContext ? ExecutionContext.Capture() : null));
            ArmTimerNoLock();
        }
    }

    /// <summary>Cancels pending delayed work and rejects further scheduling, allowing work already picked up by the thread pool to finish.</summary>
    public void Dispose()
    {
        lock (_gate)
        {
            if (IsDisposed)
            {
                return;
            }

            Volatile.Write(ref _isDisposed, 1);
            _timer?.Dispose();
            ReleaseQueuedNoLock();
        }
    }

    /// <summary>Runs due delayed work.</summary>
    internal void RunDue()
    {
        while (true)
        {
            TimedWorkItem next;
            lock (_gate)
            {
                if (!TryDequeueDueNoLock(out next))
                {
                    ArmTimerNoLock();
                    return;
                }
            }

            ExecuteDelayed(next);
        }
    }

    /// <summary>Queues the runtime callback on the thread pool under the calling thread's execution context.</summary>
    /// <param name="callback">The callback to queue.</param>
    /// <param name="state">The callback state.</param>
    /// <remarks>
    /// The caller's context flows so <c>AsyncLocal</c> values and an impersonated identity reach the work, as they do
    /// for any other thread-pool work item.
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void QueueOnThreadPool(WaitCallback callback, object state) =>
        _ = ThreadPool.QueueUserWorkItem(callback, state);

    /// <summary>Queues the runtime callback on the thread pool without the calling thread's execution context.</summary>
    /// <param name="callback">The callback to queue.</param>
    /// <param name="state">The callback state.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void QueueOnThreadPoolWithoutContext(WaitCallback callback, object state) =>
        _ = ThreadPool.UnsafeQueueUserWorkItem(callback, state);

    /// <summary>Picks how immediate work is queued on the thread pool.</summary>
    /// <param name="flowExecutionContext">Whether the caller's execution context flows to the work.</param>
    /// <returns>The queueing callback.</returns>
    /// <remarks>Each method group converts at one site, so the compiler caches one delegate for each and every sequencer reuses it.</remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Action<WaitCallback, object> SelectQueue(bool flowExecutionContext) =>
        flowExecutionContext ? QueueOnThreadPool : QueueOnThreadPoolWithoutContext;

    /// <summary>Runs delayed work under the execution context of the caller that scheduled it.</summary>
    /// <param name="item">The due work item.</param>
    /// <remarks>A caller that suppressed flow when it scheduled has no captured context, so its work runs without one.</remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ExecuteDelayed(TimedWorkItem item)
    {
        if (item.Context is null)
        {
            ExecuteQueued(item.Item);
            return;
        }

        ExecutionContext.Run(item.Context, DelayedCallback, item.Item);
    }

    /// <summary>Executes the work item unless it has been cancelled.</summary>
    /// <param name="item">Work item to execute.</param>
    private static void ExecuteQueued(IWorkItem item)
    {
        if (Sequencer.IsCancelled(item))
        {
            return;
        }

        item.Execute();
    }

    /// <summary>Attempts to dequeue the next due item.</summary>
    /// <param name="item">The dequeued item.</param>
    /// <returns><see langword="true"/> when an item was dequeued.</returns>
    private bool TryDequeueDueNoLock(out TimedWorkItem item)
    {
        while (_queue.Count > 0)
        {
            var next = _queue.Peek();
            if (Sequencer.IsCancelled(next.Item))
            {
                _ = _queue.Dequeue();
                continue;
            }

            if (next.DueTimestamp > Timestamp)
            {
                item = default;
                return false;
            }

            item = _queue.Dequeue();
            return true;
        }

        item = default;
        return false;
    }

    /// <summary>Cancels and drops every queued delayed item, disposing each so its caller's handle is released.</summary>
    private void ReleaseQueuedNoLock()
    {
        while (_queue.TryDequeue(out var pending))
        {
            if (pending.Item is IDisposable cancellable)
            {
                cancellable.Dispose();
            }
        }
    }

    /// <summary>Arms the owned timer for the current queue head.</summary>
    private void ArmTimerNoLock()
    {
        if (IsDisposed)
        {
            return;
        }

        while (_queue.Count > 0 && Sequencer.IsCancelled(_queue.Peek().Item))
        {
            _ = _queue.Dequeue();
        }

        if (_queue.Count == 0)
        {
            _changeTimer(Timeout.InfiniteTimeSpan);
            return;
        }

        _changeTimer(Sequencer.TimeUntil(_queue.Peek().DueTimestamp, Timestamp));
    }

    /// <summary>Arms the delay timer, creating it disarmed on first use.</summary>
    /// <param name="dueTime">The remaining delay.</param>
    private void ChangeTimer(TimeSpan dueTime)
    {
        _timer ??= _clock.CreateTimer(
            static state => ((ThreadPoolSequencer)state!).RunDue(),
            this,
            Timeout.InfiniteTimeSpan,
            Timeout.InfiniteTimeSpan);
        _ = _timer.Change(dueTime, Timeout.InfiniteTimeSpan);
    }

    /// <summary>Delayed thread-pool work item queued in the sequencer heap.</summary>
    internal readonly struct TimedWorkItem : IComparable<TimedWorkItem>, IEquatable<TimedWorkItem>
    {
        /// <summary>Initializes a new instance of the <see cref="TimedWorkItem"/> struct.</summary>
        /// <param name="item">The scheduled item.</param>
        /// <param name="dueTimestamp">Absolute monotonic due timestamp.</param>
        /// <param name="context">The scheduling caller's execution context, or <see langword="null"/> when its flow was suppressed.</param>
        public TimedWorkItem(IWorkItem item, long dueTimestamp, ExecutionContext? context)
        {
            Item = item;
            DueTimestamp = dueTimestamp;
            Context = context;
        }

        /// <summary>Gets the scheduled item.</summary>
        internal IWorkItem Item { get; }

        /// <summary>Gets the monotonic due timestamp.</summary>
        internal long DueTimestamp { get; }

        /// <summary>Gets the scheduling caller's execution context, or <see langword="null"/> when its flow was suppressed.</summary>
        internal ExecutionContext? Context { get; }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int CompareTo(TimedWorkItem other) => DueTimestamp.CompareTo(other.DueTimestamp);

        /// <inheritdoc/>
        public bool Equals(TimedWorkItem other) =>
            ReferenceEquals(Item, other.Item) && DueTimestamp == other.DueTimestamp;

        /// <inheritdoc/>
        public override bool Equals(object? obj) =>
            obj is TimedWorkItem other && Equals(other);

        /// <inheritdoc/>
        public override int GetHashCode() =>
            unchecked((RuntimeHelpers.GetHashCode(Item) * 397) ^ DueTimestamp.GetHashCode());
    }

    /// <summary>Runs an action with its state and releases its result if canceled during execution.</summary>
    /// <typeparam name="TState">The scheduled state type.</typeparam>
    /// <param name="owner">The owning sequencer.</param>
    /// <param name="state">The scheduled state.</param>
    /// <param name="action">The scheduled action.</param>
    internal sealed class ScheduledWorkItem<TState>(
        ThreadPoolSequencer owner,
        TState state,
        Func<ISequencer, TState, IDisposable> action) : IWorkItem, IsDisposed
    {
        /// <summary>Owning sequencer.</summary>
        [SuppressMessage(
            "Usage",
            "CA2213:Disposable fields should be disposed",
            Justification = "The sequencer that queued this work item is not a resource the work item owns.")]
        private readonly ThreadPoolSequencer _owner = owner;

        /// <summary>Scheduled state.</summary>
        private readonly TState _state = state;

        /// <summary>Scheduled action.</summary>
        private readonly Func<ISequencer, TState, IDisposable> _action = action;

        /// <summary>Disposable returned by the scheduled action after it starts.</summary>
        private IDisposable? _disposable;

        /// <summary>Tracks cancellation.</summary>
        private int _isDisposed;

        /// <inheritdoc/>
        public bool IsDisposed => Volatile.Read(ref _isDisposed) != 0;

        /// <inheritdoc/>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _isDisposed, 1) != 0)
            {
                return;
            }

            ReleaseResult();
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Execute() => Run();

        /// <summary>Queues the work item for immediate execution.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void Queue() => _owner.Schedule(this);

        /// <summary>Queues the work item for delayed execution.</summary>
        /// <param name="dueTime">The normalized due time.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void Queue(TimeSpan dueTime) =>
            _owner.Schedule(this, Sequencer.AddTimestamp(_owner.Timestamp, dueTime));

        /// <summary>Releases a published result if cancellation owns the work item.</summary>
        internal void ReleaseCanceledResult()
        {
            if (!IsDisposed)
            {
                return;
            }

            ReleaseResult();
        }

        /// <summary>Takes and disposes the published result, leaving the empty disposable in its place.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ReleaseResult() => Interlocked.Exchange(ref _disposable, EmptyDisposable.Instance)?.Dispose();

        /// <summary>Runs scheduled work.</summary>
        private void Run()
        {
            if (IsDisposed)
            {
                return;
            }

            var disposable = _action(_owner, _state) ?? EmptyDisposable.Instance;
            var previous = Interlocked.CompareExchange(ref _disposable, disposable, null);
            if (previous is not null)
            {
                disposable.Dispose();
                return;
            }

            ReleaseCanceledResult();
        }
    }
}
