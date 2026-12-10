// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Primitives.Concurrency;

/// <summary>Provides built-in sequencers for scheduling work over time.</summary>
public static partial class Sequencer
{
    /// <summary>Determines whether a scheduled work item has been cancelled.</summary>
    /// <param name="item">Work item to inspect.</param>
    /// <returns><see langword="true"/> when the work item has been disposed.</returns>
    internal static bool IsCancelled(IWorkItem item) => item is IsDisposed disposable && disposable.IsDisposed;

    /// <summary>Invokes an action and returns an empty disposable.</summary>
    /// <param name="action">Action to invoke.</param>
    /// <returns>An empty disposable.</returns>
    internal static EmptyDisposable Invoke(Action action)
    {
        action();
        return EmptyDisposable.Instance;
    }

    /// <summary>Invokes a stateful action and returns an empty disposable.</summary>
    /// <typeparam name="TState">The type of the state.</typeparam>
    /// <param name="tuple">Tuple containing the state and action.</param>
    /// <returns>An empty disposable.</returns>
    internal static EmptyDisposable Invoke<TState>((TState State, Action<TState> Action) tuple)
    {
        tuple.Action(tuple.State);
        return EmptyDisposable.Instance;
    }

    /// <summary>Invokes a stateful disposable-returning action.</summary>
    /// <typeparam name="TState">The type of the state.</typeparam>
    /// <param name="tuple">Tuple containing the state and action.</param>
    /// <returns>The disposable returned by the action.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static IDisposable Invoke<TState>((TState State, Func<TState, IDisposable> Action) tuple) =>
        tuple.Action(tuple.State);

    /// <summary>Disposable work item used by closure-free stateful scheduler overloads.</summary>
    /// <typeparam name="TState">The scheduled state type.</typeparam>
    /// <param name="state">Scheduled state.</param>
    /// <param name="action">Scheduled action.</param>
    internal sealed class ActionWorkItem<TState>(TState state, Action<TState> action) : IWorkItem, IsDisposed
    {
        /// <summary>Scheduled state.</summary>
        private TState _state = state;

        /// <summary>The scheduled action. Taking it grants exclusive access to the state.</summary>
        private Action<TState>? _action = action;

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

            if (Interlocked.Exchange(ref _action, null) is not null)
            {
                _state = default!;
            }
        }

        /// <inheritdoc/>
        public void Execute()
        {
            var action = Interlocked.Exchange(ref _action, null);
            if (action is null)
            {
                return;
            }

            // Taking the action decides the race with Dispose. A Dispose that lands after this point is the documented
            // best-effort case and cannot stop the action.
            var state = _state;
            _state = default!;
            action(state);
        }
    }

    /// <summary>Disposable work item used by the compatibility delegate scheduler overloads.</summary>
    /// <typeparam name="TState">The scheduled state type.</typeparam>
    /// <param name="scheduler">The sequencer passed back to the scheduled action.</param>
    /// <param name="state">The scheduled state.</param>
    /// <param name="action">The scheduled action.</param>
    internal sealed class DelegateWorkItem<TState>(
        ISequencer scheduler,
        TState state,
        Func<ISequencer, TState, IDisposable> action) : IWorkItem, IsDisposed
    {
        /// <summary>The sequencer passed back to the scheduled action.</summary>
        private readonly ISequencer _scheduler = scheduler;

        /// <summary>The scheduled action. Taking it grants exclusive access to the state.</summary>
        private Func<ISequencer, TState, IDisposable>? _action = action;

        /// <summary>Scheduled state, cleared once executed or disposed.</summary>
        private TState _state = state;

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

            if (Interlocked.Exchange(ref _action, null) is not null)
            {
                _state = default!;
            }

            ReleaseResult();
        }

        /// <inheritdoc/>
        public void Execute()
        {
            var action = Interlocked.Exchange(ref _action, null);
            if (action is null)
            {
                return;
            }

            // Taking the action decides the race with Dispose. A Dispose that lands after this point is the documented
            // best-effort case, and ReleaseCanceledResult disposes whatever the action returns.
            var state = _state;
            _state = default!;
            var disposable = action(_scheduler, state) ?? EmptyDisposable.Instance;
            var previous = Interlocked.CompareExchange(ref _disposable, disposable, null);
            if (previous is not null)
            {
                disposable.Dispose();
                return;
            }

            ReleaseCanceledResult();
        }

        /// <summary>Releases the published result if the work item is cancelled.</summary>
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
    }

    /// <summary>Holds state for recursive action scheduling.</summary>
    internal sealed class RecursiveScheduleState : IDisposable
    {
        /// <summary>Sequencer used for recursive scheduling.</summary>
        private readonly ISequencer _scheduler;

        /// <summary>Recursive action supplied by the caller.</summary>
        private readonly Action<Action> _action;

        /// <summary>Guards handoff between scheduling and execution.</summary>
        private readonly Lock _gate = new();

        /// <summary>Cached delegate used to avoid recreating the recursive action.</summary>
        private readonly Action _recursiveAction;

        /// <summary>The pending scheduled work, disposed together when recursion is cancelled.</summary>
        private DisposableSet _scheduled;

        /// <summary>Initializes a new instance of the <see cref="RecursiveScheduleState"/> class.</summary>
        /// <param name="scheduler">Sequencer used for recursive scheduling.</param>
        /// <param name="action">Recursive action supplied by the caller.</param>
        public RecursiveScheduleState(ISequencer scheduler, Action<Action> action)
        {
            _scheduler = scheduler;
            _action = action;
            _recursiveAction = RunRecursiveAction;
            _scheduled = new();
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Dispose() => _scheduled.Dispose();

        /// <summary>Starts recursive scheduling.</summary>
        /// <returns>The disposable object used to cancel recursive work.</returns>
        internal RecursiveScheduleState Start()
        {
            _scheduled.Add(_scheduler.Schedule(_recursiveAction));
            return this;
        }

        /// <summary>Invokes the caller-provided recursive action.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void RunRecursiveAction() => _action(Reschedule);

        /// <summary>Schedules the next recursive action invocation.</summary>
        private void Reschedule()
        {
            RescheduleHandoff handoff = new();
            handoff.Disposable = _scheduler.Schedule(
                (Self: this, handoff),
                static (_, s) => s.Self.RunRescheduledWork(s.handoff));

            lock (_gate)
            {
                if (!handoff.IsDone)
                {
                    _scheduled.Add(handoff.Disposable);
                    handoff.IsAdded = true;
                }
            }
        }

        /// <summary>Reconciles the handoff with the scheduling call under the gate, then invokes the recursive action.</summary>
        /// <param name="handoff">The handoff shared with the scheduling call.</param>
        /// <returns>An empty disposable; the rescheduled work item needs no further cancellation.</returns>
        private EmptyDisposable RunRescheduledWork(RescheduleHandoff handoff)
        {
            lock (_gate)
            {
                if (handoff.IsAdded)
                {
                    _ = _scheduled.Remove(handoff.Disposable!);
                }
                else
                {
                    handoff.IsDone = true;
                }
            }

            RunRecursiveAction();
            return EmptyDisposable.Instance;
        }

        /// <summary>Carries the mutable handoff state shared between a rescheduled work item and its scheduling call.</summary>
        private sealed class RescheduleHandoff
        {
            /// <summary>Gets or sets the disposable returned for the rescheduled work item.</summary>
            public IDisposable? Disposable { get; set; }

            /// <summary>Gets or sets a value indicating whether the disposable was added to the collection.</summary>
            public bool IsAdded { get; set; }

            /// <summary>Gets or sets a value indicating whether the rescheduled work item has run.</summary>
            public bool IsDone { get; set; }
        }
    }
}
