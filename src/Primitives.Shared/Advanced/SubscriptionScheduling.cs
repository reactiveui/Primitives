// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Reactive.Advanced;
#else
namespace ReactiveUI.Primitives.Advanced;
#endif

/// <summary>Preserves trampoline order when subscribing during a current-thread drain.</summary>
internal static class SubscriptionScheduling
{
    /// <summary>Subscribes inline when the current-thread sequencer is idle, otherwise queues the subscription on it.</summary>
    /// <typeparam name="TState">The type of the state passed to the subscribe callback.</typeparam>
    /// <param name="state">The state carried to <paramref name="subscribe"/>.</param>
    /// <param name="subscribe">Performs the subscription and returns it.</param>
    /// <returns>The subscription, or a placeholder that receives it once the queued work runs.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static IDisposable OnCurrentThread<TState>(TState state, Func<TState, IDisposable> subscribe) =>
        CurrentThreadSequencer.RunTrampoline(state, subscribe);

    /// <summary>
    /// Subscribes inline unless the subscription must run on the current-thread sequencer and that sequencer is busy,
    /// in which case it queues the subscription on it.
    /// </summary>
    /// <typeparam name="TState">The type of the state passed to the subscribe callback.</typeparam>
    /// <param name="requiresCurrentThread">Whether the source must be subscribed on the current-thread sequencer.</param>
    /// <param name="state">The state carried to <paramref name="subscribe"/>.</param>
    /// <param name="subscribe">Performs the subscription and returns it.</param>
    /// <returns>The subscription, or a placeholder that receives it once the queued work runs.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static IDisposable NowOrOnTrampoline<TState>(bool requiresCurrentThread, TState state, Func<TState, IDisposable> subscribe) =>
        !requiresCurrentThread || !CurrentThreadSequencer.IsScheduleRequired
            ? subscribe(state)
            : CurrentThreadSequencer.RunTrampoline(state, subscribe);

    /// <summary>Runs <paramref name="run"/> inline on the immediate sequencer, otherwise schedules it on <paramref name="sequencer"/>.</summary>
    /// <typeparam name="TState">The type of the state passed to the scheduled work.</typeparam>
    /// <param name="sequencer">The sequencer that runs the work.</param>
    /// <param name="state">The state carried to <paramref name="run"/>.</param>
    /// <param name="run">The work to run, which emits to the downstream observer.</param>
    /// <returns>A disposable that cancels the scheduled work, best effort.</returns>
    internal static IDisposable RunOn<TState>(ISequencer sequencer, TState state, Action<TState> run)
    {
        if (sequencer.IsImmediate)
        {
            run(state);
            return EmptyDisposable.Instance;
        }

        return NowOrOnTrampoline(
            sequencer == Sequencer.CurrentThread,
            (sequencer, state, run),
            static s => s.sequencer.Schedule(s.state, s.run));
    }
}
