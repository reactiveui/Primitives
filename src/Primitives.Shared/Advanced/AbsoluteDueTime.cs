// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Reactive.Advanced;
#else
namespace ReactiveUI.Primitives.Advanced;
#endif

/// <summary>Subscribes operators that wait until an absolute time by converting it to a delay at subscription.</summary>
internal static class AbsoluteDueTime
{
    /// <summary>Converts <paramref name="dueTime"/> to a delay from now and subscribes the relative-time signal.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="source">The source sequence.</param>
    /// <param name="dueTime">The absolute time to wait for.</param>
    /// <param name="scheduler">The sequencer whose clock and timers are used.</param>
    /// <param name="observer">The observer to subscribe.</param>
    /// <param name="relative">Creates the relative-time signal for a source that is not an integer range.</param>
    /// <returns>The subscription.</returns>
    internal static IDisposable Subscribe<T>(
        IObservable<T> source,
        DateTimeOffset dueTime,
        ISequencer scheduler,
        IObserver<T> observer,
        Func<IObservable<T>, TimeSpan, ISequencer, IObservable<T>> relative)
    {
        var delay = Sequencer.Normalize(dueTime - scheduler.Now);
        return source is RangeSignal range && typeof(T) == typeof(int)
            ? new ShiftedRangeSignal<T>(range, delay, scheduler).Subscribe(observer)
            : relative(source, delay, scheduler).Subscribe(observer);
    }
}
