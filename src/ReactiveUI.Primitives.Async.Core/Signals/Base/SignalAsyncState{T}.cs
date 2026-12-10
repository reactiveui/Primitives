// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Collections.Immutable;

namespace ReactiveUI.Primitives.Async.Signals;

/// <summary>Mutable state for a completing async signal.</summary>
/// <typeparam name="T">The observed value type.</typeparam>
internal sealed class SignalAsyncState<T>
{
    /// <summary>Guards the observer list and the completion result against concurrent mutation.</summary>
    private readonly Lock _gate = new();

    /// <summary>Gets or sets the currently subscribed observers.</summary>
    internal ImmutableArray<IObserverAsync<T>> Observers { get; set; } = [];

    /// <summary>Gets or sets the completion result, or null if the signal has not completed.</summary>
    internal Result? Result { get; set; }

    /// <summary>Gets a stable observer snapshot when the signal has not completed.</summary>
    /// <param name="observers">Receives the observers to notify when the signal is active.</param>
    /// <returns><see langword="true"/> when observers should be notified; otherwise, <see langword="false"/>.</returns>
    internal bool TryGetObservers(out ImmutableArray<IObserverAsync<T>> observers)
    {
        lock (_gate)
        {
            if (Result is not null)
            {
                observers = [];
                return false;
            }

            observers = Observers;
            return true;
        }
    }

    /// <summary>Marks the signal as completed and returns the observers to notify.</summary>
    /// <param name="result">The completion result to store.</param>
    /// <param name="observers">Receives the observers subscribed at completion time.</param>
    /// <returns><see langword="true"/> when this call completed the signal; otherwise, <see langword="false"/>.</returns>
    internal bool TryComplete(Result result, out ImmutableArray<IObserverAsync<T>> observers)
    {
        lock (_gate)
        {
            if (Result is not null)
            {
                observers = [];
                return false;
            }

            Result = result;
            observers = Observers;
            Observers = [];
            return true;
        }
    }

    /// <summary>Adds an observer unless the signal has completed.</summary>
    /// <param name="observer">The observer to subscribe.</param>
    /// <returns>The stored completion result when the signal has completed; otherwise, null.</returns>
    internal Result? Subscribe(IObserverAsync<T> observer)
    {
        lock (_gate)
        {
            var result = Result;
            if (result is null)
            {
                Observers = Observers.Add(observer);
            }

            return result;
        }
    }

    /// <summary>Drops every subscribed observer, so later notifications reach no one.</summary>
    internal void Clear()
    {
        lock (_gate)
        {
            Observers = [];
        }
    }

    /// <summary>Removes an observer from the active subscription list.</summary>
    /// <param name="observer">The observer to remove.</param>
    internal void Remove(IObserverAsync<T> observer)
    {
        lock (_gate)
        {
            Observers = Observers.Remove(observer);
        }
    }
}
