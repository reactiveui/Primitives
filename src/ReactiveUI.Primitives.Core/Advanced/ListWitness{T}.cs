// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Advanced;

/// <summary>Observer that forwards notifications to an immutable observer list.</summary>
/// <typeparam name="T">The observed value type.</typeparam>
[System.Diagnostics.DebuggerDisplay("ListWitness: HasObservers = {HasObservers}, Count = {_observers.Items.Length}")]
public sealed class ListWitness<T> : IObserver<T>
{
    /// <summary>Immutable observer snapshot.</summary>
    private readonly CopyOnWriteList<IObserver<T>> _observers;

    /// <summary>Initializes a new instance of the <see cref="ListWitness{T}"/> class.</summary>
    /// <param name="observers">Observers that receive forwarded notifications.</param>
    public ListWitness(CopyOnWriteList<IObserver<T>> observers) => _observers = observers;

    /// <summary>Gets a value indicating whether the list contains observers.</summary>
    public bool HasObservers => _observers.Items.Length > 0;

    /// <summary>Gets the observers this witness forwards to.</summary>
    internal IObserver<T>[] Observers => _observers.Items;

    /// <inheritdoc/>
    public void OnCompleted()
    {
        var targetObservers = _observers.Items;
        for (var i = 0; i < targetObservers.Length; i++)
        {
            targetObservers[i].OnCompleted();
        }
    }

    /// <inheritdoc/>
    public void OnError(Exception error)
    {
        var targetObservers = _observers.Items;
        for (var i = 0; i < targetObservers.Length; i++)
        {
            targetObservers[i].OnError(error);
        }
    }

    /// <inheritdoc/>
    public void OnNext(T value)
    {
        var targetObservers = _observers.Items;
        for (var i = 0; i < targetObservers.Length; i++)
        {
            targetObservers[i].OnNext(value);
        }
    }

    /// <summary>Returns a witness with the observer added.</summary>
    /// <param name="observer">Observer to add.</param>
    /// <returns>The updated observer list witness.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal IObserver<T> Add(IObserver<T> observer) => new ListWitness<T>(_observers.Add(observer));

    /// <summary>Returns a witness with the observer removed.</summary>
    /// <param name="observer">Observer to remove.</param>
    /// <returns>The updated observer list witness.</returns>
    internal IObserver<T> Remove(IObserver<T> observer)
    {
        var i = Array.IndexOf(_observers.Items, observer);
        return i switch
        {
            < 0 => this,
            _ when _observers.Items.Length == 1 => EmptyWitness<T>.Instance,
            _ => new ListWitness<T>(_observers.Remove(observer))
        };
    }
}
