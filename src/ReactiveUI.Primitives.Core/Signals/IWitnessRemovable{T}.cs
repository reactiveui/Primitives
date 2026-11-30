// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Signals;

/// <summary>A signal that a subscription handle can detach its observer from when the handle is disposed.</summary>
/// <typeparam name="T">The observed value type.</typeparam>
internal interface IWitnessRemovable<out T>
{
    /// <summary>Removes a subscribed observer from the signal.</summary>
    /// <param name="observer">The observer to remove.</param>
    void RemoveObserver(IObserver<T> observer);
}
