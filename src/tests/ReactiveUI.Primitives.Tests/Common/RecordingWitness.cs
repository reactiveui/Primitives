// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Tests;

/// <summary>An observer that records all values, errors, and completion counts.</summary>
/// <typeparam name="T">The type of the observed values.</typeparam>
internal sealed class RecordingWitness<T> : IObserver<T>
{
    /// <summary>Gets the recorded values.</summary>
    internal List<T> Values { get; } = [];

    /// <summary>Gets the recorded errors.</summary>
    internal List<Exception> Errors { get; } = [];

    /// <summary>Gets the number of completion callbacks observed.</summary>
    internal int Completed { get; private set; }

    /// <summary>Records a completion callback.</summary>
    public void OnCompleted() => Completed++;

    /// <summary>Records an error callback.</summary>
    /// <param name="error">The error to record.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnError(Exception error) => Errors.Add(error);

    /// <summary>Records a value callback.</summary>
    /// <param name="value">The value to record.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnNext(T value) => Values.Add(value);

    /// <summary>Subscribes to a synchronous signal and records every notification.</summary>
    /// <param name="signal">The signal to observe.</param>
    /// <returns>The recorded values and terminal notifications.</returns>
    internal static RecordingWitness<T> Run(IObservable<T> signal)
    {
        RecordingWitness<T> recording = new();
        using var subscription = signal.Subscribe(recording);
        return recording;
    }

    /// <summary>Checks the values and requires exactly one successful completion.</summary>
    /// <param name="model">The expected values in order.</param>
    /// <returns>Whether the recorded notifications match the model.</returns>
    internal bool CompletedWith(IEnumerable<T> model) => Completed == 1 && Errors.Count == 0 && Values.SequenceEqual(model);
}
