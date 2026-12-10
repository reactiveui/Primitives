// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Tests;

/// <summary>Observer that records all received notifications.</summary>
/// <typeparam name="T">The observed value type.</typeparam>
internal sealed class RecordingObserver<T> : IObserver<T>
{
    /// <summary>Guards notification state.</summary>
    private readonly Lock _gate = new();

    /// <summary>The recorded values.</summary>
    private readonly List<T> _values = [];

    /// <summary>The recorded errors.</summary>
    private readonly List<Exception> _errors = [];

    /// <summary>The number of completed notifications.</summary>
    private int _completed;

    /// <summary>Gets the recorded values.</summary>
    internal T[] Values
    {
        get
        {
            lock (_gate)
            {
                return [.. _values];
            }
        }
    }

    /// <summary>Gets the recorded errors.</summary>
    internal Exception[] Errors
    {
        get
        {
            lock (_gate)
            {
                return [.. _errors];
            }
        }
    }

    /// <summary>Gets the completed notification count.</summary>
    internal int Completed
    {
        get
        {
            lock (_gate)
            {
                return _completed;
            }
        }
    }

    /// <inheritdoc />
    public void OnCompleted()
    {
        lock (_gate)
        {
            _completed++;
        }
    }

    /// <inheritdoc />
    public void OnError(Exception error)
    {
        lock (_gate)
        {
            _errors.Add(error);
        }
    }

    /// <inheritdoc />
    public void OnNext(T value)
    {
        lock (_gate)
        {
            _values.Add(value);
        }
    }
}
