// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Concurrency;

/// <summary>Abstraction for a stopwatch to compute time relative to a starting point.</summary>
public interface IStopwatch
{
    /// <summary>Gets the time elapsed since the stopwatch object was obtained.</summary>
    TimeSpan Elapsed { get; }
}
