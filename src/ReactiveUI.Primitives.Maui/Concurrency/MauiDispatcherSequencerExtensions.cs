// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using Microsoft.Maui.Dispatching;

namespace ReactiveUI.Primitives.Concurrency;

/// <summary>Convenience helpers for MAUI dispatcher sequencers.</summary>
public static class MauiDispatcherSequencerExtensions
{
    /// <summary>Extension methods for MAUI dispatchers.</summary>
    /// <param name="dispatcher">The dispatcher to adapt.</param>
    extension(IDispatcher dispatcher)
    {
        /// <summary>Adapts a MAUI dispatcher to an <see cref="ISequencer"/>.</summary>
        /// <returns>A sequencer that schedules through <paramref name="dispatcher"/>.</returns>
        /// <exception cref="ArgumentNullException"><paramref name="dispatcher"/> is <see langword="null"/>.</exception>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public MauiDispatcherSequencer ToSequencer() => new(dispatcher);
    }
}
