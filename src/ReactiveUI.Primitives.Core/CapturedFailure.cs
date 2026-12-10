// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;

namespace ReactiveUI.Primitives;

/// <summary>Rethrows a captured failure from an expression, so the caller carries no unreachable code after the throw.</summary>
internal static class CapturedFailure
{
    /// <summary>Rethrows <paramref name="error"/> with its original stack, typed by <paramref name="fallback"/> so a value-returning caller can return the call.</summary>
    /// <typeparam name="TResult">The caller's return type.</typeparam>
    /// <param name="error">The failure to rethrow.</param>
    /// <param name="fallback">The value the caller would otherwise return; never returned.</param>
    /// <returns>Never returns; the return after the throw is unreachable.</returns>
    /// <remarks>
    /// Excluded from coverage because the return after the throw can never run, yet the compiler needs it to type
    /// the method for a value-returning caller. The method holds only the throw and that return, so the exclusion
    /// covers nothing else. <c>CommandSignal</c> and <c>BlockingValueWitness</c> rethrow through here, and their
    /// failure tests check the original exception arrives.
    /// </remarks>
    [ExcludeFromCodeCoverage]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static TResult Rethrow<TResult>(Exception error, TResult fallback)
    {
        ExceptionDispatchInfo.Capture(error).Throw();
        return fallback;
    }
}
