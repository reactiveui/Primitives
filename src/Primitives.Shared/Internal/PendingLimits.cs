// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Reactive.Internal;
#else
namespace ReactiveUI.Primitives.Internal;
#endif

/// <summary>The default limits that operators which queue or buffer values apply unless the caller sets one.</summary>
internal static class PendingLimits
{
    /// <summary>The default number of values an operator may hold while it waits to deliver or process them.</summary>
    internal const int DefaultMaxPending = 65_536;

    /// <summary>The default number of characters a delimited text buffer may hold before its end delimiter arrives.</summary>
    internal const int DefaultMaxBufferedCharacters = 1_048_576;

    /// <summary>Validates a caller-supplied limit, where <see langword="null"/> means unbounded.</summary>
    /// <param name="limit">The limit to validate.</param>
    /// <param name="paramName">The parameter name reported on failure.</param>
    /// <returns>The limit, or <see cref="int.MaxValue"/> when it is <see langword="null"/>.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="limit"/> is zero or negative.</exception>
    internal static int Resolve(int? limit, string paramName)
    {
        if (limit is not { } value)
        {
            return int.MaxValue;
        }

        if (value <= 0)
        {
            throw new ArgumentOutOfRangeException(paramName, value, "The limit must be positive, or null for no limit.");
        }

        return value;
    }

    /// <summary>Creates the error an operator sends when more values are waiting than its limit allows.</summary>
    /// <param name="limit">The limit that was exceeded.</param>
    /// <returns>The overflow error.</returns>
    internal static InvalidOperationException Overflow(int limit) =>
        new($"More than {limit} values were waiting to be delivered. Raise the limit, or pass null for no limit.");

    /// <summary>Creates the error a delimited text buffer sends when a run grows past its limit before the end delimiter arrives.</summary>
    /// <param name="limit">The limit that was exceeded.</param>
    /// <returns>The overflow error.</returns>
    internal static InvalidOperationException CharacterOverflow(int limit) =>
        new($"More than {limit} characters arrived before the end delimiter. Raise the limit, or pass null for no limit.");

    /// <summary>Creates the error a batching operator sends when more items arrive than one batch may hold.</summary>
    /// <param name="limit">The limit that was exceeded.</param>
    /// <returns>The overflow error.</returns>
    internal static InvalidOperationException BatchOverflow(int limit) =>
        new($"More than {limit} items arrived before the batch was emitted. Raise the limit, or pass null for no limit.");
}
