// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Reactive.Concurrency;
#else
namespace ReactiveUI.Primitives.Concurrency;
#endif

/// <summary>Finds the sequencer that runs work through a UI dispatcher, and binds the shared main-thread one.</summary>
/// <remarks>
/// The key is the platform object that marshals work to a UI thread, such as a dispatcher or a control. Each sequencer
/// type keeps its own main slot and per-key table, and passes them in.
/// </remarks>
internal static class SequencerLookup
{
    /// <summary>Returns <paramref name="main"/> when it runs through <paramref name="key"/>, and otherwise the cached sequencer for it.</summary>
    /// <typeparam name="TKey">The dispatcher or control type.</typeparam>
    /// <typeparam name="TSequencer">The sequencer type.</typeparam>
    /// <param name="key">The dispatcher or control whose thread runs the scheduled work.</param>
    /// <param name="main">The shared main-thread sequencer, or <see langword="null"/> while it is unbound.</param>
    /// <param name="mainKey">The key <paramref name="main"/> runs through, or <see langword="null"/>.</param>
    /// <param name="byKey">The sequencers created for other keys, kept while each key lives.</param>
    /// <param name="create">Creates the sequencer for a key that has none.</param>
    /// <returns>The sequencer for <paramref name="key"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="key"/> is <see langword="null"/>.</exception>
    internal static TSequencer For<TKey, TSequencer>(
        TKey key,
        TSequencer? main,
        TKey? mainKey,
        ConditionalWeakTable<TKey, TSequencer> byKey,
        ConditionalWeakTable<TKey, TSequencer>.CreateValueCallback create)
        where TKey : class
        where TSequencer : class
    {
        ArgumentExceptionHelper.ThrowIfNull(key);

        return main is not null && ReferenceEquals(mainKey, key)
            ? main
            : byKey.GetValue(key, create);
    }

    /// <summary>Caches the shared main-thread sequencer for the application's dispatcher, keeping the first one bound.</summary>
    /// <typeparam name="TKey">The dispatcher type.</typeparam>
    /// <typeparam name="TSequencer">The sequencer type.</typeparam>
    /// <param name="slot">The field that holds the shared sequencer.</param>
    /// <param name="applicationKey">The application's dispatcher, or <see langword="null"/> when no application exists.</param>
    /// <param name="create">Creates the sequencer for the dispatcher.</param>
    /// <returns>The shared sequencer, or <see langword="null"/> when <paramref name="applicationKey"/> is <see langword="null"/>.</returns>
    internal static TSequencer? BindMain<TKey, TSequencer>(ref TSequencer? slot, TKey? applicationKey, Func<TKey, TSequencer> create)
        where TKey : class
        where TSequencer : class
    {
        if (applicationKey is null)
        {
            return null;
        }

        var created = create(applicationKey);
        return Interlocked.CompareExchange(ref slot, created, null) ?? created;
    }
}
