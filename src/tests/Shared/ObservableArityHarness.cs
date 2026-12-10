// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Subjects;
using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.ArityOperators;

namespace ReactiveUI.Primitives.Tests.Shared;

/// <summary>Sources combined by one sync arity-based operator overload, and what the combined sequence delivered.</summary>
internal sealed class ObservableArityHarness : IDisposable
{
    /// <summary>The subscription to the combined sequence.</summary>
    private readonly IDisposable _subscription;

    /// <summary>Initializes a new instance of the <see cref="ObservableArityHarness"/> class and subscribes to the combined sequence.</summary>
    /// <param name="entry">The operator overload under test.</param>
    private ObservableArityHarness(ArityOperator<IObservable<int>> entry)
    {
        Sources = new Subject<int>[entry.Arity];
        var observables = new IObservable<int>[entry.Arity];
        for (var index = 0; index < Sources.Length; index++)
        {
            Sources[index] = new();
            observables[index] = Sources[index];
        }

        _subscription = entry.Combine(observables).Subscribe(System.Reactive.Observer.Create<int>(
            Values.Add,
            error => Error = error,
            () => IsCompleted = true));
    }

    /// <summary>Gets the source subjects, in argument order.</summary>
    internal Subject<int>[] Sources { get; }

    /// <summary>Gets every value the combined sequence emitted.</summary>
    internal List<int> Values { get; } = [];

    /// <summary>Gets the error the combined sequence failed with, if any.</summary>
    internal Exception? Error { get; private set; }

    /// <summary>Gets a value indicating whether the combined sequence completed successfully.</summary>
    internal bool IsCompleted { get; private set; }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Dispose() => _subscription.Dispose();

    /// <summary>Gets the value a source emits first, distinct per source so every sum is unique.</summary>
    /// <param name="source">The zero-based source position.</param>
    /// <returns>The source's first value.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int ValueOf(int source) => 1 << source;

    /// <summary>Gets the sum of every source's first value.</summary>
    /// <param name="count">The number of sources.</param>
    /// <returns>The first combined value.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int SumOf(int count) => (1 << count) - 1;

    /// <summary>Creates the sources and subscribes to their sum.</summary>
    /// <param name="entry">The operator overload under test.</param>
    /// <returns>The subscribed harness.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ObservableArityHarness Subscribe(ArityOperator<IObservable<int>> entry) => new(entry);

    /// <summary>Sends each source its first value, skipping one source when asked.</summary>
    /// <param name="skipped">The source to leave silent, or -1 to send every source a value.</param>
    internal void EmitFirstValues(int skipped = -1)
    {
        for (var source = 0; source < Sources.Length; source++)
        {
            if (source != skipped)
            {
                Sources[source].OnNext(ValueOf(source));
            }
        }
    }

    /// <summary>Completes every source except one.</summary>
    /// <param name="kept">The source left running.</param>
    internal void CompleteAllBut(int kept)
    {
        for (var source = 0; source < Sources.Length; source++)
        {
            if (source != kept)
            {
                Sources[source].OnCompleted();
            }
        }
    }
}
