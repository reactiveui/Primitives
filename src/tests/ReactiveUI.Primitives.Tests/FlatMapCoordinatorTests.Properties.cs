// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Disposables;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks that a new source requested during inner cleanup remains active.</summary>
public sealed partial class FlatMapCoordinatorTests
{
    /// <summary>The largest number of values in the second inner source.</summary>
    private const int InnerValueLimit = 20;

    /// <summary>Cleanup can admit another inner source or cancel the sequence without leaking a notification.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task FlatMapHonorsReentrantSubscriptionCleanup() =>
        await Assert.That(static () => Gen.Select(Gen.Int, Gen.Int.Array[0, InnerValueLimit], Gen.Bool)
            .Sample(static (first, rest, cancel) =>
        {
            using Signal<bool> outer = new();
            using Signal<int> next = new();
            using Slot subscription = new();
            Action onCleanup = cancel ? subscription.Dispose : () => outer.OnNext(true);
            IObservable<int> previous = new ScriptedObservable<int>(
                observer =>
                {
                    observer.OnNext(first);
                    observer.OnCompleted();
                },
                new ActionDisposable(onCleanup));

            RecordingWitness<int> actual = new();
            subscription.Create(outer.FlatMap(useNext => useNext ? next : previous).Subscribe(actual));
            outer.OnNext(false);
            outer.OnCompleted();
            var waitsForNext = actual.Completed == 0;
            foreach (var value in rest)
            {
                next.OnNext(value);
            }

            next.OnCompleted();
            return waitsForNext && (cancel
                ? actual.Values.SequenceEqual([first]) && actual.Completed == 0 && actual.Errors.Count == 0
                : actual.CompletedWith(rest.Prepend(first)));
        })).ThrowsNothing();
}
