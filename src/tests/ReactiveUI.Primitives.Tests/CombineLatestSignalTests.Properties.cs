// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Subjects;
using CsCheck;
using ReactiveUI.Primitives.Signals;
using Rx = System.Reactive.Linq.Observable;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Compares latest-value operators against Rx for live interleavings.</summary>
public class CombineLatestSignalTests
{
    /// <summary>The longest generated interleaving.</summary>
    private const int ScriptLimit = 32;

    /// <summary>Each two-source operator matches Rx for the same order of values, completion and failure.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task BinaryCombinatorsMatchRxAcrossInterleavings() =>
        await Assert.That(static () => Gen.Select(Gen.Select(Gen.Bool, Gen.Int).Array[0, ScriptLimit], Gen.Bool).Sample(static (script, fail) =>
            Matches(script, fail, static (left, right) => left.CombineLatest(right, Add), static (left, right) => Rx.CombineLatest(left, right, Add))
            && Matches(script, fail, static (left, right) => left.Zip(right, Add), static (left, right) => Rx.Zip(left, right, Add))
            && Matches(script, fail, static (left, right) => left.WithLatestFrom(right, Add), static (left, right) => Rx.WithLatestFrom(left, right, Add))
            && Matches(
                script,
                fail,
                static (left, right) => Signal.ForkJoin(left, right, Add),
                static (left, right) => System.Reactive.Linq.ObservableEx.ForkJoin(left, right, Add)))).ThrowsNothing();

    /// <summary>Combines each pair while allowing all sampled integer inputs.</summary>
    /// <param name="left">The left value.</param>
    /// <param name="right">The right value.</param>
    /// <returns>The unchecked sum.</returns>
    private static int Add(int left, int right) => unchecked(left + right);

    /// <summary>Runs one binary combinator against its reference.</summary>
    /// <param name="script">The next events in chronological order.</param>
    /// <param name="fail">Whether the left source fails before the right completes.</param>
    /// <param name="combine">The Primitives operator.</param>
    /// <param name="reference">The reference operator.</param>
    /// <returns>Whether both traces agree.</returns>
    private static bool Matches(
        (bool Left, int Value)[] script,
        bool fail,
        Func<IObservable<int>, IObservable<int>, IObservable<int>> combine,
        Func<IObservable<int>, IObservable<int>, IObservable<int>> reference)
    {
        using Signal<int> left = new();
        using Signal<int> right = new();
        using Subject<int> rxLeft = new();
        using Subject<int> rxRight = new();
        RecordingWitness<int> actual = new();
        RecordingWitness<int> expected = new();
        using var subscription = combine(left, right).Subscribe(actual);
        using var referenceSubscription = reference(rxLeft, rxRight).Subscribe(expected);

        foreach (var (isLeft, value) in script)
        {
            (isLeft ? left : right).OnNext(value);
            (isLeft ? rxLeft : rxRight).OnNext(value);
        }

        if (fail)
        {
            var error = new InvalidOperationException("Left source failed");
            left.OnError(error);
            rxLeft.OnError(error);
        }
        else
        {
            left.OnCompleted();
            rxLeft.OnCompleted();
        }

        right.OnCompleted();
        rxRight.OnCompleted();
        return actual.Completed == expected.Completed && actual.Values.SequenceEqual(expected.Values) && actual.Errors.SequenceEqual(expected.Errors);
    }
}
